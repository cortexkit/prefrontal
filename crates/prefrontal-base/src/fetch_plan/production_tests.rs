use super::*;

/// The capability providers declared for the catalog filter the tool-provider
/// contract retired; some providers still declare it, and plans must ignore it.
const RETIRED_CATALOG_CAPABILITY_FILTER: &str = "tool-catalog-capability-filter/v1";

const MAGIC_CONTEXT_PROVIDER: &str = "magic-context";

fn claim_connect_error(source: std::io::Error) -> subc_client_rs::consumer::ConsumerError {
    subc_client_rs::consumer::ConsumerError::Connect {
        path: PathBuf::new(),
        endpoint: "claim binding".into(),
        source,
    }
}

#[tokio::test(start_paused = true)]
async fn detached_reader_preflight_retries_typed_claim_startup_errors() {
    use subc_client_rs::ClaimError;
    let start = tokio::time::Instant::now();
    let mut failures = [ClaimError::Unavailable, ClaimError::Timeout].into_iter();
    let mut attempts = 0;
    let result = connect_preflight(Some(start + Duration::from_secs(5)), || {
        attempts += 1;
        std::future::ready(match failures.next() {
            Some(error) => Err(claim_connect_error(std::io::Error::other(error))),
            None => Ok("connected"),
        })
    })
    .await;
    assert_eq!(result.unwrap(), "connected");
    assert_eq!(attempts, 3);
    assert_eq!(start.elapsed(), Duration::from_secs(4));
}

#[tokio::test(start_paused = true)]
async fn detached_reader_preflight_does_not_retry_refused_or_ambiguous_claims() {
    use subc_client_rs::ClaimError;
    let refused = ClaimError::Refused {
        code: subc_protocol::error_codes::CLAIM_INVALID.into(),
    };
    for mut error in [
        Some(std::io::Error::other(refused)),
        Some(std::io::Error::other(ClaimError::Protocol)),
        Some(std::io::Error::other(ClaimError::Handoff)),
        Some(std::io::Error::other("claim authentication failed")),
    ] {
        let start = tokio::time::Instant::now();
        let result = connect_preflight(Some(start + Duration::from_secs(5)), || {
            std::future::ready(match error.take() {
                Some(error) => Err(claim_connect_error(error)),
                None => Ok(()),
            })
        })
        .await;
        assert!(result.is_err(), "a refused claim cannot make another dial");
        assert_eq!(start.elapsed(), Duration::ZERO);
    }
}

#[tokio::test(start_paused = true)]
async fn detached_reader_preflight_stops_retrying_at_its_setup_deadline() {
    use subc_client_rs::ClaimError;
    let start = tokio::time::Instant::now();
    let mut attempts = 0;
    let result: Result<(), _> = connect_preflight(Some(start + Duration::from_secs(3)), || {
        attempts += 1;
        std::future::ready(Err(claim_connect_error(std::io::Error::other(
            ClaimError::Unavailable,
        ))))
    })
    .await;
    assert!(result.is_err());
    assert_eq!(attempts, 2);
    assert!(start.elapsed() < Duration::from_secs(3));
}

#[tokio::test]
async fn preflight_refuses_broad_roots_before_transport() {
    let mut port = SubcPreflightPort::new("/missing/connection.json");
    port.test_call = Some(Box::new(|_, _, _| panic!("provider route must not open")));
    let home = PathBuf::from(std::env::var_os("HOME").unwrap());
    for root in [Path::new("/"), home.as_path(), Path::new("")] {
        let error = port.catalog("aft", root, json!({})).await.unwrap_err();
        assert_eq!(error.code(), "project_root_too_broad", "{root:?}");
    }
}

#[tokio::test]
async fn preflight_accepts_explicit_project_root() {
    let project = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let mut port = SubcPreflightPort::new("/missing/connection.json");
    port.test_call = Some(Box::new(move |identity, name, _| {
        assert_eq!(identity.harness, "runner");
        assert_eq!(identity.session, "preflight");
        assert!(serde_json::to_value(identity)
            .unwrap()
            .get("project_root")
            .is_none());
        assert_eq!(name, "tool.catalog");
        Ok(json!({"tools":[]}))
    }));
    assert_eq!(
        port.catalog("aft", project.path(), json!({}))
            .await
            .unwrap(),
        json!({"tools":[]})
    );
}

#[tokio::test(start_paused = true)]
async fn preflight_does_not_retry_without_both_busy_code_and_no_operation_confirmation() {
    let project = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    for (code, message) in [
        ("provider_busy", "the operation might have started"),
        ("invalid_request", "unsupported harness; no operation ran"),
    ] {
        let mut port = SubcPreflightPort::new("unused");
        let calls = Arc::new(std::sync::Mutex::new(0));
        let seen = calls.clone();
        port.test_call = Some(Box::new(move |_, op, _| {
            assert_eq!(op, "role.describe");
            *seen.lock().unwrap() += 1;
            Err(subc_protocol::ErrorBody::new(code, message))
        }));
        let error = port.describe("aft", project.path()).await.unwrap_err();
        assert_eq!(error.code(), code);
        assert_eq!(
            error.to_string(),
            format!("aft refused its preflight: {code}: {message}")
        );
        assert_eq!(*calls.lock().unwrap(), 1);
    }
}

/// A confined catalog on a port that holds no scope is refused before any
/// route opens, with AFT's own refusal code and message. The same port's
/// unconfined preflight still goes out unchanged on the anonymous
/// `runner`/`preflight` identity.
#[tokio::test]
async fn confined_catalog_on_an_unscoped_port_is_refused_before_any_route_opens() {
    let project = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let mut port = SubcPreflightPort::new("/missing/connection.json");
    let sent = Arc::new(std::sync::Mutex::new(Vec::<Value>::new()));
    let seen = Arc::clone(&sent);
    port.test_scoped_call = Some(Box::new(move |identity, selector, name, arguments| {
        assert!(selector.is_none(), "an unscoped port opens unscoped routes");
        assert_eq!(identity.harness, "runner");
        assert_eq!(identity.session, "preflight");
        assert_eq!(name, "tool.catalog");
        seen.lock().unwrap().push(arguments.clone());
        json!({"tools":[]})
    }));
    for preset in ["reader", "worker"] {
        let error = port
            .catalog(
                "aft",
                project.path(),
                json!({"op": "tool.catalog", "preset": preset, "params": json!({"confine":"root"})}),
            )
            .await
            .unwrap_err();
        assert_eq!(
            error.code(),
            crate::fetch_plan::preflight::CONFINE_REQUIRES_SCOPED_WORKER
        );
        assert!(
            error
                .to_string()
                .contains(crate::fetch_plan::preflight::CONFINE_REQUIRES_SCOPED_WORKER_MESSAGE),
            "{error}"
        );
    }
    assert!(
        sent.lock().unwrap().is_empty(),
        "no confined request may reach a route"
    );
    let plain = json!({"preset":"worker", "params":SessionKind::Worker.aft_params()});
    port.catalog("aft", project.path(), plain.clone())
        .await
        .unwrap();
    assert_eq!(*sent.lock().unwrap(), vec![plain]);
}

#[tokio::test]
async fn transform_declare_uses_the_ports_session_scope() {
    let project = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let scope = crate::flow_relay::HeadScope {
        agent_id: "worker-agent".into(),
        session_id: "transform-worker".into(),
        harness: "runner".into(),
        scope_ref: "fedcba9876543210fedcba9876543210".into(),
        scope_epoch: 7,
        attributes: subc_protocol::scope::ScopeAttributes::default(),
    };
    let mut port = SubcPreflightPort::new("unused").with_head_scope(scope);
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = Arc::clone(&calls);
    port.test_scoped_call = Some(Box::new(move |identity, selector, method, params| {
        counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        assert_eq!(identity.session, "transform-worker");
        assert_ne!(identity.session, "preflight");
        let selector = selector.expect("transform declaration requires the port's scope");
        assert_eq!(selector.scope_ref, "fedcba9876543210fedcba9876543210");
        assert_eq!(selector.scope_epoch, Some(7));
        if method == "role.describe" {
            return json!({"majors":[{"version":"step-transform-provider/v2","ops":["role.describe","transform.declare","transform.hook"]}],"implementation_version":"test"});
        }
        assert_eq!(method, "transform.declare");
        assert_eq!(params, &json!({"preset":"worker", "params":{}}));
        let _: cortexkit_role_step_transform_provider::subscription::DeclareRequest =
            serde_json::from_value(params.clone()).unwrap();
        json!({"subscriptions":[]})
    }));
    port.transform_declare("transform-provider", project.path(), "worker")
        .await
        .unwrap();
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 2);
}

#[test]
fn mode3_transform_preflight_route_selects_v2_without_a_session() {
    let roles = transform_preflight_options()
        .role_versions
        .unwrap()
        .into_iter()
        .map(|(role, version)| format!("{role}/{version}"))
        .collect();
    let route = cortexkit_role_step_transform_provider::route::Route::new(
        Some(prefrontal_core::MODULE_ID.into()),
        roles,
    );
    route.check_bind().unwrap();
    route.check_call("role.describe").unwrap();
    route.check_call("transform.declare").unwrap();
    assert!(route.check_call("transform.hook").is_err());
}

/// A confined catalog on a scoped port goes out bound to that scope: the
/// route identity names the scope's harness and session, and the selector
/// carries its ref and epoch, so AFT freezes confinement for the principal
/// whose tool calls will use it.
#[tokio::test]
async fn confined_catalog_on_a_scoped_port_binds_with_that_scope() {
    let project = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let scope = crate::flow_relay::HeadScope {
        agent_id: "designer-agent".into(),
        session_id: "confined-worker-session".into(),
        harness: crate::llm_runner_consumer::BROCA_TOOL_ROUTE_HARNESS.into(),
        scope_ref: "fedcba9876543210fedcba9876543210".into(),
        scope_epoch: 4,
        attributes: subc_protocol::scope::ScopeAttributes::default(),
    };
    let mut port = SubcPreflightPort::new("unused").with_head_scope(scope);
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = Arc::clone(&calls);
    port.test_scoped_call = Some(Box::new(move |identity, selector, name, arguments| {
        counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        assert_eq!(identity.harness, "runner");
        assert_eq!(identity.session, "confined-worker-session");
        let selector = selector.expect("a confined catalog must carry the session's scope");
        assert_eq!(selector.scope_ref, "fedcba9876543210fedcba9876543210");
        assert_eq!(selector.scope_epoch, Some(4));
        assert_eq!(name, "tool.catalog");
        assert_eq!(arguments["params"]["confine"], "root");
        json!({"tools":[{"name":"read"}]})
    }));
    let answer = port
        .catalog(
            "aft",
            project.path(),
            json!({"op":"tool.catalog","preset":"worker","params":{"confine":"root"}}),
        )
        .await
        .unwrap();
    assert_eq!(answer["tools"][0]["name"], "read");
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
}

/// A fake AFT behind core's real preflight port applies AFT's admission
/// rule for `params.confine` (aft `crates/aft/src/subc/remote_policy.rs`,
/// `key()`): preset exactly `worker`, a daemon-stamped scope on the route,
/// and an authenticated principal (core opens a scoped route as
/// `reserved:prefrontal-core`). Core's confined request bound with a worker
/// session's scope is admitted for that session; the same request under
/// preset `reader` is refused, and unscoped it never leaves core.
#[tokio::test]
async fn confined_catalog_bound_with_a_worker_session_scope_is_admitted_by_aft() {
    let project = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let session = "confined-reader-session".to_string();
    let scope = crate::flow_relay::HeadScope {
        agent_id: "ag_owner".into(),
        session_id: session.clone(),
        harness: crate::llm_runner_consumer::BROCA_TOOL_ROUTE_HARNESS.into(),
        scope_ref: "fedcba9876543210fedcba9876543210".into(),
        scope_epoch: 3,
        attributes: subc_protocol::scope::ScopeAttributes::default(),
    };
    let mut port = SubcPreflightPort::new("unused");
    let reached = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = Arc::clone(&reached);
    port.test_scoped_call = Some(Box::new(move |identity, selector, name, arguments| {
        counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        assert_eq!(name, "tool.catalog");
        let worker =
            arguments["preset"] == "worker" && arguments["params"] == json!({"confine": "root"});
        let stamped = selector.is_some_and(|selector| {
            selector.scope_ref == "fedcba9876543210fedcba9876543210"
                && selector.scope_epoch == Some(3)
        });
        let principal = selector.is_some_and(|selector| {
            matches!(&selector.owner, subc_protocol::Principal::Reserved { module_id } if module_id == prefrontal_core::MODULE_ID)
        });
        if worker && stamped && principal {
            json!({"tools":[{"name":"read"}], "session": identity.session, "harness": identity.harness})
        } else {
            json!({"refused": crate::fetch_plan::preflight::CONFINE_REQUIRES_SCOPED_WORKER})
        }
    }));
    let request = json!({"op":"tool.catalog","preset":"worker","params":{"confine":"root"}});
    let admitted = port
        .scoped_catalog("aft", project.path(), request.clone(), &scope)
        .await
        .unwrap();
    assert_eq!(admitted["tools"][0]["name"], "read", "{admitted}");
    assert_eq!(admitted["session"], session.as_str());
    assert_eq!(admitted["harness"], "runner");

    let mut reader = request.clone();
    reader["preset"] = json!("reader");
    let refused = port
        .scoped_catalog("aft", project.path(), reader, &scope)
        .await
        .unwrap();
    assert_eq!(
        refused["refused"],
        crate::fetch_plan::preflight::CONFINE_REQUIRES_SCOPED_WORKER
    );

    let unscoped = port
        .catalog("aft", project.path(), request)
        .await
        .unwrap_err();
    assert_eq!(
        unscoped.code(),
        crate::fetch_plan::preflight::CONFINE_REQUIRES_SCOPED_WORKER
    );
    assert_eq!(
        reached.load(std::sync::atomic::Ordering::SeqCst),
        2,
        "an unscoped confined request never reaches AFT"
    );
}

fn plexus_vector(name: &str) -> Value {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/plexus-tool-catalog-v1")
        .join(name);
    serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
}

fn reader_code_catalog(mut catalog: Value) -> Value {
    // The captured reader request grants both searches. Core's reader plan
    // grants only public code search, so preserve that tool's exact definition.
    catalog["tools"]
        .as_array_mut()
        .unwrap()
        .retain(|tool| tool["name"] == "code_search");
    catalog
}

struct SearchCatalogPort {
    search: Result<Value, PreflightError>,
    requests: Arc<std::sync::Mutex<Vec<Value>>>,
    descriptions: Arc<std::sync::Mutex<Vec<String>>>,
    filter_supported: bool,
}

/// Basal's head-preset tools: `codemode` and the `flow` tool Basal serves
/// itself once it declares `flow-approvals/v1`.
fn basal_head_tools() -> Value {
    json!([
        {"name":"codemode","capabilities":["basal:codemode/v1"]},
        {"name":"flow","capabilities":["basal:flow.manage/v1"]}
    ])
}

impl PreflightPort for SearchCatalogPort {
    fn catalog<'a>(
        &'a self,
        module: &'a str,
        _cwd: &'a Path,
        request: Value,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Value, PreflightError>> + Send + 'a>,
    > {
        Box::pin(async move {
            if module == "repository" {
                return Ok(super::super::synthetic_role_catalog(
                    json!({"tools":[{"name":"read", "capabilities":["code.read/v1"]}]}),
                    &request,
                ));
            }
            if module == "basal" && request == json!({"preset":"head","params":{}}) {
                return Ok(json!({"tools":basal_head_tools()}));
            }
            if module == "basal" || module == "cerebellum" {
                // Apart from Basal's head preset, these serve only the
                // default catalog: no other variants and no params.
                if request.get("preset").is_some()
                    || request["params"]
                        .as_object()
                        .is_some_and(|params| !params.is_empty())
                {
                    return Err(PreflightError::Refused {
                        module: module.into(),
                        code: "invalid_request".into(),
                        message: "no variants or system text are served".into(),
                        temporary: None,
                    });
                }
                return Ok(if module == "basal" {
                    json!({"presets":["head"],"tools":basal_head_tools()})
                } else {
                    json!({"tools":[
                        {"name":"browser_use","capabilities":["browser.use/v1"]},
                        {"name":"computer_use","capabilities":["computer.use/v1"]},
                    ]})
                });
            }
            assert_eq!(module, "plexus");
            if request == json!({"params":{}}) {
                return Ok(super::super::capability_preset_catalog_fixture(
                    "plexus", "",
                ));
            }
            assert_eq!(request["params"], json!({}));
            assert!(matches!(
                request["preset"].as_str(),
                Some("worker" | "reader")
            ));
            self.requests.lock().unwrap().push(request);
            self.search.clone()
        })
    }

    fn describe<'a>(
        &'a self,
        module: &'a str,
        _cwd: &'a Path,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Value, PreflightError>> + Send + 'a>,
    > {
        Box::pin(async move {
            self.descriptions.lock().unwrap().push(module.to_owned());
            assert!(matches!(
                module,
                "repository" | "plexus" | "basal" | "cerebellum"
            ));
            let capabilities = if module == "plexus" && self.filter_supported {
                vec![
                    RETIRED_CATALOG_CAPABILITY_FILTER.to_owned(),
                    "future-role-capability/v1".to_owned(),
                ]
            } else {
                vec!["future-role-capability/v1".to_owned()]
            };
            let mut description = cortexkit_role_tool_provider::describe::RoleDescribe::new(
                vec![cortexkit_role_tool_provider::describe::Major {
                    version: cortexkit_role_tool_provider::PROVIDES.into(),
                    ops: vec![
                        cortexkit_role_tool_provider::ops::ROLE_DESCRIBE.into(),
                        cortexkit_role_tool_provider::ops::TOOL_CATALOG.into(),
                    ],
                    stability: "alpha".into(),
                }],
                "test",
            )
            .with_capabilities(capabilities);
            if module == "plexus" {
                description = description.with_tool_capabilities([
                    "code.search.public/v1",
                    "plexus:code.search/v1",
                    "plexus:web.search/v1",
                    "web.search/v1",
                ]);
            }
            Ok(serde_json::to_value(description).unwrap())
        })
    }
}

async fn compose_search_catalogs(
    kind: SessionKind,
    discovery: Value,
    search: Value,
) -> (PlanSpec, Vec<Value>) {
    compose_search_preflight(kind, discovery, Ok(search)).await
}

struct ManagedReadOnlyPort;

struct CodemodePlanPort {
    filtering: bool,
}
impl PreflightPort for CodemodePlanPort {
    fn catalog<'a>(
        &'a self,
        module: &'a str,
        _: &'a Path,
        request: Value,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Value, PreflightError>> + Send + 'a>,
    > {
        Box::pin(async move {
            if module != "repository" {
                if request.get("preset").is_some() {
                    return Err(PreflightError::Refused {
                        module: module.into(),
                        code: "invalid_request".into(),
                        message: "Basal serves no named presets".into(),
                        temporary: None,
                    });
                }
                let codemode = json!({"name":"codemode","capabilities":["basal:codemode/v1"]});
                assert_eq!(request, json!({"params":{}}));
                Ok(json!({"tools":[codemode]}))
            } else {
                assert_eq!(module, "repository");
                Ok(json!({"tools":[{"name":"read","capabilities":["code.read/v1"]}]}))
            }
        })
    }
    fn describe<'a>(
        &'a self,
        module: &'a str,
        _: &'a Path,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Value, PreflightError>> + Send + 'a>,
    > {
        Box::pin(async move {
            Ok(serde_json::to_value(
                cortexkit_role_tool_provider::describe::RoleDescribe::new(
                    vec![cortexkit_role_tool_provider::describe::Major {
                        version: cortexkit_role_tool_provider::PROVIDES.into(),
                        ops: vec!["tool.catalog".into(), "role.describe".into()],
                        stability: "alpha".into(),
                    }],
                    "test",
                )
                .with_tool_capabilities(if module != "repository" {
                    vec!["basal:codemode/v1"]
                } else {
                    vec!["code.read/v1"]
                })
                .with_capabilities(if self.filtering && module != "repository" {
                    vec![RETIRED_CATALOG_CAPABILITY_FILTER.to_owned()]
                } else {
                    vec![]
                }),
            )
            .unwrap())
        })
    }
}

async fn compose_codemode_head<P: PreflightPort>(
    preflighter: &Preflighter<P>,
    modules: &[Value],
    refresh: bool,
    optional_tools: bool,
) -> PlanSpec {
    compose_session(
        "head-runner",
        preflighter,
        modules,
        Path::new("/project"),
        SessionKind::Head,
        super::super::plan::PlanItem::new(CORE_PROVIDER, "head", json!({})),
        RunnerCapabilities {
            declares_optional_tools: optional_tools,
            ..Default::default()
        },
        refresh,
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn runner_head_refresh_matches_basals_head_preset_without_duplicate_flow() {
    struct BasalPresetPort;
    // Basal's head answer contains these two classic entries. The refresh
    // comparison uses names and capability tags, not schemas or descriptions.
    fn basal_tools() -> Value {
        json!([
            {"name":"codemode","capabilities":["basal:codemode/v1"],"modes":["classic"]},
            {"name":"flow","capabilities":["basal:flow.manage/v1"],"modes":["classic"]}
        ])
    }
    impl PreflightPort for BasalPresetPort {
        fn catalog<'a>(
            &'a self,
            module: &'a str,
            cwd: &'a Path,
            request: Value,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<Value, PreflightError>> + Send + 'a>,
        > {
            Box::pin(async move {
                if module != "basal" {
                    return CodemodePlanPort { filtering: false }
                        .catalog(module, cwd, request)
                        .await;
                }
                assert_eq!(request["params"], json!({}));
                Ok(match request["preset"].as_str() {
                    None => json!({"presets":["head","worker","reader"],"tools":basal_tools()}),
                    Some("head") => json!({"tools":basal_tools()}),
                    other => panic!("unexpected Basal preset: {other:?}"),
                })
            })
        }
        fn describe<'a>(
            &'a self,
            module: &'a str,
            cwd: &'a Path,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<Value, PreflightError>> + Send + 'a>,
        > {
            Box::pin(async move {
                CodemodePlanPort { filtering: false }
                    .describe(module, cwd)
                    .await
            })
        }
    }
    let mut modules = ["repository", "basal"]
        .map(|module| super::super::capability::module_fixture(module, &json!({"tools":[]})));
    let preflighter = Preflighter::new(Default::default(), BasalPresetPort, "machine");
    let old_basal = compose_session(
        "head-runner",
        &preflighter,
        &modules,
        Path::new("/project"),
        SessionKind::Head,
        super::super::plan::PlanItem::new(CORE_PROVIDER, "head", json!({})),
        RunnerCapabilities::default(),
        false,
    )
    .await;
    assert!(
        matches!(old_basal, Err(ComposeError::Preflight(PreflightError::Refused { code, .. }))
        if code == crate::flow_approvals::CAPABILITY_REQUIRED)
    );
    modules[1]["capabilities"]["provides"]
        .as_array_mut()
        .unwrap()
        .push(json!(crate::flow_approvals::CAPABILITY));
    let mut rebuilt = compose_codemode_head(&preflighter, &modules, true, true).await;
    let served = crate::forwarding_provider::ServedTools::from_catalog_modules(&modules);
    crate::runner_head_tools::use_runner_head_tools(&mut rebuilt, &modules, &served, false)
        .unwrap();
    let owners: Vec<_> = rebuilt
        .tool_items
        .iter()
        .flat_map(|item| {
            item.tools
                .iter()
                .filter(|tool| tool.name == "flow")
                .map(|_| item.item.provider.as_str())
        })
        .collect();
    assert_eq!(owners, ["basal"]);
    let plan = super::super::plan::build_plan(&rebuilt).unwrap();
    let basal_items: Vec<_> = plan.value["tool_items"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|item| item["provider"] == "basal")
        .collect();
    assert_eq!(
        basal_items,
        [&json!({"provider":"basal","preset":"head","params":{}})]
    );
    // Fetch on the runner's wire item, not the preflight cache. The
    // composed tools must equal what Basal returns for this exact preset.
    let request = json!({"preset":basal_items[0]["preset"],"params":basal_items[0]["params"]});
    let fetched = BasalPresetPort
        .catalog("basal", Path::new("/project"), request)
        .await
        .unwrap();
    let composed = plan.value["composition"]["providers"]
        .as_array()
        .unwrap()
        .iter()
        .find(|provider| provider["provider"] == "basal")
        .unwrap();
    let fetched_tools: Vec<_> = manifest_from_answer("basal", &fetched)
        .unwrap()
        .tools
        .into_iter()
        .map(|tool| json!({"name":tool.name,"capabilities":tool.capabilities}))
        .collect();
    assert_eq!(
        composed["tools"],
        json!(fetched_tools),
        "no missing or unexpected tools on Basal's head preset"
    );

    modules[1]["capabilities"]["provides"]
        .as_array_mut()
        .unwrap()
        .push(json!(cortexkit_role_tool_provider::SYSTEM_TEXT_DEFAULT));
    let preflighter = preflighter.with_system_text_preset_required(Some("basal".into()));
    let recovered = compose_session(
        "head-runner",
        &preflighter,
        &modules,
        Path::new("/project"),
        SessionKind::Head,
        super::super::plan::PlanItem::new(CORE_PROVIDER, "head", json!({})),
        RunnerCapabilities {
            declares_system_text_default: true,
            ..Default::default()
        },
        true,
    )
    .await
    .unwrap();
    let text = recovered
        .system_text_items
        .iter()
        .find(|item| item.provider == "basal")
        .unwrap();
    assert_eq!(
        text.preset.as_deref(),
        Some("head"),
        "the runner's refusal overrides the default claim on recovery"
    );
}

struct ChatGatewayPlanPort;
impl PreflightPort for ChatGatewayPlanPort {
    fn catalog<'a>(
        &'a self,
        module: &'a str,
        _: &'a Path,
        request: Value,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Value, PreflightError>> + Send + 'a>,
    > {
        Box::pin(async move {
            if module == "repository" {
                return Ok(json!({"tools":[{"name":"read","capabilities":["code.read/v1"]}]}));
            }
            assert!(request.get("preset").is_none());
            assert_eq!(request, json!({"params":{}}));
            Ok(json!({"tools":[{"name":"chat_reply","capabilities":["chat-gateway/v1"]}]}))
        })
    }

    fn describe<'a>(
        &'a self,
        module: &'a str,
        _: &'a Path,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Value, PreflightError>> + Send + 'a>,
    > {
        Box::pin(async move {
            Ok(serde_json::to_value(
                cortexkit_role_tool_provider::describe::RoleDescribe::new(
                    vec![cortexkit_role_tool_provider::describe::Major {
                        version: cortexkit_role_tool_provider::PROVIDES.into(),
                        ops: vec!["tool.catalog".into(), "role.describe".into()],
                        stability: "alpha".into(),
                    }],
                    "test",
                )
                .with_tool_capabilities(if module == "repository" {
                    vec!["code.read/v1"]
                } else {
                    vec!["chat-gateway/v1"]
                })
                .with_capabilities(if module == "repository" {
                    vec![]
                } else {
                    vec![RETIRED_CATALOG_CAPABILITY_FILTER.into()]
                }),
            )
            .unwrap())
        })
    }
}

#[tokio::test]
async fn runner_head_chat_gateway_item_names_the_capability_declarer_without_a_preset() {
    let modules = ["repository", "replaceable-chat-provider"]
        .map(|module| super::super::capability::module_fixture(module, &json!({"tools":[]})));
    let preflighter = Preflighter::new(
        Arc::new(ManifestCache::new()),
        ChatGatewayPlanPort,
        "machine",
    );
    for (refresh, optional) in [(false, false), (false, true), (true, true)] {
        let spec = compose_codemode_head(&preflighter, &modules, refresh, optional).await;
        let plan = super::super::plan::build_plan(&spec).unwrap();
        let item = plan.value["tool_items"]
            .as_array()
            .unwrap()
            .iter()
            .find(|item| item["provider"] == "replaceable-chat-provider")
            .expect("runner heads need the chat gateway tool item");
        let mut expected = json!({"provider":"replaceable-chat-provider","params":{}});
        if optional {
            expected["optional"] = json!(true);
        }
        assert_eq!(item, &expected);
        let tools = &plan.value["composition"]["providers"]
            .as_array()
            .unwrap()
            .iter()
            .find(|provider| provider["provider"] == "replaceable-chat-provider")
            .unwrap()["tools"];
        assert_eq!(
            tools,
            &json!([{"name":"chat_reply","capabilities":["chat-gateway/v1"]}])
        );
    }
}

#[tokio::test]
async fn runner_head_chat_gateway_missing_or_ambiguous_declarers_are_omitted() {
    for (names, reason) in [
        (vec!["repository"], "no_declarer"),
        (
            vec!["repository", "chat-one", "chat-two"],
            "multiple_declarers",
        ),
    ] {
        let modules: Vec<_> = names
            .into_iter()
            .map(|module| super::super::capability::module_fixture(module, &json!({"tools":[]})))
            .collect();
        let preflighter = Preflighter::new(
            Arc::new(ManifestCache::new()),
            ChatGatewayPlanPort,
            "machine",
        );
        let spec = compose_codemode_head(&preflighter, &modules, true, true).await;
        assert!(spec
            .tool_items
            .iter()
            .all(|item| item.tools.iter().all(|tool| tool.name != "chat_reply")));
        super::super::plan::build_plan(&spec).unwrap();
        let mut logs = Vec::new();
        let mut observations = spec.provider_observations;
        assert!(super::super::capability::discover_head_chat_gateway(
            &preflighter,
            &modules,
            Path::new("/project"),
            true,
            &mut observations,
            |line| logs.push(line.to_owned())
        )
        .await
        .is_none());
        assert!(
            logs.iter()
                .any(|line| line.contains(&format!("reason={reason}"))),
            "{logs:?}"
        );
        if reason == "multiple_declarers" {
            for module in ["chat-one", "chat-two"] {
                assert!(matches!(
                    observations.get(module),
                    Some(super::super::provider::ProviderObservation::Refused { .. })
                ));
            }
        }
    }
}

#[tokio::test]
async fn runner_head_codemode_item_is_capability_selected_without_a_preset() {
    let modules = ["repository", "replaceable-program-provider"]
        .map(|module| super::super::capability::module_fixture(module, &json!({"tools":[]})));
    let preflighter = Preflighter::new(
        Arc::new(ManifestCache::new()),
        CodemodePlanPort { filtering: true },
        "machine",
    );
    for (refresh, optional_tools) in [(false, true), (true, true), (false, false)] {
        let spec = compose_codemode_head(&preflighter, &modules, refresh, optional_tools).await;
        let plan = super::super::plan::build_plan(&spec).unwrap();
        let item = plan.value["tool_items"]
            .as_array()
            .unwrap()
            .iter()
            .find(|item| item["provider"] == "replaceable-program-provider")
            .expect("runner heads need the capability-selected codemode item");
        let mut expected = json!({"provider":"replaceable-program-provider","params":{}});
        if optional_tools {
            expected["optional"] = json!(true);
        }
        assert_eq!(item, &expected);
        let tools = &plan.value["composition"]["providers"]
            .as_array()
            .unwrap()
            .iter()
            .find(|provider| provider["provider"] == "replaceable-program-provider")
            .unwrap()["tools"];
        assert_eq!(
            tools,
            &json!([{"name":"codemode","capabilities":["basal:codemode/v1"]}])
        );
        let fetched = preflighter
            .port_for_tests()
            .catalog(
                "replaceable-program-provider",
                Path::new("/project"),
                json!({"params":item["params"]}),
            )
            .await
            .unwrap();
        assert_eq!(&fetched["tools"], tools);
    }
}

#[tokio::test]
async fn runner_head_codemode_provider_serves_its_guidance_as_a_preset_free_text_item() {
    let preflighter = Preflighter::new(
        Arc::new(ManifestCache::new()),
        CodemodePlanPort { filtering: true },
        "machine",
    );
    for (provider_default, runner_default, optional_tools) in [
        (true, true, true),
        (true, true, false),
        (true, false, true),
        (false, true, true),
    ] {
        let mut modules = ["repository", "replaceable-program-provider"]
            .map(|module| super::super::capability::module_fixture(module, &json!({"tools":[]})));
        if provider_default {
            modules[1]["capabilities"]["provides"] = json!([
                "tool-provider/v1",
                cortexkit_role_tool_provider::SYSTEM_TEXT_DEFAULT
            ]);
        }
        let spec = compose_session(
            "head-runner",
            &preflighter,
            &modules,
            Path::new("/project"),
            SessionKind::Head,
            super::super::plan::PlanItem::new(CORE_PROVIDER, "head", json!({})),
            RunnerCapabilities {
                declares_optional_tools: optional_tools,
                declares_system_text_default: runner_default,
                ..Default::default()
            },
            false,
        )
        .await
        .unwrap();
        let plan = super::super::plan::build_plan(&spec).unwrap();
        let texts = plan.value["system_text_items"].as_array().unwrap();
        let text = texts
            .iter()
            .find(|item| item["provider"] == "replaceable-program-provider");
        if provider_default {
            let mut expected = if runner_default {
                json!({"provider":"replaceable-program-provider","params":{}})
            } else {
                json!({"provider":"replaceable-program-provider","preset":"head","params":{}})
            };
            if optional_tools {
                expected["optional"] = json!(true);
            }
            assert_eq!(text, Some(&expected), "{texts:?}");
            assert_eq!(
                texts.last(),
                Some(&expected),
                "the guidance follows core's text"
            );
        } else {
            assert!(text.is_none(), "{texts:?}");
        }
        assert!(plan.value["tool_items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| item["provider"] == "replaceable-program-provider"));
    }
}

#[tokio::test]
async fn a_probe_plan_drops_the_codemode_guidance_with_the_codemode_tool() {
    let preflighter = Preflighter::new(
        Arc::new(ManifestCache::new()),
        CodemodePlanPort { filtering: true },
        "machine",
    );
    let mut modules = ["repository", "replaceable-program-provider"]
        .map(|module| super::super::capability::module_fixture(module, &json!({"tools":[]})));
    modules[1]["capabilities"]["provides"] = json!([
        "tool-provider/v1",
        cortexkit_role_tool_provider::SYSTEM_TEXT_DEFAULT
    ]);
    let mut spec = compose_session(
        "head-runner",
        &preflighter,
        &modules,
        Path::new("/project"),
        SessionKind::Head,
        super::super::plan::PlanItem::new(CORE_PROVIDER, "head", json!({})),
        RunnerCapabilities {
            declares_optional_tools: true,
            declares_system_text_default: true,
            ..Default::default()
        },
        false,
    )
    .await
    .unwrap();
    let provider = "replaceable-program-provider";
    assert!(spec
        .system_text_items
        .iter()
        .any(|item| item.provider == provider));
    crate::scenario::confine_plan(&mut spec);
    assert!(spec
        .tool_items
        .iter()
        .all(|item| item.item.provider != provider));
    assert!(
        spec.system_text_items
            .iter()
            .all(|item| item.provider != provider),
        "a probe keeps no guidance for a tool it lost"
    );
    assert!(spec
        .system_text_items
        .iter()
        .any(|item| item.provider == CORE_PROVIDER));
    let plan = super::super::plan::build_plan(&spec).unwrap();
    assert!(plan.value["composition"]["providers"]
        .as_array()
        .unwrap()
        .iter()
        .all(|entry| entry["provider"] != provider));
}

#[tokio::test]
async fn runner_head_codemode_missing_or_ambiguous_declarers_are_logged_and_omitted() {
    for (names, reason) in [
        (vec!["repository"], "no_declarer"),
        (
            vec!["repository", "program-one", "program-two"],
            "multiple_declarers",
        ),
    ] {
        let modules: Vec<_> = names
            .into_iter()
            .map(|module| super::super::capability::module_fixture(module, &json!({"tools":[]})))
            .collect();
        let preflighter = Preflighter::new(
            Arc::new(ManifestCache::new()),
            CodemodePlanPort { filtering: true },
            "machine",
        );
        let spec = compose_codemode_head(&preflighter, &modules, false, false).await;
        assert!(spec
            .tool_items
            .iter()
            .all(|item| item.tools.iter().all(|tool| tool.name != "codemode")));
        super::super::plan::build_plan(&spec).unwrap();
        let mut logs = Vec::new();
        let mut observations = spec.provider_observations;
        assert!(super::super::capability::discover_head_codemode(
            &preflighter,
            &modules,
            Path::new("/project"),
            false,
            &mut observations,
            |line| logs.push(line.to_owned()),
        )
        .await
        .is_none());
        assert!(
            logs.iter()
                .any(|line| line.contains(&format!("head_codemode_item_omitted reason={reason}"))),
            "{logs:?}"
        );
        if reason == "multiple_declarers" {
            for module in ["program-one", "program-two"] {
                assert!(matches!(
                    observations.get(module),
                    Some(super::super::provider::ProviderObservation::Refused { .. })
                ));
            }
        }
    }
}

#[tokio::test]
async fn runner_head_codemode_catalog_outage_is_an_inconclusive_provider_observation() {
    struct UnavailableCodemodePort;
    impl PreflightPort for UnavailableCodemodePort {
        fn catalog<'a>(
            &'a self,
            module: &'a str,
            cwd: &'a Path,
            request: Value,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<Value, PreflightError>> + Send + 'a>,
        > {
            Box::pin(async move {
                if module == "program-provider" {
                    return Err(PreflightError::Refused {
                        module: module.into(),
                        code: "module_warming".into(),
                        message: "warming".into(),
                        temporary: None,
                    });
                }
                CodemodePlanPort { filtering: true }
                    .catalog(module, cwd, request)
                    .await
            })
        }
        fn describe<'a>(
            &'a self,
            module: &'a str,
            cwd: &'a Path,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<Value, PreflightError>> + Send + 'a>,
        > {
            Box::pin(async move {
                CodemodePlanPort { filtering: true }
                    .describe(module, cwd)
                    .await
            })
        }
    }
    let modules = ["repository", "program-provider"]
        .map(|module| super::super::capability::module_fixture(module, &json!({"tools":[]})));
    let preflighter = Preflighter::new(
        Arc::new(ManifestCache::new()),
        UnavailableCodemodePort,
        "machine",
    );
    let spec = compose_codemode_head(&preflighter, &modules, true, true).await;
    assert!(spec
        .tool_items
        .iter()
        .all(|item| item.item.provider != "program-provider"));
    assert!(matches!(
        spec.provider_observations.get("program-provider"),
        Some(super::super::provider::ProviderObservation::Unavailable {
            stage: "tool.catalog",
            ..
        })
    ));
}

#[tokio::test]
async fn mason_codemode_without_presets_keeps_the_exact_catalog_through_runner_fetch() {
    let unfiltered = CodemodePlanPort { filtering: true }
        .catalog("basal", Path::new("/project"), json!({"params":{}}))
        .await
        .unwrap();
    assert_eq!(unfiltered["tools"][0]["name"], "codemode");
    let modules = ["repository", "basal"]
        .map(|module| super::super::capability::module_fixture(module, &json!({"tools":[]})));
    let preflighter = Preflighter::new(
        Arc::new(ManifestCache::new()),
        CodemodePlanPort { filtering: true },
        "machine",
    );
    let spec = compose_session(
        "broca",
        &preflighter,
        &modules,
        Path::new("/project"),
        SessionKind::Worker,
        worker_text("mason"),
        RunnerCapabilities {
            declares_optional_tools: true,
            ..Default::default()
        },
        false,
    )
    .await
    .unwrap();
    let plan = super::super::plan::build_plan(&spec).unwrap();
    let item = plan.value["tool_items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["provider"] == "basal")
        .expect("a capabilities-only Basal catalog must provide mason codemode");
    assert_eq!(
        item,
        &json!({"provider":"basal","params":{},"optional":true})
    );
    let composed = plan.value["composition"]["providers"]
        .as_array()
        .unwrap()
        .iter()
        .find(|provider| provider["provider"] == "basal")
        .unwrap();
    assert_eq!(
        composed["tools"],
        json!([{"name":"codemode","capabilities":["basal:codemode/v1"]}])
    );
    // Reissue the serialized item as a runner would, without the preflight cache.
    let mut request = item.clone();
    request.as_object_mut().unwrap().remove("provider");
    request.as_object_mut().unwrap().remove("optional");
    let fetched = CodemodePlanPort { filtering: true }
        .catalog("basal", Path::new("/project"), request)
        .await
        .unwrap();
    assert_eq!(fetched["tools"], composed["tools"]);
    assert!(CodemodePlanPort { filtering: true }
        .catalog(
            "basal",
            Path::new("/project"),
            json!({"preset":"worker","params":{}}),
        )
        .await
        .is_err());
}

#[tokio::test]
async fn mason_codemode_skip_logs_each_plan_and_names_reason() {
    struct SkipLog(Arc<std::sync::Mutex<Vec<String>>>);
    impl tracing::Subscriber for SkipLog {
        fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
            true
        }
        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }
        fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
        fn enter(&self, _: &tracing::span::Id) {}
        fn exit(&self, _: &tracing::span::Id) {}
        fn event(&self, event: &tracing::Event<'_>) {
            if event.metadata().name() != "mason_codemode_item_skipped" {
                return;
            }
            struct Reason(String);
            impl tracing::field::Visit for Reason {
                fn record_debug(
                    &mut self,
                    field: &tracing::field::Field,
                    value: &dyn std::fmt::Debug,
                ) {
                    if field.name() == "reason" {
                        self.0 = format!("{value:?}");
                    }
                }
            }
            let mut reason = Reason(String::new());
            event.record(&mut reason);
            self.0.lock().unwrap().push(reason.0);
        }
    }

    for (optional_tools, include_basal, expected) in [
        (false, true, Some("runner_optional_tools_unsupported")),
        (true, false, Some("basal_unavailable_or_unconfirmed")),
        (true, true, None),
    ] {
        let modules: Vec<_> = ["repository", "basal"]
            .into_iter()
            .filter(|module| include_basal || *module != "basal")
            .map(|module| super::super::capability::module_fixture(module, &json!({"tools":[]})))
            .collect();
        let preflighter = Preflighter::new(
            Arc::new(ManifestCache::new()),
            CodemodePlanPort { filtering: true },
            "machine",
        );
        let logs = Arc::new(std::sync::Mutex::new(Vec::new()));
        let _capture = tracing::subscriber::set_default(SkipLog(logs.clone()));
        for _ in 0..2 {
            compose_session(
                "broca",
                &preflighter,
                &modules,
                Path::new("/project"),
                SessionKind::Worker,
                worker_text("mason"),
                RunnerCapabilities {
                    declares_optional_tools: optional_tools,
                    ..Default::default()
                },
                false,
            )
            .await
            .unwrap();
        }
        let logs = logs.lock().unwrap();
        assert_eq!(
            logs.len(),
            if expected.is_some() { 2 } else { 0 },
            "{logs:?}"
        );
        if let Some(reason) = expected {
            assert!(
                logs.iter().all(|line| line == &format!("{reason:?}")),
                "{logs:?}"
            );
        }
    }
}

#[tokio::test]
async fn codemode_capability_is_added_only_to_the_mason_fetch_plan() {
    let modules = vec![
        super::super::capability::module_fixture(
            "repository",
            &json!({"tools":[{"name":"read","capabilities":["code.read/v1"]}]}),
        ),
        super::super::capability::module_fixture(
            "basal",
            &json!({"tools":[{"name":"codemode","capabilities":["basal:codemode/v1"]}]}),
        ),
    ];
    for filtering in [false, true] {
        for (kind, role, optional_tools, expected) in [
            (SessionKind::Worker, "mason", true, true),
            (SessionKind::Worker, "mason", false, false),
            (SessionKind::Worker, "sidekick.reader", true, false),
            (SessionKind::Worker, "other", true, false),
            (SessionKind::Reader, "mason", true, false),
        ] {
            let preflighter = Preflighter::new(
                Arc::new(ManifestCache::new()),
                CodemodePlanPort { filtering },
                "machine",
            );
            let spec = compose_session(
                "broca",
                &preflighter,
                &modules,
                Path::new("/project"),
                kind,
                worker_text(role),
                RunnerCapabilities {
                    declares_optional_tools: optional_tools,
                    ..Default::default()
                },
                false,
            )
            .await
            .unwrap();
            let basal = spec
                .tool_items
                .iter()
                .find(|item| item.item.provider == "basal");
            assert_eq!(basal.is_some(), expected, "{kind:?} {role}");
            if let Some(item) = basal {
                assert!(item.item.optional);
                assert_eq!(item.item.preset, None);
                assert!(item.item.params.is_empty());
                assert_eq!(
                    item.tools
                        .iter()
                        .map(|tool| tool.name.as_str())
                        .collect::<Vec<_>>(),
                    ["codemode"]
                );
                assert_eq!(item.tools[0].capabilities, ["basal:codemode/v1"]);
            }
        }
    }
}

impl PreflightPort for ManagedReadOnlyPort {
    fn catalog<'a>(
        &'a self,
        module: &'a str,
        _: &'a Path,
        request: Value,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Value, PreflightError>> + Send + 'a>,
    > {
        Box::pin(async move {
            assert_eq!(module, "repository");
            if request.get("preset").is_none() {
                assert!(request.get("params").is_none_or(|params| params
                    .as_object()
                    .is_some_and(|params| params.is_empty())));
                return Ok(super::super::synthetic_role_catalog(
                    json!({"tools":[
                        {"name":"read","capabilities":["code.read/v1"]},
                        {"name":"edit","capabilities":["code.edit/v1"]}
                    ]}),
                    &request,
                ));
            }
            assert_eq!(request["preset"], "reader");
            assert_eq!(request["params"]["scope"], "read");
            assert_eq!(request["params"]["behavior"], "autonomous");
            assert!(request["params"].get("allow_paths").is_none());
            Ok(json!({"tools":[{"name":"read","capabilities":["code.read/v1"]}]}))
        })
    }

    fn describe<'a>(
        &'a self,
        module: &'a str,
        _: &'a Path,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Value, PreflightError>> + Send + 'a>,
    > {
        Box::pin(async move {
            assert_eq!(module, "repository");
            Ok(serde_json::to_value(
                cortexkit_role_tool_provider::describe::RoleDescribe::new(
                    vec![cortexkit_role_tool_provider::describe::Major {
                        version: cortexkit_role_tool_provider::PROVIDES.into(),
                        ops: vec![
                            cortexkit_role_tool_provider::ops::ROLE_DESCRIBE.into(),
                            cortexkit_role_tool_provider::ops::TOOL_CATALOG.into(),
                        ],
                        stability: "alpha".into(),
                    }],
                    "test",
                )
                .with_tool_capabilities(["code.read/v1", "code.edit/v1"]),
            )
            .unwrap())
        })
    }
}

#[tokio::test]
async fn managed_read_only_worker_composes_helpers_without_repository_editing() {
    let modules = vec![super::super::capability::module_fixture(
        "repository",
        &json!({"tools":[
            {"name":"read","capabilities":["code.read/v1"]}, {"name":"edit","capabilities":["code.edit/v1"]}
        ]}),
    )];
    let preflighter = Preflighter::new(
        Arc::new(ManifestCache::new()),
        ManagedReadOnlyPort,
        "machine",
    );
    let spec = compose_session(
        "broca",
        &preflighter,
        &modules,
        Path::new("/project"),
        SessionKind::ReadOnlyWorker,
        worker_text("sidekick.explore"),
        RunnerCapabilities::default(),
        false,
    )
    .await
    .unwrap();
    let plan = super::super::plan::build_plan(&spec).unwrap().value;
    let core = spec
        .tool_items
        .iter()
        .find(|item| item.item.provider == CORE_PROVIDER)
        .unwrap();
    assert_eq!(core.item.preset.as_deref(), Some("worker"));
    for helper in ["ask", "notify", "knowhow", "sidekick"] {
        assert!(
            core.tools.iter().any(|tool| tool.name == helper),
            "missing {helper}: {plan}"
        );
    }
    let repository = spec
        .tool_items
        .iter()
        .find(|item| item.item.provider == "repository")
        .unwrap();
    assert_eq!(repository.item.preset.as_deref(), Some("reader"));
    assert_eq!(
        repository
            .tools
            .iter()
            .map(|tool| tool.name.as_str())
            .collect::<Vec<_>>(),
        ["read"]
    );
    assert!(spec
        .tool_items
        .iter()
        .all(|item| item.item.provider != MAGIC_CONTEXT_PROVIDER));
}

async fn compose_search_preflight(
    kind: SessionKind,
    discovery: Value,
    search: Result<Value, PreflightError>,
) -> (PlanSpec, Vec<Value>) {
    let (spec, requests, _) = compose_search_with_support(kind, discovery, search, true).await;
    (spec, requests)
}

async fn compose_search_with_support(
    kind: SessionKind,
    discovery: Value,
    search: Result<Value, PreflightError>,
    filter_supported: bool,
) -> (PlanSpec, Vec<Value>, Vec<String>) {
    compose_search_for_runner(kind, discovery, search, filter_supported, true).await
}

async fn compose_search_for_runner(
    kind: SessionKind,
    discovery: Value,
    search: Result<Value, PreflightError>,
    filter_supported: bool,
    optional_tools_supported: bool,
) -> (PlanSpec, Vec<Value>, Vec<String>) {
    let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
    let descriptions = Arc::new(std::sync::Mutex::new(Vec::new()));
    let modules = vec![
        super::super::capability::module_fixture(
            "repository",
            &json!({"tools":[{"name":"read","capabilities":["code.read/v1"]}]}),
        ),
        super::super::capability::module_fixture("plexus", &discovery),
        {
            let mut basal = super::super::capability::module_fixture(
                "basal",
                &json!({"tools":basal_head_tools()}),
            );
            basal["capabilities"]["provides"]
                .as_array_mut()
                .unwrap()
                .push(json!(crate::flow_approvals::CAPABILITY));
            basal
        },
        super::super::capability::module_fixture(
            "cerebellum",
            &json!({"tools":[{"name":"browser_use","capabilities":["browser.use/v1"]}]}),
        ),
    ];
    let port = SearchCatalogPort {
        search,
        requests: Arc::clone(&requests),
        descriptions: Arc::clone(&descriptions),
        filter_supported,
    };
    let preflighter = Preflighter::new(Arc::new(ManifestCache::new()), port, "machine");
    let spec = compose_session(
        "broca",
        &preflighter,
        &modules,
        Path::new("/project"),
        kind,
        worker_text("mason"),
        RunnerCapabilities {
            declares_optional_tools: optional_tools_supported,
            ..Default::default()
        },
        false,
    )
    .await
    .expect("optional search must not prevent a launch");
    let requests = requests.lock().unwrap().clone();
    let descriptions = descriptions.lock().unwrap().clone();
    (spec, requests, descriptions)
}

#[tokio::test]
async fn plexus_call_key_catalogs_compose_worker_and_reader_plans() {
    use super::super::plexus_call_key_samples::sample;

    for (kind, preset, names) in [
        (
            SessionKind::Worker,
            "worker",
            &["code_search", "web_search"][..],
        ),
        (SessionKind::Reader, "reader", &["code_search"][..]),
    ] {
        let reply = sample(&format!("tool-catalog-presets/{preset}.reply.json"));
        let (spec, requests) = compose_search_catalogs(kind, reply.clone(), reply.clone()).await;
        assert_eq!(requests, [json!({"preset":preset,"params":{}})]);
        let plan = super::super::plan::build_plan(&spec).unwrap();
        let tools = &plan.value["composition"]["providers"]
            .as_array()
            .unwrap()
            .iter()
            .find(|item| item["provider"] == "plexus")
            .unwrap()["tools"];
        assert_eq!(
            tools
                .as_array()
                .unwrap()
                .iter()
                .map(|tool| tool["name"].as_str().unwrap())
                .collect::<Vec<_>>(),
            names
        );
    }
}

#[tokio::test]
async fn direct_search_worker_composes_vendored_preflight_catalog() {
    let reply = plexus_vector("preflight-worker-search.reply.json");
    let (spec, requests) =
        compose_search_catalogs(SessionKind::Worker, reply.clone(), reply.clone()).await;
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0], json!({"preset":"worker","params":{}}));
    let item = spec
        .tool_items
        .iter()
        .find(|item| item.item.provider == "plexus")
        .unwrap();
    assert_eq!(item.item.preset.as_deref(), Some("worker"));
    assert!(item.item.optional);
    assert_eq!(
        item.item.params,
        requests[0]["params"].as_object().unwrap().clone()
    );
    assert_eq!(
        item.tools,
        vec![
            ComposedTool::new("web_search", &["plexus:web.search/v1", "web.search/v1"]),
            ComposedTool::new(
                "code_search",
                &["code.search.public/v1", "plexus:code.search/v1"]
            ),
        ]
    );
    assert_eq!(
        manifest_from_answer("plexus", &reply)
            .unwrap()
            .catalog_tools,
        reply["tools"].as_array().unwrap().clone(),
    );
    let fetched = plexus_vector("plan-reader-search.reply.json");
    assert_eq!(reply["tools"], fetched["tools"]);
    assert_eq!(
        item.tools,
        manifest_from_answer("plexus", &fetched).unwrap().tools
    );
    super::super::plan::build_plan(&spec).unwrap();
}

#[tokio::test]
async fn optional_search_requires_the_runner_advertisement() {
    let reply = plexus_vector("preflight-worker-search.reply.json");
    for kind in [SessionKind::Worker, SessionKind::Reader] {
        let answer = if kind == SessionKind::Reader {
            reader_code_catalog(reply.clone())
        } else {
            reply.clone()
        };
        let (unsupported, requests, _) =
            compose_search_for_runner(kind, reply.clone(), Ok(answer.clone()), true, false).await;
        assert!(
            requests.is_empty(),
            "an older runner needs no search preflight"
        );
        let unsupported = crate::fetch_plan::plan::build_plan(&unsupported).unwrap();
        assert!(!unsupported.value["tool_items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| item["provider"] == "plexus"));
        assert!(!unsupported.value["composition"]["providers"]
            .as_array()
            .unwrap()
            .iter()
            .any(|provider| provider["provider"] == "plexus"));
        assert!(unsupported.tool_names.contains(&"read".into()));
        assert!(!unsupported
            .tool_names
            .iter()
            .any(|name| matches!(name.as_str(), "web_search" | "code_search")));

        let (supported, requests, _) =
            compose_search_for_runner(kind, reply.clone(), Ok(answer), true, true).await;
        assert_eq!(requests.len(), 1);
        let supported = crate::fetch_plan::plan::build_plan(&supported).unwrap();
        let search = supported.value["tool_items"]
            .as_array()
            .unwrap()
            .iter()
            .find(|item| item["provider"] == "plexus")
            .unwrap();
        assert_eq!(search["optional"], true);
        let required_tools: Vec<_> = supported.value["tool_items"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|item| item["provider"] != "plexus")
            .cloned()
            .collect();
        assert_eq!(
            unsupported.value["tool_items"],
            json!(required_tools),
            "required provider items are unchanged"
        );
        assert_eq!(
            unsupported.value["system_text_items"],
            supported.value["system_text_items"]
        );
    }
}

#[tokio::test]
async fn direct_search_is_optional_but_essential_provider_items_stay_required() {
    let reply = plexus_vector("preflight-worker-search.reply.json");
    for kind in [SessionKind::Head, SessionKind::Worker, SessionKind::Reader] {
        let answer = if kind == SessionKind::Reader {
            reader_code_catalog(reply.clone())
        } else {
            reply.clone()
        };
        let (spec, _) = compose_search_catalogs(kind, reply.clone(), answer).await;
        let built = super::super::plan::build_plan(&spec).unwrap();
        assert_eq!(
            built.value["tool_items"]
                .as_array()
                .unwrap()
                .iter()
                .any(|item| item["provider"] == "plexus"),
            kind != SessionKind::Head
        );
        for item in built.value["tool_items"].as_array().unwrap() {
            if item["provider"] == "plexus" {
                assert_eq!(item["optional"], true);
            } else {
                assert!(item.get("optional").is_none(), "{item}");
            }
        }
        for item in built.value["system_text_items"].as_array().unwrap() {
            assert!(item.get("optional").is_none(), "{item}");
        }
    }
}

#[tokio::test]
async fn direct_search_worker_plan_uses_the_parameter_free_preset() {
    let registration = plexus_vector("preflight-worker-search.reply.json");
    let code_only = reader_code_catalog(registration.clone());
    let (spec, requests) =
        compose_search_catalogs(SessionKind::Worker, registration, code_only).await;
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0], json!({"preset":"worker","params":{}}));
    let item = spec
        .tool_items
        .iter()
        .find(|item| item.item.provider == "plexus")
        .unwrap();
    assert_eq!(
        item.item.params,
        requests[0]["params"].as_object().unwrap().clone()
    );
    assert_eq!(
        item.tools
            .iter()
            .map(|tool| tool.name.as_str())
            .collect::<Vec<_>>(),
        ["code_search"]
    );
    let built = super::super::plan::build_plan(&spec).unwrap();
    assert!(built.tool_names.contains(&"code_search".to_owned()));
    assert!(!built.tool_names.contains(&"web_search".to_owned()));
}

#[tokio::test]
async fn direct_search_uses_exact_live_presets_without_legacy_filter_advertisement() {
    for kind in [
        SessionKind::Worker,
        SessionKind::Reader,
        SessionKind::ReadOnlyWorker,
    ] {
        let preset = if kind == SessionKind::Worker {
            "worker"
        } else {
            "reader"
        };
        let answer = super::super::capability_preset_catalog_fixture("plexus", preset);
        let (spec, requests, descriptions) =
            compose_search_with_support(kind, answer.clone(), Ok(answer), false).await;
        assert_eq!(requests, [json!({"preset":preset,"params":{}})]);
        assert_eq!(
            descriptions,
            ["basal", "cerebellum", "plexus", "repository"]
        );
        let built = super::super::plan::build_plan(&spec).unwrap();
        assert!(built.tool_names.contains(&"read".to_owned()));
        assert!(built.tool_names.contains(&"code_search".to_owned()));
        assert_eq!(
            built.tool_names.contains(&"web_search".to_owned()),
            kind == SessionKind::Worker
        );
    }
}

#[tokio::test]
async fn direct_search_reader_composes_only_public_code_from_vendored_catalog() {
    let reply = plexus_vector("preflight-reader-search.reply.json");
    let code_only = reader_code_catalog(reply.clone());
    let (spec, requests) =
        compose_search_catalogs(SessionKind::Reader, reply, code_only.clone()).await;
    assert_eq!(requests.len(), 1);
    let expected_request = json!({"preset":"reader","params":{}});
    assert_eq!(requests[0], expected_request);
    let item = spec
        .tool_items
        .iter()
        .find(|item| item.item.provider == "plexus")
        .unwrap();
    assert_eq!(item.item.preset.as_deref(), Some("reader"));
    assert_eq!(
        item.item.params,
        expected_request["params"].as_object().unwrap().clone()
    );
    assert_eq!(
        item.tools,
        vec![ComposedTool::new(
            "code_search",
            &["code.search.public/v1", "plexus:code.search/v1"]
        ),]
    );
    let fetched = reader_code_catalog(plexus_vector("plan-reader-search.reply.json"));
    assert_eq!(code_only["tools"], fetched["tools"]);
    assert_eq!(
        item.tools,
        manifest_from_answer("plexus", &fetched).unwrap().tools
    );
    let built = super::super::plan::build_plan(&spec).unwrap();
    assert!(built.tool_names.contains(&"code_search".to_owned()));
    assert!(!built.tool_names.contains(&"web_search".to_owned()));
}

#[tokio::test]
async fn direct_search_preflight_refuses_github_without_requested_tag() {
    let mut search = plexus_vector("preflight-worker-search.reply.json");
    let github = plexus_vector("preflight-github.reply.json")["tools"][0].clone();
    assert_eq!(github["name"], "github");
    assert_eq!(github["capabilities"], json!(["plexus:github.facade/v1"]));
    search["tools"].as_array_mut().unwrap().push(github);
    // The runner would fetch the entire preset, including GitHub, so we must omit it.
    let (spec, requests) =
        compose_search_catalogs(SessionKind::Worker, search.clone(), search).await;
    assert_eq!(requests.len(), 1, "search preflight was reached");
    assert!(spec
        .tool_items
        .iter()
        .all(|item| item.item.provider != "plexus"));
    let built = super::super::plan::build_plan(&spec).unwrap();
    assert!(!built.tool_names.contains(&"github".to_owned()));
    assert!(!built.tool_names.contains(&"code_search".to_owned()));
    assert!(built.tool_names.contains(&"read".to_owned()));
}

#[tokio::test]
async fn direct_search_unfiltered_provider_degrades_without_failing_launch() {
    let mut unfiltered = plexus_vector("preflight-worker-search.reply.json");
    unfiltered["tools"].as_array_mut().unwrap().extend(
        plexus_vector("preflight-github.reply.json")["tools"]
            .as_array()
            .unwrap()
            .clone(),
    );
    for kind in [SessionKind::Worker, SessionKind::Reader] {
        let (spec, requests) =
            compose_search_catalogs(kind, unfiltered.clone(), unfiltered.clone()).await;
        assert_eq!(requests.len(), 1, "search preflight was reached");
        assert!(spec
            .tool_items
            .iter()
            .all(|item| item.item.provider != "plexus"));
        let built = super::super::plan::build_plan(&spec).unwrap();
        assert!(built.tool_names.contains(&"read".to_owned()));
        for name in ["github", "code_search", "web_search"] {
            assert!(!built.tool_names.contains(&name.to_owned()));
        }
    }
}

#[tokio::test]
async fn direct_search_preflight_transport_error_skips_provider_without_failing_launch() {
    let discovery = plexus_vector("preflight-worker-search.reply.json");
    for kind in [SessionKind::Worker, SessionKind::Reader] {
        let error = PreflightError::Transport {
            module: "plexus".into(),
            stage: "route.open",
            code: "preflight_transport".into(),
            message: "provider connection closed".into(),
        };
        let (spec, requests) = compose_search_preflight(kind, discovery.clone(), Err(error)).await;
        assert_eq!(requests.len(), 1, "optional search preflight was reached");
        assert!(spec
            .tool_items
            .iter()
            .all(|item| item.item.provider != "plexus"));
        let built = super::super::plan::build_plan(&spec).unwrap();
        assert!(built.tool_names.contains(&"read".to_owned()));
        assert!(!built.tool_names.contains(&"code_search".to_owned()));
        assert!(!built.tool_names.contains(&"web_search".to_owned()));
    }
}

#[tokio::test]
async fn direct_search_preflight_other_errors_skip_provider_without_failing_launch() {
    let discovery = plexus_vector("preflight-worker-search.reply.json");
    let replies = [
        Err(PreflightError::Timeout {
            module: "plexus".into(),
            stage: "tool.catalog",
            elapsed_ms: 3000,
        }),
        Err(PreflightError::Transport {
            module: "plexus".into(),
            stage: "route.open",
            code: "preflight_not_sent".into(),
            message: "route admission timed out before sending".into(),
        }),
        Err(PreflightError::Refused {
            module: "plexus".into(),
            code: "invalid_request".into(),
            message: "search preset refused".into(),
            temporary: None,
        }),
        Err(PreflightError::PlanParamRefused {
            module: "plexus".into(),
            message: "search policy refused".into(),
            detail: json!({"field":"preset"}),
        }),
        Err(PreflightError::Malformed {
            module: "plexus".into(),
            message: "catalog reply unavailable".into(),
        }),
        Ok(json!({"tools":null})),
    ];
    for kind in [SessionKind::Worker, SessionKind::Reader] {
        for reply in &replies {
            let (spec, requests) =
                compose_search_preflight(kind, discovery.clone(), reply.clone()).await;
            assert_eq!(requests.len(), 1, "optional search preflight was reached");
            assert!(spec
                .tool_items
                .iter()
                .all(|item| item.item.provider != "plexus"));
            let built = super::super::plan::build_plan(&spec).unwrap();
            assert!(built.tool_names.contains(&"read".to_owned()));
            assert!(!built.tool_names.contains(&"code_search".to_owned()));
            assert!(!built.tool_names.contains(&"web_search".to_owned()));
        }
    }
}

#[test]
fn direct_search_composition_contains_only_requested_tags_and_never_changes_heads() {
    use super::super::plan::{build_plan, ComposedTool, Manifests};
    let mut provider = super::super::capability::search_fixture();
    provider
        .manifest
        .tools
        .push(ComposedTool::new("workspace_search", &["code.search/v1"]));
    provider
        .manifest
        .tools
        .push(ComposedTool::new("github_write", &[]));
    for kind in [SessionKind::Head, SessionKind::Worker, SessionKind::Reader] {
        provider.preset = Some(kind.role_preset().into());
        let mut spec = session_spec(
            kind,
            worker_text("mason"),
            &Manifests::default(),
            RunnerCapabilities {
                declares_optional_tools: true,
                ..Default::default()
            },
        );
        let before = build_plan(&spec).unwrap();
        let texts = spec.system_text_items.clone();
        spec.tool_items
            .extend(direct_search_items(kind, &[provider.clone()]));
        assert_eq!(spec.system_text_items, texts);
        let after = build_plan(&spec).unwrap();
        if kind == SessionKind::Head {
            assert_eq!(after.value, before.value);
            assert_eq!(after.identity, before.identity);
        } else {
            let tools = spec
                .tool_items
                .iter()
                .find(|item| item.item.provider == "public-search-provider")
                .unwrap();
            assert_eq!(tools.item.preset.as_deref(), Some(kind.role_preset()));
            assert!(tools.item.params.is_empty());
            assert_eq!(
                tools
                    .tools
                    .iter()
                    .map(|tool| tool.name.as_str())
                    .collect::<Vec<_>>(),
                if kind == SessionKind::Worker {
                    vec!["web_search", "code_search"]
                } else {
                    vec!["code_search"]
                }
            );
            assert!(!after.tool_names.contains(&"github_write".to_owned()));
            assert!(!after.tool_names.contains(&"workspace_search".to_owned()));
            let composition = after.value["composition"]["providers"].as_array().unwrap();
            let selected = composition
                .iter()
                .find(|item| item["provider"] == "public-search-provider")
                .unwrap();
            assert_eq!(
                selected["tools"].as_array().unwrap().len(),
                if kind == SessionKind::Worker { 2 } else { 1 }
            );
        }
    }
}
use crate::flow_relay::test_support::read_frame;
use subc_protocol::{Flags, Frame, FrameType, Priority};
use subc_transport::{authenticate_server, write_frame};
#[path = "aft_bind_bursts_tests.rs"]
mod aft_bind_bursts_tests;
use tokio::{
    io::AsyncReadExt,
    net::{TcpListener, TcpStream},
};

const KEY: [u8; 32] = [7; 32];
const DAEMON: [u8; 16] = [0; 16];

async fn fixture() -> (tempfile::TempDir, PathBuf, TcpListener) {
    let temp = tempfile::Builder::new()
        .prefix("preflight-transport-")
        .tempdir_in(prefrontal_test_support::scratch_root())
        .unwrap();
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let path = temp.path().join("connection.json");
    std::fs::write(&path, serde_json::to_vec(&json!({
        "schema": 1, "endpoints": [{"host": "127.0.0.1", "port": listener.local_addr().unwrap().port()}],
        "key": KEY.to_vec(), "daemon_id": DAEMON.to_vec(), "pid": std::process::id(), "daemon_ver": "0.46.0"
    })).unwrap()).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    (temp, path, listener)
}

async fn close_before_proof(listener: &TcpListener) {
    let (mut stream, _) = listener.accept().await.unwrap();
    // Drain ClientHello before closing so TCP reports EOF, not a reset caused
    // by unread data. No application frame has crossed the auth boundary.
    let len = stream.read_u32_le().await.unwrap();
    assert!(len < 4096);
    let mut hello = vec![0; len as usize];
    stream.read_exact(&mut hello).await.unwrap();
    let hello: Value = serde_json::from_slice(&hello).unwrap();
    assert!(hello.get("client_nonce").is_some());
}

async fn authenticated(listener: &TcpListener) -> TcpStream {
    let (mut stream, _) = listener.accept().await.unwrap();
    authenticate_server(&mut stream, &KEY, &DAEMON, "test", Duration::from_secs(2))
        .await
        .unwrap();
    stream
}

async fn respond(stream: &mut TcpStream, request: &Frame, body: Value) {
    let frame = Frame::build(
        FrameType::Response,
        Flags::new(false, Priority::Passive, false),
        request.header.channel,
        request.header.epoch,
        request.header.corr,
        serde_json::to_vec(&body).unwrap(),
    )
    .unwrap();
    write_frame(stream, &frame).await.unwrap();
}

/// Model Runner names `tool-result/v1` in its catalog only to a connection that
/// declared it. A program's list goes to the executor in place of its own read,
/// so it has to be asked for as the executor would; a plan's list isn't.
#[tokio::test]
async fn only_a_programs_catalog_is_read_with_the_executors_reply_formats() {
    let (_temp, path, listener) = fixture().await;
    let server = tokio::spawn(async move {
        let mut stream = authenticated(&listener).await;
        let mut formats = std::collections::HashMap::new();
        while let Ok(Some(frame)) = read_frame(&mut stream).await {
            if frame.header.ty != FrameType::Request {
                continue;
            }
            let body: Value = serde_json::from_slice(&frame.body).unwrap();
            if frame.header.channel == 0 && body["op"] == "route.open" {
                let channel = 6 + u16::try_from(formats.len()).unwrap();
                let declared = body["consumer_capabilities"].clone();
                let format =
                    if declared == json!(["held-reply/v1", "held-update/v1", "tool-result/v1"]) {
                        "tool-result/v1"
                    } else {
                        assert!(declared.is_null(), "{declared}");
                        "content/v1"
                    };
                formats.insert(channel, format);
                respond(
                    &mut stream,
                    &frame,
                    json!({"op":"route.open", "route_channel":channel, "route_epoch":3}),
                )
                .await;
            } else if frame.header.channel == 0 {
                respond(&mut stream, &frame, json!({"op": body["op"]})).await;
            } else {
                assert_eq!(body["name"], "tool.catalog");
                let tool =
                    json!({"name":"llm_complete", "result_format": formats[&frame.header.channel]});
                respond(&mut stream, &frame, json!({ "tools": [tool] })).await;
            }
        }
    });
    let scope = crate::flow_relay::HeadScope {
        agent_id: "agent".into(),
        session_id: "session".into(),
        harness: "runner".into(),
        scope_ref: "0123456789abcdef0123456789abcdef".into(),
        scope_epoch: 7,
        attributes: subc_protocol::scope::ScopeAttributes::default(),
    };
    let mut port = SubcPreflightPort::new(path).with_head_scope(scope.clone());
    port.launch_nonce_override = Some("nonce-core".into());
    let root = Path::new(prefrontal_test_support::test_absolute_path!("/project"));
    let format = |answer: Value| answer["tools"][0]["result_format"].clone();
    let (program, plan) = tokio::time::timeout(Duration::from_secs(5), async {
        (
            port.scoped_run_catalog("broca", root, json!({}), &scope)
                .await,
            port.catalog("broca", root, json!({})).await,
        )
    })
    .await
    .unwrap();
    assert_eq!(format(program.unwrap()), "tool-result/v1");
    assert_eq!(format(plan.unwrap()), "content/v1");
    server.abort();
}

#[tokio::test]
async fn shared_preflight_route_keeps_reversed_describe_and_catalog_replies_separate() {
    for scoped in [false, true] {
        let (_temp, path, listener) = fixture().await;
        let (stop_server, mut stopped) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let mut stream = authenticated(&listener).await;
            let mut pending = Vec::new();
            loop {
                let frame = tokio::select! {
                    frame = read_frame(&mut stream) => frame.unwrap().unwrap(),
                    _ = &mut stopped => break,
                };
                if frame.header.ty != FrameType::Request {
                    continue;
                }
                let body: Value = serde_json::from_slice(&frame.body).unwrap();
                if frame.header.channel == 0 {
                    match body["op"].as_str().unwrap() {
                        "route.open" => {
                            assert_eq!(
                                body["target"],
                                json!({"kind":"tool_provider", "module_id":"cerebellum"})
                            );
                            assert_eq!(body.get("scope").is_some(), scoped);
                            assert!(body["identity"].get("project_root").is_none());
                            assert_eq!(body["identity"]["harness"], "runner");
                            assert_eq!(
                                body["identity"]["session"],
                                if scoped {
                                    "worker-session"
                                } else {
                                    "preflight"
                                }
                            );
                            if scoped {
                                assert_eq!(
                                    body["scope"]["ref"],
                                    "0123456789abcdef0123456789abcdef"
                                );
                                assert_eq!(body["scope"]["scope_epoch"], 7);
                            }
                            respond(
                                &mut stream,
                                &frame,
                                json!({"op":"route.open", "route_channel":6, "route_epoch":3}),
                            )
                            .await;
                        }
                        "route.close" => {
                            assert_eq!(pending.len(), 2);
                            respond(&mut stream, &frame, json!({"op":"route.close"})).await;
                            break;
                        }
                        op => panic!("unexpected op {op}"),
                    }
                } else {
                    assert_eq!((frame.header.channel, frame.header.epoch), (6, 3));
                    match body["name"].as_str().unwrap() {
                        "role.describe" => assert_eq!(body["arguments"], json!({})),
                        "tool.catalog" => {
                            assert_eq!(body["arguments"], json!({"preset":"reader", "params":{}}))
                        }
                        op => panic!("unexpected op {op}"),
                    }
                    pending.push((frame, body));
                    if pending.len() == 2 {
                        assert_ne!(pending[0].0.header.corr, pending[1].0.header.corr);
                        // Reverse delivery on the same route must still select each
                        // request's waiter, not the next waiter in arrival order.
                        for (frame, body) in pending.iter().rev() {
                            let reply = match body["name"].as_str().unwrap() {
                                "role.describe" => {
                                    json!({"majors":[], "implementation_version":"test"})
                                }
                                "tool.catalog" => json!({"tools":[]}),
                                op => panic!("unexpected provider op {op}"),
                            };
                            respond(&mut stream, frame, reply).await;
                        }
                    }
                }
            }
        });
        let mut port = SubcPreflightPort::new(path);
        if scoped {
            port = port.with_head_scope(crate::flow_relay::HeadScope {
                agent_id: "worker-agent".into(),
                session_id: "worker-session".into(),
                harness: "runner".into(),
                scope_ref: "0123456789abcdef0123456789abcdef".into(),
                scope_epoch: 7,
                attributes: subc_protocol::scope::ScopeAttributes::default(),
            });
            port.launch_nonce_override = Some("nonce-core".into());
        }
        let (describe, catalog) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(
                port.describe(
                    "cerebellum",
                    Path::new(prefrontal_test_support::test_absolute_path!("/worker"))
                ),
                port.catalog(
                    "cerebellum",
                    Path::new(prefrontal_test_support::test_absolute_path!("/worker")),
                    json!({"preset":"reader", "params":{}})
                )
            )
        })
        .await
        .unwrap();
        assert_eq!(
            describe.unwrap(),
            json!({"majors":[], "implementation_version":"test"})
        );
        assert_eq!(catalog.unwrap(), json!({"tools":[]}));
        let _ = stop_server.send(());
        tokio::time::timeout(Duration::from_secs(5), server)
            .await
            .unwrap()
            .unwrap();
    }
}

#[test]
fn malformed_describe_diagnostic_is_bounded_and_preserves_exact_bytes() {
    let reply = br#"{"outcome":"consent_unavailable","reason":"worker_head_unavailable"}"#;
    assert_eq!(
        malformed_describe_reply_prefix("role.describe", reply),
        Some(reply.as_slice())
    );
    assert_eq!(malformed_describe_reply_prefix("tool.catalog", reply), None);
    assert_eq!(
        malformed_describe_reply_prefix(
            "role.describe",
            br#"{"majors":[],"implementation_version":"test"}"#
        ),
        None
    );
    let mut long = reply.to_vec();
    long.extend(std::iter::repeat_n(b' ', 1024));
    assert_eq!(
        malformed_describe_reply_prefix("role.describe", &long),
        Some(&long[..512])
    );
    assert_eq!(
        malformed_describe_reply_prefix("role.describe", b"\xff\n"),
        Some(b"\xff\n".as_slice())
    );
}

enum LaunchCatalogReply {
    Stalled,
    Unknown,
    Refused,
    Ready,
    ReadyAfter(Duration),
}

struct LaunchCatalogPort {
    replies: std::sync::Mutex<std::collections::VecDeque<LaunchCatalogReply>>,
    calls: std::sync::Mutex<Vec<tokio::time::Instant>>,
}

impl LaunchCatalogPort {
    fn new(replies: impl IntoIterator<Item = LaunchCatalogReply>) -> Self {
        Self {
            replies: std::sync::Mutex::new(replies.into_iter().collect()),
            calls: std::sync::Mutex::new(Vec::new()),
        }
    }
}

impl PreflightPort for &LaunchCatalogPort {
    fn catalog<'a>(
        &'a self,
        _: &'a str,
        _: &'a Path,
        request: Value,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Value, PreflightError>> + Send + 'a>,
    > {
        Box::pin(async move {
            self.calls.lock().unwrap().push(tokio::time::Instant::now());
            let reply = self
                .replies
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or(LaunchCatalogReply::Ready);
            match reply {
                LaunchCatalogReply::Stalled => std::future::pending().await,
                LaunchCatalogReply::Unknown => {
                    tokio::time::sleep(PREFLIGHT_DEADLINE).await;
                    Err(PreflightError::Transport {
                        module: "aft".into(),
                        stage: "subc call (send status unknown)",
                        code: "preflight_unavailable".into(),
                        message: "request outcome unknown: request on channel 629 timed out at its deadline".into(),
                    })
                }
                LaunchCatalogReply::Refused => Err(PreflightError::Refused {
                    module: "aft".into(),
                    code: "policy_refused".into(),
                    message: "project policy forbids this catalog".into(),
                    temporary: None,
                }),
                LaunchCatalogReply::Ready | LaunchCatalogReply::ReadyAfter(_) => {
                    if let LaunchCatalogReply::ReadyAfter(delay) = reply {
                        tokio::time::sleep(delay).await;
                    }
                    let mut answer = json!({
                        "tools":[{"name":"read", "capabilities":["code.read/v1"]}]
                    });
                    if request.get("preset").is_none() {
                        answer["presets"] = json!(["head", "worker", "reader"]);
                    }
                    Ok(answer)
                }
            }
        })
    }

    fn describe<'a>(
        &'a self,
        _: &'a str,
        _: &'a Path,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Value, PreflightError>> + Send + 'a>,
    > {
        Box::pin(async {
            Ok(json!({"majors":[{
                "version":"tool-provider/v1", "ops":["role.describe", "tool.catalog"],
                "stability":"alpha"
            }], "implementation_version":"test"}))
        })
    }

    fn scoped_catalog<'a>(
        &'a self,
        module: &'a str,
        cwd: &'a Path,
        request: Value,
        _: &'a crate::flow_relay::HeadScope,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Value, PreflightError>> + Send + 'a>,
    > {
        self.catalog(module, cwd, request)
    }
}

async fn launch_catalog_plan(port: &LaunchCatalogPort) -> Result<PlanSpec, ComposeError> {
    compose_session(
        "broca",
        &Preflighter::new(Arc::new(ManifestCache::new()), port, "machine"),
        &[json!({"module_id":"aft", "capabilities":{"provides":["tool-provider/v1"]}})],
        Path::new("/new-worker-worktree"),
        SessionKind::Worker,
        worker_role_item("mason"),
        RunnerCapabilities::default(),
        false,
    )
    .await
}

#[tokio::test(start_paused = true)]
async fn catalog_reply_after_five_and_a_half_seconds_launches_worker_without_retry() {
    let delay = Duration::from_millis(5_500);
    let port = LaunchCatalogPort::new([LaunchCatalogReply::ReadyAfter(delay)]);
    let started = tokio::time::Instant::now();

    let spec = launch_catalog_plan(&port).await.unwrap();
    let plan = crate::fetch_plan::plan::build_plan(&spec).unwrap();
    assert!(plan.tool_names.contains(&"read".to_owned()));
    assert_eq!(*port.calls.lock().unwrap(), [started, started + delay]);
}

#[tokio::test(start_paused = true)]
async fn timed_out_preflight_then_success_launches_worker() {
    for first in [LaunchCatalogReply::Stalled, LaunchCatalogReply::Unknown] {
        let port = LaunchCatalogPort::new([first]);
        let started = tokio::time::Instant::now();
        let spec = launch_catalog_plan(&port).await.unwrap();
        let plan = crate::fetch_plan::plan::build_plan(&spec).unwrap();
        assert!(plan.tool_names.contains(&"read".to_owned()));
        let calls = port.calls.lock().unwrap();
        assert_eq!(
            calls.len(),
            3,
            "one failed default, then default and worker catalogs"
        );
        assert_eq!(calls[1] - started, Duration::from_secs(7));
    }
}

#[tokio::test(start_paused = true)]
async fn persistent_preflight_timeouts_fail_by_name_after_the_launch_bound() {
    let port = LaunchCatalogPort::new((0..20).map(|_| LaunchCatalogReply::Unknown));
    let started = tokio::time::Instant::now();
    let error = launch_catalog_plan(&port).await.unwrap_err();
    assert_eq!(started.elapsed(), Duration::from_secs(75));
    let ComposeError::Preflight(error) = error else {
        panic!("expected named preflight error")
    };
    assert_eq!(error.code(), "preflight_retry_exhausted");
    assert!(error.to_string().contains("channel 629 timed out"));
    assert!(error
        .to_string()
        .contains("last cause: aft preflight failed"));
    let calls = port.calls.lock().unwrap();
    let offsets: Vec<_> = calls
        .iter()
        .map(|call| (*call - started).as_secs())
        .collect();
    assert_eq!(offsets, [0, 7, 16, 31, 46, 61]);
}

#[tokio::test(start_paused = true)]
async fn definite_preflight_refusal_fails_at_once() {
    let port = LaunchCatalogPort::new([LaunchCatalogReply::Refused]);
    let started = tokio::time::Instant::now();
    let error = launch_catalog_plan(&port).await.unwrap_err();
    assert!(matches!(
        error,
        ComposeError::Preflight(PreflightError::Refused { ref code, .. })
            if code == "policy_refused"
    ));
    assert_eq!(started.elapsed(), Duration::ZERO);
    assert_eq!(port.calls.lock().unwrap().len(), 1);
}

#[tokio::test(start_paused = true)]
async fn launch_preflight_final_attempt_is_limited_to_the_remaining_budget() {
    let port = LaunchCatalogPort::new((0..20).map(|_| LaunchCatalogReply::Stalled));
    let preflighter = Preflighter::new(Arc::new(ManifestCache::new()), &port, "machine")
        .with_deadline(PREFLIGHT_WATCHDOG);
    let started = tokio::time::Instant::now();
    let error = compose_session(
        "broca",
        &preflighter,
        &[json!({"module_id":"aft", "capabilities":{"provides":["tool-provider/v1"]}})],
        Path::new("/new-worker-worktree"),
        SessionKind::Worker,
        worker_role_item("mason"),
        RunnerCapabilities::default(),
        false,
    )
    .await
    .unwrap_err();
    assert_eq!(started.elapsed(), Duration::from_secs(75));
    assert!(matches!(
        error,
        ComposeError::Preflight(PreflightError::RetryExhausted { attempts: 5, .. })
    ));
    let calls = port.calls.lock().unwrap();
    assert_eq!(calls.last().unwrap().duration_since(started).as_secs(), 66);
}

#[tokio::test(start_paused = true)]
async fn new_worktree_timeout_does_not_borrow_parent_policy_manifest() {
    let port = LaunchCatalogPort::new([LaunchCatalogReply::Stalled, LaunchCatalogReply::Stalled]);
    let cache = Arc::new(ManifestCache::new());
    let preflighter = Preflighter::new(Arc::clone(&cache), &port, "machine");
    let parent = Path::new("/parent-project");
    let worker = Path::new("/new-worker-worktree");
    let params = Map::new();
    let parent_manifest = manifest_from_answer(
        "aft",
        &json!({"tools":[{"name":"shell", "capabilities":["shell.exec/v1"]}]}),
    )
    .unwrap();
    cache.store(
        preflighter.key("aft", parent, "worker", &params),
        parent_manifest.clone(),
    );
    cache.invalidate_all();

    // The worker's project-local policy may disable shell even when the parent
    // permits it. A timeout cannot authorize borrowing the parent's manifest.
    let error = preflighter
        .manifest("aft", worker, "worker", &params, false)
        .await
        .unwrap_err();
    assert!(matches!(error, PreflightError::Timeout { .. }));
    assert_eq!(
        preflighter
            .manifest("aft", parent, "worker", &params, false)
            .await
            .unwrap(),
        parent_manifest,
        "same-root timeout fallback remains available"
    );
    assert_eq!(port.calls.lock().unwrap().len(), 2);
}

#[tokio::test(start_paused = true)]
async fn worker_scoped_schema_preflight_retries_with_only_the_remaining_launch_budget() {
    let ready = LaunchCatalogPort::new([]);
    let mut spec = launch_catalog_plan(&ready).await.unwrap();
    spec.tool_items[0].tools = vec![ComposedTool::new("read", &["shell.exec/v1"])];
    let scope = crate::flow_relay::HeadScope {
        agent_id: "worker".into(),
        session_id: "worker-session".into(),
        harness: "broca".into(),
        scope_ref: "0123456789abcdef0123456789abcdef".into(),
        scope_epoch: 1,
        attributes: subc_protocol::scope::ScopeAttributes::default(),
    };
    let port = LaunchCatalogPort::new([LaunchCatalogReply::Unknown]);
    assert!(!worker_shell_takes_runon(
        &&port,
        Path::new(prefrontal_test_support::test_absolute_path!("/worker")),
        &spec,
        &scope
    )
    .await
    .unwrap());
    assert_eq!(port.calls.lock().unwrap().len(), 2);

    let started = tokio::time::Instant::now();
    let deadline = launch_preflight_deadline();
    // Earlier launch preparation has already consumed most of the budget.
    tokio::time::sleep(Duration::from_secs(50)).await;
    let port = LaunchCatalogPort::new((0..20).map(|_| LaunchCatalogReply::Unknown));
    let error = worker_shell_takes_runon_until(
        &&port,
        Path::new(prefrontal_test_support::test_absolute_path!("/worker")),
        &spec,
        &scope,
        deadline,
    )
    .await
    .unwrap_err();
    assert_eq!(error.code(), "preflight_retry_exhausted");
    assert_eq!(started.elapsed(), Duration::from_secs(75));
    assert!(error.to_string().contains("channel 629 timed out"));
}

#[tokio::test]
async fn worker_launch_plan_retries_a_timed_out_route_open_before_sending() {
    for scoped in [false, true] {
        let (_temp, path, listener) = fixture().await;
        let server = tokio::spawn(async move {
            let mut stream = authenticated(&listener).await;
            let mut opens = 0;
            let mut catalogs = 0;
            let mut describes = 0;
            loop {
                let frame = read_frame(&mut stream).await.unwrap().unwrap();
                if frame.header.ty != FrameType::Request {
                    continue;
                }
                let request: Value = serde_json::from_slice(&frame.body).unwrap();
                if frame.header.channel == 0 {
                    match request["op"].as_str().unwrap() {
                        "route.open" => {
                            opens += 1;
                            assert_eq!(request.get("scope").is_some(), scoped);
                            // Do not answer the first open: the client must time out and
                            // retry admission before any provider request can be sent.
                            if opens == 1 {
                                continue;
                            }
                            respond(
                                &mut stream,
                                &frame,
                                json!({"op":"route.open", "route_channel":6, "route_epoch":3}),
                            )
                            .await;
                        }
                        "route.close" => {
                            respond(&mut stream, &frame, json!({"op":"route.close"})).await;
                            if catalogs == 2 {
                                break;
                            }
                        }
                        op => panic!("unexpected op {op}"),
                    }
                } else {
                    match request["name"].as_str().unwrap() {
                        "role.describe" => {
                            describes += 1;
                            respond(&mut stream, &frame, json!({"majors":[{"version":"tool-provider/v1", "ops":["role.describe", "tool.catalog"], "stability":"alpha"}], "implementation_version":"test"})).await;
                        }
                        "tool.catalog" => {
                            catalogs += 1;
                            respond(
                                &mut stream,
                                &frame,
                                super::super::synthetic_role_catalog(json!({"tools":[{"name":"read", "capabilities":["code.read/v1"]}]}), &request["arguments"]),
                            )
                            .await;
                            // Discovery's default-catalog probe, then the
                            // repository provider's plan request.
                            if catalogs == 2 {
                                break;
                            }
                        }
                        name => panic!("unexpected provider request {name}"),
                    }
                }
            }
            assert!((2..=4).contains(&opens), "{opens} route opens");
            assert_eq!(describes, 1);
            assert_eq!(catalogs, 2, "no provider request may be replayed");
        });
        let mut port = SubcPreflightPort::new(path);
        if scoped {
            port = port.with_head_scope(crate::flow_relay::HeadScope {
                agent_id: "head-agent".into(),
                session_id: "head-session".into(),
                harness: "pi".into(),
                scope_ref: "0123456789abcdef0123456789abcdef".into(),
                scope_epoch: 7,
                attributes: subc_protocol::scope::ScopeAttributes::default(),
            });
            port.launch_nonce_override = Some("nonce-core".into());
        }
        let preflighter = Preflighter::new(Arc::new(ManifestCache::new()), port, "machine")
            .with_deadline(PREFLIGHT_WATCHDOG);
        let spec = compose_session(
            "broca",
            &preflighter,
            &[json!({"module_id":"aft", "capabilities":{"provides":["tool-provider/v1"]}})],
            Path::new(prefrontal_test_support::test_absolute_path!("/worker")),
            SessionKind::Worker,
            worker_role_item("mason"),
            RunnerCapabilities::default(),
            false,
        )
        .await
        .unwrap();
        let plan = crate::fetch_plan::plan::build_plan(&spec).unwrap();
        assert!(plan.tool_names.contains(&"read".to_owned()));
        tokio::time::timeout(Duration::from_secs(2), server)
            .await
            .unwrap()
            .unwrap();
    }
}

#[tokio::test]
async fn preflight_route_open_budget_exhaustion_is_named_and_safe_to_retry() {
    let (_temp, path, listener) = fixture().await;
    let (done, mut hold) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        let mut stream = authenticated(&listener).await;
        let mut opens = 0;
        loop {
            tokio::select! {
                _ = &mut hold => break,
                frame = read_frame(&mut stream) => {
                    let frame = frame.unwrap().unwrap();
                    if frame.header.ty != FrameType::Request { continue; }
                    assert_eq!(frame.header.channel, 0, "nothing may reach the provider");
                    let request: Value = serde_json::from_slice(&frame.body).unwrap();
                    assert_eq!(request["op"], "route.open");
                    opens += 1;
                }
            }
        }
        opens
    });
    let port = SubcPreflightPort::new(path);
    let started = tokio::time::Instant::now();
    let error = tokio::time::timeout(
        PREFLIGHT_WATCHDOG,
        port.catalog(
            "aft",
            Path::new(prefrontal_test_support::test_absolute_path!("/worker")),
            json!({"preset":"worker"}),
        ),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert_eq!(error.code(), "preflight_admission_retry_exhausted");
    let message = error.to_string();
    // The full first open leaves less than a wire timeout for the second.
    assert!(message.contains("after 2 attempts"), "{message}");
    assert!(message.contains("request not sent"), "{message}");
    assert!(
        message.contains("retrying the work item is safe"),
        "{message}"
    );
    assert!(started.elapsed() < PREFLIGHT_WATCHDOG);
    done.send(()).unwrap();
    assert_eq!(server.await.unwrap(), 2);
}

#[tokio::test]
async fn catalog_socket_eof_before_proof_retries_then_reads_catalog() {
    let (_temp, path, listener) = fixture().await;
    let server = tokio::spawn(async move {
        close_before_proof(&listener).await;
        let mut stream = authenticated(&listener).await;
        let request = read_frame(&mut stream).await.unwrap().unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&request.body).unwrap()["op"],
            "catalog.list"
        );
        let frame = Frame::build(
            FrameType::Response,
            Flags::new(false, Priority::Passive, false),
            0,
            0,
            request.header.corr,
            serde_json::to_vec(&json!({"modules": [{"module_id": "aft"}]})).unwrap(),
        )
        .unwrap();
        write_frame(&mut stream, &frame).await.unwrap();
    });
    let modules = tokio::time::timeout(
        Duration::from_secs(5),
        crate::catalog_follower::read_daemon_catalog_modules_once(&path),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(modules, vec![json!({"module_id": "aft"})]);
    server.await.unwrap();
}

#[tokio::test]
async fn one_shot_catalog_refuses_missing_or_non_array_modules() {
    for response in [
        json!({}),
        json!({"modules":null}),
        json!({"modules":{}}),
        json!({"modules":"not an array"}),
        json!({"modules":1}),
        json!({"modules":false}),
    ] {
        let (_temp, path, listener) = fixture().await;
        let server = tokio::spawn(async move {
            let mut stream = authenticated(&listener).await;
            let request = read_frame(&mut stream).await.unwrap().unwrap();
            respond(&mut stream, &request, response).await;
        });
        let error = crate::catalog_follower::read_daemon_catalog_modules_once(&path)
            .await
            .unwrap_err();
        assert_eq!(error.code, "executor_error");
        server.await.unwrap();
    }
}

#[tokio::test]
async fn preflight_consumer_eof_before_proof_retries_then_connects() {
    let (_temp, path, listener) = fixture().await;
    let (done, hold) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        close_before_proof(&listener).await;
        let _stream = authenticated(&listener).await;
        hold.await.unwrap();
    });
    let port = SubcPreflightPort::new(path);
    let consumer = tokio::time::timeout(Duration::from_secs(5), port.consumer())
        .await
        .unwrap()
        .unwrap();
    assert!(Arc::ptr_eq(&consumer, &port.consumer().await.unwrap()));
    done.send(()).unwrap();
    server.await.unwrap();
}

#[tokio::test]
async fn sent_catalog_request_eof_is_not_retried() {
    let (_temp, path, listener) = fixture().await;
    let server = tokio::spawn(async move {
        let mut stream = authenticated(&listener).await;
        let request = read_frame(&mut stream).await.unwrap().unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&request.body).unwrap()["op"],
            "catalog.list"
        );
        listener
    });
    let error = tokio::time::timeout(
        Duration::from_secs(5),
        crate::catalog_follower::read_daemon_catalog_modules_once(&path),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert!(
        error.message.contains("catalog socket closed"),
        "{}",
        error.message
    );
    let listener = server.await.unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(20), listener.accept())
            .await
            .is_err(),
        "sent catalog was retried"
    );
}

#[tokio::test]
async fn sent_catalog_read_deadline_names_the_stage_and_elapsed_time() {
    let (_temp, path, listener) = fixture().await;
    let (done, hold) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        let mut stream = authenticated(&listener).await;
        let request = read_frame(&mut stream).await.unwrap().unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&request.body).unwrap()["op"],
            "catalog.list"
        );
        hold.await.unwrap();
        listener
    });
    let error = crate::catalog_follower::read_daemon_catalog_modules_once(&path)
        .await
        .unwrap_err();
    assert!(
        error
            .message
            .contains("catalog.list read response (request sent): core's deadline elapsed after"),
        "{}",
        error.message
    );
    assert!(error.message.ends_with(" ms"), "{}", error.message);
    done.send(()).unwrap();
    let listener = server.await.unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(20), listener.accept())
            .await
            .is_err(),
        "sent catalog was retried"
    );
}

#[tokio::test(start_paused = true)]
async fn unsent_call_deadline_names_core_and_queue_time_not_aft_refusal() {
    let error = call_once("aft", async {
        tokio::time::sleep(PREFLIGHT_DEADLINE).await;
        Err(CallError::NotSent(Box::new(std::io::Error::other(
            "call deadline elapsed before request was sent",
        ))))
    })
    .await
    .unwrap_err();
    assert_eq!(error.code(), "preflight_not_sent");
    let message = error.to_string();
    assert!(message.contains("core call admission"), "{message}");
    assert!(
        message.contains(
            "request not sent: core's call deadline elapsed before sending (queued 6000 ms)"
        ),
        "{message}"
    );
    assert!(!message.contains("aft refused"), "{message}");
}

#[tokio::test]
async fn sent_preflight_request_is_not_retried_or_called_a_refusal() {
    let mut calls = 0;
    let error = call_once("aft", async {
        calls += 1;
        Err(CallError::OutcomeUnknown(Box::new(std::io::Error::other(
            "socket EOF after request sent",
        ))))
    })
    .await
    .unwrap_err();
    assert_eq!(calls, 1);
    assert_eq!(error.code(), "preflight_unavailable");
    assert!(error.to_string().contains("send status unknown"));
    assert!(!error.to_string().contains("aft refused"));
}

#[tokio::test]
async fn worker_shell_preflight_uses_frozen_remote_exec_params_and_worker_scope() {
    let scope = crate::flow_relay::HeadScope {
        agent_id: "worker-agent".into(),
        session_id: "alfonso:worker-session".into(),
        harness: crate::llm_runner_consumer::BROCA_TOOL_ROUTE_HARNESS.into(),
        scope_ref: "0123456789abcdef0123456789abcdef".into(),
        scope_epoch: 7,
        attributes: subc_protocol::scope::ScopeAttributes::default(),
    };
    for enabled in [Some(true), Some(false), None] {
        let mut params = SessionKind::Worker.aft_params();
        if let Some(enabled) = enabled {
            params["remote_exec"] = json!({"enabled": enabled, "default_demand": "linux"});
        }
        let calls = Arc::new(std::sync::Mutex::new(Vec::new()));
        let held = Arc::clone(&calls);
        let mut port = SubcPreflightPort::new("unused");
        port.test_scoped_call = Some(Box::new(move |identity, selector, name, arguments| {
            if name == "role.describe" {
                return json!({"majors":[{"version":"tool-provider/v1", "ops":["role.describe", "tool.catalog"], "stability":"alpha"}], "implementation_version":"test"});
            }
            let mut properties = json!({"command": {"type": "string"}});
            // The provider exposes worker runon only after saving enabled params under
            // a first-party, scoped route; an anonymous probe cannot save them.
            if let Some(selector) = selector {
                let identity = serde_json::to_value(identity).unwrap();
                assert_eq!(identity["harness"], "runner");
                assert_eq!(identity["session"], "alfonso:worker-session");
                assert_eq!(selector.scope_ref, "0123456789abcdef0123456789abcdef");
                assert_eq!(selector.scope_epoch, Some(7));
                assert_eq!(
                    selector.owner,
                    subc_protocol::Principal::Reserved {
                        module_id: prefrontal_core::MODULE_ID.into()
                    }
                );
                held.lock().unwrap().push(arguments.clone());
                if arguments["preset"] == "worker"
                    && arguments["params"]["remote_exec"]["enabled"] == true
                {
                    properties["runon"] = json!({"type": "string"});
                }
            }
            super::super::synthetic_role_catalog(
                json!({"tools": [
                    {"name":"read", "capabilities":["code.read/v1"]},
                    {"name":"bash", "capabilities":["shell.exec/v1"],
                     "input_schema":{"type":"object", "properties":properties}}
                ]}),
                arguments,
            )
        }));
        let port = Arc::new(port);
        let preflighter =
            Preflighter::new(Arc::new(ManifestCache::new()), Arc::clone(&port), "machine");
        let mut spec = compose_session_with_worker_params(
            "broca",
            &preflighter,
            &[json!({"module_id":"aft", "capabilities":{"provides":["tool-provider/v1"]}})],
            Path::new(prefrontal_test_support::test_absolute_path!("/worker")),
            SessionKind::Worker,
            worker_role_item("mason"),
            RunnerCapabilities::default(),
            false,
            Some(params.clone()),
            false,
            None,
        )
        .await
        .unwrap();
        assert!(
            !spec.shell_takes_runon,
            "anonymous preflight cannot save worker policy"
        );
        let frozen = crate::fetch_plan::plan::build_plan(&spec).unwrap();
        spec.shell_takes_runon = worker_shell_takes_runon(
            &port,
            Path::new(prefrontal_test_support::test_absolute_path!("/worker")),
            &spec,
            &scope,
        )
        .await
        .unwrap();
        assert_eq!(
            spec.shell_takes_runon,
            enabled == Some(true),
            "remote_exec enabled: {enabled:?}"
        );
        let aft = frozen.value["tool_items"]
            .as_array()
            .unwrap()
            .iter()
            .find(|item| item["provider"] == "aft")
            .unwrap();
        assert_eq!(
            *calls.lock().unwrap(),
            vec![json!({"preset":aft["preset"], "params":aft["params"]})]
        );
        assert_eq!(aft["params"], params);
        assert_eq!(
            crate::fetch_plan::plan::build_plan(&spec).unwrap().value,
            frozen.value
        );
    }
}

#[tokio::test]
async fn allow_paths_preflight_uses_launching_head_scope_and_plan_identity() {
    let scope = crate::flow_relay::HeadScope {
        agent_id: "head-agent".into(),
        session_id: "head-session".into(),
        harness: "pi".into(),
        scope_ref: "0123456789abcdef0123456789abcdef".into(),
        scope_epoch: 7,
        attributes: subc_protocol::scope::ScopeAttributes::default(),
    };
    let expected = json!([{"path":prefrontal_test_support::test_absolute_path!("/outside/z"), "mode":"read"}, {"path":prefrontal_test_support::test_absolute_path!("/outside/a"), "mode":"write"}]);
    let (scope, params) = worker_preflight_context(
        &crate::work_allow_paths::normalize(Some(&json!([
            {"path":prefrontal_test_support::test_absolute_path!("/outside/z"), "sibling":true}, {"path":prefrontal_test_support::test_absolute_path!("/outside/a")}, {"path":prefrontal_test_support::test_absolute_path!("/outside/a"), "mode":"write"}
        ])))
        .unwrap(),
        crate::remote_workspaces::worker_params(
            SessionKind::Worker.aft_params(),
            &crate::remote_exec_policy::RemoteExecPolicy {
                enabled: Some(true),
                default_demand: None,
            },
            &[prefrontal_test_support::test_absolute_path!("/outside/z").into()],
        ),
        || Ok(scope),
    )
    .unwrap();
    let mut port = SubcPreflightPort::new("unused").with_head_scope(scope.unwrap());
    let held = expected.clone();
    port.test_scoped_call = Some(Box::new(move |identity, selector, name, arguments| {
        let identity = serde_json::to_value(identity).unwrap();
        assert_eq!(identity["harness"], "pi");
        assert_eq!(identity["session"], "head-session");
        let selector = selector.expect("AFT must receive the launching head's scope");
        assert_eq!(selector.scope_ref, "0123456789abcdef0123456789abcdef");
        assert_eq!(selector.scope_epoch, Some(7));
        assert_eq!(
            selector.owner,
            subc_protocol::Principal::Reserved {
                module_id: prefrontal_core::MODULE_ID.into()
            }
        );
        if name == "role.describe" {
            return json!({"majors":[{"version":"tool-provider/v1", "ops":["role.describe", "tool.catalog"], "stability":"alpha"}], "implementation_version":"test"});
        }
        let read = json!({"tools":[{"name":"read","capabilities":["code.read/v1"]}]});
        // Discovery's default-catalog probe carries no preset and no paths;
        // only the plan request names the approved paths.
        if arguments.get("preset").is_none() {
            assert_eq!(arguments, &json!({"params":{}}));
            return super::super::synthetic_role_catalog(read, arguments);
        }
        assert_eq!(arguments["preset"], "worker");
        assert_eq!(arguments["params"]["allow_paths"], held);
        assert_eq!(
            arguments["params"]["siblings"],
            json!([prefrontal_test_support::test_absolute_path!("/outside/z")])
        );
        read
    }));
    let preflighter = Preflighter::new(Arc::new(ManifestCache::new()), port, "machine");
    let spec = compose_session_with_worker_params(
        "broca",
        &preflighter,
        &[json!({"module_id":"aft", "capabilities":{"provides":["tool-provider/v1"]}})],
        Path::new(prefrontal_test_support::test_absolute_path!("/worker")),
        SessionKind::Worker,
        worker_role_item("mason"),
        RunnerCapabilities::default(),
        false,
        Some(params),
        false,
        None,
    )
    .await
    .unwrap();
    let built = crate::fetch_plan::plan::build_plan(&spec).unwrap();
    let aft = built.value["tool_items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["provider"] == "aft")
        .unwrap();
    assert_eq!(aft["params"]["allow_paths"], expected);
    assert_eq!(
        aft["params"]["siblings"],
        json!([prefrontal_test_support::test_absolute_path!("/outside/z")])
    );
    assert_eq!(aft["params"]["remote_exec"]["enabled"], true);
    let mut without = spec.clone();
    without
        .tool_items
        .iter_mut()
        .find(|item| item.item.provider == "aft")
        .unwrap()
        .item
        .params
        .remove("allow_paths");
    let without = crate::fetch_plan::plan::build_plan(&without).unwrap();
    assert_ne!(built.identity, without.identity);
    assert_eq!(built.composition_digest, without.composition_digest);
    let mut changed = spec.clone();
    changed
        .tool_items
        .iter_mut()
        .find(|item| item.item.provider == "aft")
        .unwrap()
        .item
        .params["allow_paths"] = json!([{"path":"/different", "mode":"read"}]);
    assert_ne!(
        built.identity,
        crate::fetch_plan::plan::build_plan(&changed)
            .unwrap()
            .identity
    );
}

#[tokio::test]
async fn allow_paths_preflight_refusal_index_matches_caller_order() {
    let caller_paths = json!([
        {"path":prefrontal_test_support::test_absolute_path!("/broca/README.md")},
        {"path":prefrontal_test_support::test_absolute_path!("/broca/CONTRIBUTING.md")},
        {"path":prefrontal_test_support::test_absolute_path!("/broca/SECURITY.md")},
        {"path":prefrontal_test_support::test_absolute_path!("/broca/docs/architecture.md")}
    ]);
    let allow_paths = crate::work_allow_paths::normalize(Some(&caller_paths)).unwrap();
    let expected = json!([
        {"path":prefrontal_test_support::test_absolute_path!("/broca/README.md"), "mode":"read"},
        {"path":prefrontal_test_support::test_absolute_path!("/broca/CONTRIBUTING.md"), "mode":"read"},
        {"path":prefrontal_test_support::test_absolute_path!("/broca/SECURITY.md"), "mode":"read"},
        {"path":prefrontal_test_support::test_absolute_path!("/broca/docs/architecture.md"), "mode":"read"}
    ]);
    assert_eq!(allow_paths, expected);

    let (_, worker_params) = worker_preflight_context(&allow_paths, json!({}), || {
        Ok(crate::flow_relay::HeadScope {
            agent_id: "head-agent".into(),
            session_id: "head-session".into(),
            harness: "pi".into(),
            scope_ref: "0123456789abcdef0123456789abcdef".into(),
            scope_epoch: 7,
            attributes: subc_protocol::scope::ScopeAttributes::default(),
        })
    })
    .unwrap();
    assert_eq!(worker_params["allow_paths"], expected);

    let refusal_index = 0;
    let caller_path = caller_paths[refusal_index]["path"].as_str().unwrap();
    let detail = json!({
        "param":"allow_paths",
        "index":refusal_index,
        "path":worker_params["allow_paths"][refusal_index]["path"],
        "reason":"head_not_held"
    });
    assert_eq!(detail["path"], caller_path);
    let error = call_once("aft", async {
        Err(CallError::Module(
            subc_protocol::ErrorBody::new("plan_param_refused", "approval refused")
                .with_detail(detail),
        ))
    })
    .await
    .unwrap_err();
    let rendered = error.to_string();
    assert!(rendered.contains("\"index\":0"), "{rendered}");
    assert!(
        rendered.contains(&format!("\"path\":{caller_path:?}")),
        "{rendered}"
    );
    assert!(
        rendered.contains(&format!("Refused path: {caller_path}.")),
        "{rendered}"
    );
}

#[tokio::test]
async fn allow_paths_preflight_refusal_keeps_aft_detail() {
    let detail = json!({"param":"allow_paths", "index":0, "path":"/outside/secret", "reason":"head_not_held"});
    let error = call_once("aft", async {
        Err(CallError::Module(
            subc_protocol::ErrorBody::new("plan_param_refused", "approval refused")
                .with_detail(detail.clone()),
        ))
    })
    .await
    .unwrap_err();
    assert_eq!(error.code(), "plan_param_refused");
    assert!(
        matches!(&error, PreflightError::PlanParamRefused { detail: actual, .. } if actual == &detail)
    );
    let rendered = error.to_string();
    assert!(rendered.contains("/outside/secret"));
    assert!(rendered.contains("head_not_held"));
    assert!(rendered.contains("Refused path: /outside/secret."));
    let remedy = "A head can pre-approve only paths it holds standing access to: its project roots or stored grants. Reading a file in this session does not grant it. For files from another repository, copy them into this repository's ignored .cortexkit/ folder and pass them with attach.";
    assert!(rendered.contains(remedy), "{rendered}");

    let other_reason = PreflightError::PlanParamRefused {
        module: "aft".into(),
        message: "approval refused".into(),
        detail: json!({"param":"allow_paths", "index":0, "path":"/outside/secret", "reason":"path_denied"}),
    };
    assert!(!other_reason.to_string().contains(remedy));
    let answer =
        json!({"code":"plan_param_refused", "message":"approval refused", "detail":detail});
    assert_eq!(
        manifest_from_answer("aft", &answer).unwrap_err().code(),
        "plan_param_refused"
    );
}

#[tokio::test]
async fn empty_allow_paths_preflight_is_byte_identical_and_needs_no_head_scope() {
    let (scope, params) =
        worker_preflight_context(&json!([]), SessionKind::Worker.aft_params(), || {
            panic!("empty approvals must not look up a head scope")
        })
        .unwrap();
    assert!(scope.is_none());
    let (_temp, path, listener) = fixture().await;
    let server = tokio::spawn(async move {
        let mut stream = authenticated(&listener).await;
        loop {
            let frame = read_frame(&mut stream).await.unwrap().unwrap();
            if frame.header.ty != FrameType::Request {
                continue;
            }
            let request: Value = serde_json::from_slice(&frame.body).unwrap();
            let result = if frame.header.channel == 0 {
                assert_eq!(request["op"], "route.open");
                assert_eq!(
                    request["target"],
                    json!({"kind":"tool_provider", "module_id":"aft"})
                );
                assert_eq!(request["identity"]["harness"], "runner");
                assert_eq!(request["identity"]["session"], "preflight");
                assert!(request.get("scope").is_none(), "{request}");
                json!({"op":"route.open", "route_channel":6, "route_epoch":3})
            } else {
                assert_eq!(frame.header.channel, 6);
                assert_eq!(frame.header.epoch, 3);
                // Pin the pre-approval catalog bytes, not a second encoding of the new params.
                assert_eq!(frame.body.as_slice(), br#"{"arguments":{"params":{"behavior":"autonomous","scope":"all","tool_descs":"full"},"preset":"worker"},"name":"tool.catalog"}"#);
                json!({"tools":[{"name":"read"}]})
            };
            let reply = Frame::build(
                FrameType::Response,
                Flags::new(false, Priority::Passive, false),
                frame.header.channel,
                frame.header.epoch,
                frame.header.corr,
                serde_json::to_vec(&result).unwrap(),
            )
            .unwrap();
            write_frame(&mut stream, &reply).await.unwrap();
            if frame.header.channel != 0 {
                break;
            }
        }
    });
    let port = match scope {
        Some(scope) => SubcPreflightPort::new(path).with_head_scope(scope),
        None => SubcPreflightPort::new(path),
    };
    let answer = tokio::time::timeout(
        Duration::from_secs(5),
        port.catalog(
            "aft",
            Path::new(prefrontal_test_support::test_absolute_path!("/worker")),
            json!({"preset":"worker", "params":params}),
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(answer["tools"][0]["name"], "read");
    tokio::time::timeout(Duration::from_secs(5), server)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn allow_paths_preflight_is_scoped_on_the_wire() {
    let (_temp, path, listener) = fixture().await;
    let paths = json!([{"path":prefrontal_test_support::test_absolute_path!("/outside/spec"), "mode":"read"}]);
    let expected = paths.clone();
    let server = tokio::spawn(async move {
        let mut stream = authenticated(&listener).await;
        let mut saw_catalog = false;
        loop {
            let frame = read_frame(&mut stream).await.unwrap().unwrap();
            if frame.header.ty != FrameType::Request {
                continue;
            }
            let request: Value = serde_json::from_slice(&frame.body).unwrap();
            let closed = request["op"] == "route.close";
            let result = if frame.header.channel == 0 {
                match request["op"].as_str().unwrap() {
                    "route.open" => {
                        assert_eq!(
                            request["target"],
                            json!({"kind":"tool_provider", "module_id":"aft"})
                        );
                        assert!(request.get("consumer_identity").is_none());
                        assert_eq!(request["identity"]["session"], "head-session");
                        assert_eq!(
                            request["scope"],
                            json!({"owner":{"kind":"reserved", "module_id":prefrontal_core::MODULE_ID}, "ref":"0123456789abcdef0123456789abcdef", "scope_epoch":7})
                        );
                        json!({"op":"route.open", "route_channel":6, "route_epoch":3})
                    }
                    "route.close" => json!({"op":"route.close"}),
                    op => panic!("unexpected daemon op {op}"),
                }
            } else {
                assert_eq!(frame.header.channel, 6);
                assert_eq!(frame.header.epoch, 3);
                assert_eq!(request["name"], "tool.catalog");
                assert_eq!(request["arguments"]["params"]["allow_paths"], expected);
                saw_catalog = true;
                json!({"tools":[{"name":"read"}]})
            };
            let reply = Frame::build(
                FrameType::Response,
                Flags::new(false, Priority::Passive, false),
                frame.header.channel,
                frame.header.epoch,
                frame.header.corr,
                serde_json::to_vec(&result).unwrap(),
            )
            .unwrap();
            write_frame(&mut stream, &reply).await.unwrap();
            if closed || saw_catalog {
                assert!(saw_catalog);
                break;
            }
        }
    });
    let scope = crate::flow_relay::HeadScope {
        agent_id: "head-agent".into(),
        session_id: "head-session".into(),
        harness: "pi".into(),
        scope_ref: "0123456789abcdef0123456789abcdef".into(),
        scope_epoch: 7,
        attributes: subc_protocol::scope::ScopeAttributes::default(),
    };
    let mut port = SubcPreflightPort::new(path).with_head_scope(scope);
    port.launch_nonce_override = Some("nonce-core".into());
    let answer = tokio::time::timeout(
        Duration::from_secs(5),
        port.catalog(
            "aft",
            Path::new(prefrontal_test_support::test_absolute_path!("/worker")),
            json!({"preset":"worker", "params":{"allow_paths":paths}}),
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(answer["tools"][0]["name"], "read");
    tokio::time::timeout(Duration::from_secs(5), server)
        .await
        .unwrap()
        .unwrap();
}

/// A route.open failure for [`retry_preflight_admission`]: the daemon's
/// refusal body when it refused the open, else a lost control reply.
struct TestOpenFailure(Option<subc_protocol::ErrorBody>);

impl std::fmt::Display for TestOpenFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.0 {
            Some(body) => write!(f, "route.open refused: {}: {}", body.code, body.message),
            None => write!(f, "route.open reply lost"),
        }
    }
}

impl AdmissionFailure for TestOpenFailure {
    fn final_error(&self, module: &str, keep_refusal: bool) -> Option<PreflightError> {
        self.0
            .as_ref()
            .and_then(|refusal| final_route_open_refusal(module, refusal, keep_refusal))
    }
}

async fn admission_attempts(
    keep_refusal: bool,
    failure: impl Fn() -> TestOpenFailure,
) -> (usize, PreflightError) {
    let attempts = std::sync::atomic::AtomicUsize::new(0);
    let error = retry_preflight_admission::<(), _, _, _>(
        "aft",
        tokio::time::Instant::now() + PREFLIGHT_CALL_BUDGET,
        keep_refusal,
        |_| {
            attempts.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let failure = failure();
            async move { Err(failure) }
        },
    )
    .await
    .unwrap_err();
    (attempts.load(std::sync::atomic::Ordering::SeqCst), error)
}

/// AFT answers a route bind whose configure payload it rejects (a V2
/// session's scoped preflight bound as harness `broca`) with
/// `config_divergence`. The same payload always gets the same answer, so core
/// opens the route once and returns AFT's refusal by name; a lost control
/// reply is still retried.
#[tokio::test]
async fn scoped_config_divergence_bind_refusal_is_returned_after_one_open() {
    let message = "configure payload invalid field 'harness'; expected 'opencode', 'pi', 'runner', 'mcp:<client>', or 'fed:<fingerprint>'";
    let (attempts, error) = admission_attempts(false, || {
        TestOpenFailure(Some(subc_protocol::ErrorBody {
            code: CONFIG_DIVERGENCE.into(),
            message: message.into(),
            detail: None,
        }))
    })
    .await;
    assert_eq!(attempts, 1, "a rejected bind payload is not opened again");
    assert_eq!(error.code(), CONFIG_DIVERGENCE);
    assert!(error.to_string().contains(message), "{error}");

    let (attempts, error) = admission_attempts(false, || TestOpenFailure(None)).await;
    assert_eq!(attempts, PREFLIGHT_ADMISSION_MAX_ATTEMPTS);
    assert_eq!(error.code(), "preflight_admission_retry_exhausted");
}

#[tokio::test]
async fn run_catalog_admission_preserves_typed_route_open_refusals() {
    let refusal = || {
        TestOpenFailure(Some(subc_protocol::ErrorBody::new(
            "principal_denied",
            "principal is not allowed on the selected scope",
        )))
    };
    let (attempts, error) = admission_attempts(true, refusal).await;
    assert_eq!(attempts, 1);
    assert_eq!(error.code(), "principal_denied");
    let (attempts, error) = admission_attempts(false, refusal).await;
    assert_eq!(attempts, PREFLIGHT_ADMISSION_MAX_ATTEMPTS);
    assert_eq!(error.code(), "preflight_admission_retry_exhausted");
}

#[test]
fn search_items_preserve_a_presetless_catalog_request() {
    let mut provider = super::super::capability::search_fixture();
    provider.preset = None;
    let items = direct_search_items(SessionKind::Worker, &[provider]);
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].item.preset, None);
    assert!(items[0].item.params.is_empty());
}

/// Two preflights to one provider for the same project folder and scope share
/// the subc client's cached route. Only the last of them may close it: closing
/// it after the first request ended the other's request with "route closed by
/// close_handle", and the plan that needed it failed to compose.
#[test]
fn a_shared_preflight_route_is_closed_only_by_its_last_user() {
    let users = super::RouteUsers::default();
    let route = (7, 1);
    users.acquire(route);
    users.acquire(route);
    assert!(
        !users.release(route),
        "the first user must leave the route open"
    );
    assert!(users.release(route), "the last user closes it");
    users.acquire(route);
    assert!(
        users.release(route),
        "a route reopened on the same channel starts counting afresh"
    );
    users.acquire((8, 1));
    users.acquire((7, 2));
    assert!(
        users.release((8, 1)) && users.release((7, 2)),
        "routes count separately"
    );
}

#[tokio::test]
async fn scenario_probe_head_reader_plan_keeps_core_tools_and_compaction() {
    let modules = vec![super::super::capability::module_fixture(
        "repository",
        &json!({"tools":[
            {"name":"read","capabilities":["code.read/v1"]},{"name":"edit","capabilities":["code.edit/v1"]}
        ]}),
    )];
    let preflighter = Preflighter::new(
        Arc::new(ManifestCache::new()),
        ManagedReadOnlyPort,
        "machine",
    )
    .with_read_only_repository(true);
    let mut spec = compose_session(
        "thalamus-harness",
        &preflighter,
        &modules,
        Path::new("/project"),
        SessionKind::Head,
        super::super::plan::PlanItem::new(CORE_PROVIDER, "head", json!({})),
        RunnerCapabilities::default(),
        false,
    )
    .await
    .unwrap();
    let repository = spec
        .tool_items
        .iter()
        .find(|item| item.item.provider == "repository")
        .unwrap();
    assert_eq!(repository.item.preset.as_deref(), Some("reader"));
    assert_eq!(
        repository
            .tools
            .iter()
            .map(|tool| tool.name.as_str())
            .collect::<Vec<_>>(),
        ["read"]
    );
    assert_eq!(spec.system_text_items[0].preset.as_deref(), Some("head"));
    let served = crate::forwarding_provider::ServedTools::from_catalog_modules(&[]);
    crate::runner_head_tools::use_runner_head_tools(&mut spec, &[], &served, true).unwrap();
    spec.runner_capabilities.declares_compaction = true;
    spec.compaction_item = Some(super::super::plan::PlanItem::new(
        "magic-context",
        "head",
        json!({}),
    ));
    let compaction = spec.compaction_item.clone();
    crate::scenario::confine_plan(&mut spec);
    assert_eq!(spec.compaction_item, compaction);
    let core = spec
        .tool_items
        .iter()
        .find(|item| item.item.provider == CORE_PROVIDER)
        .unwrap();
    for name in ["work", "ask", "notify", "peer_send", "room", "review"] {
        assert!(core.tools.iter().any(|tool| tool.name == name), "{name}");
    }
    assert!(core
        .tools
        .iter()
        .all(|tool| !matches!(tool.name.as_str(), "browser_use" | "computer_use")));
    assert_eq!(
        core.item.params["exclude"],
        json!(["browser_use", "computer_use"])
    );
    assert_eq!(core.item.preset.as_deref(), Some("runner_head"));
    super::super::plan::build_plan(&spec).unwrap();
}

/// A catalog restart event precedes the refusal window. Distinct consumers model
/// callers on separate daemon connections, so the SDK cannot deduplicate their
/// route.open calls through one in-memory route cache.
#[tokio::test]
async fn concurrent_callers_share_route_open_probes_during_a_module_restart() {
    const CALLERS: usize = 12;
    const RESTART: Duration = Duration::from_secs(3);

    let (_temp, path, listener) = fixture().await;
    let opens = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let refusals = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let restart_ends = Arc::new(OnceLock::new());
    let server = {
        let opens = Arc::clone(&opens);
        let refusals = Arc::clone(&refusals);
        let restart_ends = Arc::clone(&restart_ends);
        tokio::spawn(async move {
            let mut connections = tokio::task::JoinSet::new();
            for _ in 0..CALLERS {
                let mut stream = authenticated(&listener).await;
                let opens = Arc::clone(&opens);
                let refusals = Arc::clone(&refusals);
                let restart_ends = Arc::clone(&restart_ends);
                connections.spawn(async move {
                    while let Ok(Some(frame)) = read_frame(&mut stream).await {
                        if frame.header.ty != FrameType::Request {
                            continue;
                        }
                        let request: Value = serde_json::from_slice(&frame.body).unwrap();
                        if frame.header.channel != 0 || request["op"] != "route.open" {
                            respond(&mut stream, &frame, json!({"capabilities": []})).await;
                            continue;
                        }
                        opens.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        let restarting = tokio::time::Instant::now()
                            < *restart_ends.get().expect("restart starts before callers");
                        if restarting {
                            refusals.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                            let refusal = subc_protocol::ErrorBody::new(
                                "target_unavailable",
                                "supervised_not_registered",
                            );
                            let frame = Frame::build(
                                FrameType::Error,
                                Flags::new(false, Priority::Passive, false),
                                frame.header.channel,
                                frame.header.epoch,
                                frame.header.corr,
                                serde_json::to_vec(&refusal).unwrap(),
                            )
                            .unwrap();
                            write_frame(&mut stream, &frame).await.unwrap();
                        } else {
                            respond(
                                &mut stream,
                                &frame,
                                json!({"op":"route.open", "route_channel":6, "route_epoch":3}),
                            )
                            .await;
                        }
                    }
                });
            }
            while connections.join_next().await.is_some() {}
        })
    };

    let mut consumers = Vec::new();
    for _ in 0..CALLERS {
        consumers.push(Arc::new(
            SubcConsumer::connect(&path, ConsumerOptions::default())
                .await
                .unwrap(),
        ));
    }
    crate::route_open::observe_module_state(
        "restart-measurement",
        Some(subc_control::CatalogState::Restarting),
    );
    assert!(crate::route_open::recovery_active_for_test(
        "restart-measurement"
    ));
    restart_ends
        .set(tokio::time::Instant::now() + RESTART)
        .unwrap();
    let barrier = Arc::new(tokio::sync::Barrier::new(CALLERS));
    let mut callers = tokio::task::JoinSet::new();
    for (index, consumer) in consumers.into_iter().enumerate() {
        let barrier = Arc::clone(&barrier);
        callers.spawn(async move {
            barrier.wait().await;
            let identity = BindIdentity::new("runner", format!("restart-caller-{index}"));
            retry_preflight_admission(
                "restart-measurement",
                tokio::time::Instant::now() + Duration::from_secs(10),
                false,
                |timeout| {
                    let consumer = Arc::clone(&consumer);
                    let identity = identity.clone();
                    async move {
                        crate::route_open::open_route(
                            &consumer,
                            RouteTarget::ManagementSurface {
                                module_id: "restart-measurement".into(),
                            },
                            identity,
                            CallOptions {
                                timeout,
                                ..CallOptions::default()
                            },
                        )
                        .await
                    }
                },
            )
            .await
        });
    }
    while let Some(result) = callers.join_next().await {
        result.unwrap().unwrap();
    }
    drop(callers);
    server.await.unwrap();

    assert!(crate::route_open::recovery_active_for_test(
        "restart-measurement"
    ));
    crate::route_open::observe_module_state(
        "restart-measurement",
        Some(subc_control::CatalogState::Running),
    );
    assert!(!crate::route_open::recovery_active_for_test(
        "restart-measurement"
    ));
    let refused = refusals.load(std::sync::atomic::Ordering::SeqCst);
    let opens = opens.load(std::sync::atomic::Ordering::SeqCst);
    println!(
        "module-restart route.open measurement: callers={CALLERS} refused={refused} total={opens}"
    );
    assert!(
        refused <= 8,
        "one shared prober should make only a handful of refused opens, not {refused}"
    );
    assert!(
        opens <= CALLERS + 8,
        "besides one successful route per caller, only shared probes are needed: {opens} opens"
    );
}

#[test]
fn a_refusals_own_retry_class_decides_before_the_code_list() {
    use super::super::provider::ProviderObservation;
    let temporary = |code: &str, detail: Value| {
        let body = subc_protocol::ErrorBody {
            code: code.into(),
            message: "refused".into(),
            detail: (!detail.is_null()).then_some(detail),
        };
        let error = preflight_call_error("aft", CallError::Module(body));
        matches!(
            ProviderObservation::failed("tool.catalog", &error),
            ProviderObservation::Unavailable { .. }
        )
    };
    for (code, detail, expected) in [
        ("index_rebuilding", json!({"class":"transient"}), true),
        ("index_rebuilding", json!({"retryable":true}), true),
        ("index_rebuilding", json!({"class":"permanent"}), false),
        ("index_rebuilding", json!({"retryable":false}), false),
        // The refusal's own word also overrides a code from the list.
        ("module_warming", json!({"class":"permanent"}), false),
        ("module_warming", json!({"retryable":false}), false),
        // Without a usable word of its own, the code list decides.
        ("module_warming", Value::Null, true),
        ("module_warming", json!({"class":"sideways"}), true),
        ("index_rebuilding", Value::Null, false),
        ("index_rebuilding", json!({"retry_after_ms":5}), false),
        (
            "index_rebuilding",
            json!({"class":"permanent","retryable":true}),
            false,
        ),
        ("plan_param_refused", json!({"field":"preset"}), false),
        ("plan_param_refused", json!({"retryable":true}), true),
    ] {
        assert_eq!(temporary(code, detail.clone()), expected, "{code} {detail}");
    }
}
