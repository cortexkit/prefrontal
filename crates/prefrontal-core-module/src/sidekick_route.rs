use super::*;

pub(super) fn foreign_worker_owner(route: &RouteContext) -> Option<&str> {
    let stamp = route.scope.as_ref()?;
    let subc_protocol::Principal::Reserved { module_id } = &stamp.owner else {
        return None;
    };
    (stamp.kind == subc_protocol::scope::ScopeKind::Worker
        && !prefrontal_core::identity::same_module(module_id, PREFRONTAL_MODULE_ID))
    .then_some(module_id.as_str())
}

#[derive(Eq, Hash, PartialEq)]
pub(super) struct ModuleScopeKey {
    owner: String,
    scope_ref: String,
    scope_epoch: u64,
}

impl ModuleScopeKey {
    fn new(owner: &str, stamp: &subc_protocol::scope::ScopeStamp) -> Self {
        Self {
            owner: owner.to_owned(),
            scope_ref: stamp.scope_ref.clone(),
            scope_epoch: stamp.scope_epoch,
        }
    }
}

pub(super) async fn module_sidekick_catalog(
    state: &CoreState,
    route: &RouteContext,
    arguments: &Value,
) -> Result<Value, subc_protocol::ErrorBody> {
    use prefrontal_core_module::forwarding_provider::{
        self, PRESET_SIDEKICK, SIDEKICK_DEFAULT_ROOT_FIELD,
    };
    let (answer, default_root) = forwarding_provider::module_sidekick_catalog(arguments)?;
    if arguments["preset"] == PRESET_SIDEKICK {
        let owner = foreign_worker_owner(route).expect("module worker route");
        let stamp = route.scope.as_ref().expect("module worker stamp");
        if let Some(root) = &default_root {
            let project_id = stamp
                .project_id
                .as_deref()
                .filter(|id| !id.trim().is_empty())
                .ok_or_else(|| {
                    prefrontal_core_module::tool_provider_errors::invalid_request(
                        SIDEKICK_DEFAULT_ROOT_FIELD,
                        "params.default_root needs the session's scope to name a project, so the checkout can be checked against it.",
                    )
                })?;
            state
                .manager
                .validate_module_sidekick_default_root(project_id, root)
                .await?;
        }

        // The owner can fetch the catalog on a different route from the runner's
        // tool calls. Only the daemon's session scope is shared by both routes.
        let key = ModuleScopeKey::new(owner, stamp);
        let mut routes = state
            .route_contexts
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(root) = default_root {
            routes.module_sidekick_roots.insert(key, root);
        } else {
            routes.module_sidekick_roots.remove(&key);
        }
    }
    Ok(answer)
}

/// A foreign owner on an attested worker route can run research for its own
/// session, but must never reclassify a session already managed by core.
pub(super) fn module_sidekick_caller_kind(
    route: &RouteContext,
    state: &CoreState,
) -> Result<
    Option<prefrontal_core_module::manager_runtime::sidekick_tool::SidekickCallerKind>,
    subc_protocol::ErrorBody,
> {
    use prefrontal_core::manager::substrate::WorkerPlacement;
    use prefrontal_core_module::manager_runtime::sidekick_tool::SidekickCallerKind;
    use prefrontal_core_store::agent_registry::ResolveSessionAgent;
    use subc_protocol::Principal;

    let Some(module_id) = foreign_worker_owner(route) else {
        return Ok(None);
    };
    let Some(Principal::Reserved { module_id: runner }) = &route.carrier else {
        return Ok(None);
    };
    if !is_worker_runner_route(route) || !matches!(runner.as_str(), "broca" | "thalamus-harness") {
        return Ok(None);
    }
    let session = prefrontal_core_module::llm_runner_consumer::unwrap_broca_session(&route.session);
    let has_task = state.store
        .get_task_by_session(session)
        .map_err(|_| {
            subc_protocol::ErrorBody::new(
                "sidekick_caller_lookup_failed",
                "Prefrontal couldn't check who owns the calling session, so the call didn't start. Try again.",
            )
        })?
        .is_some();
    let head = state.store
        .resolve_live_agent_id_by_session_id(session)
        .map_err(|_| {
            subc_protocol::ErrorBody::new(
                "sidekick_caller_lookup_failed",
                "Prefrontal couldn't check who owns the calling session, so the call didn't start. Try again.",
            )
        })?;
    Ok(
        (!has_task && matches!(head, ResolveSessionAgent::NotFound)).then(|| {
            let stamp = route.scope.as_ref().expect("module worker stamp");
            let default_root = state
                .route_contexts
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .module_sidekick_roots
                .get(&ModuleScopeKey::new(module_id, stamp))
                .cloned();
            SidekickCallerKind::Module {
                module_id: module_id.to_owned(),
                project_id: stamp.project_id.clone().filter(|id| !id.trim().is_empty()),
                placement: WorkerPlacement::new(runner, Some(&route.harness)),
                default_root,
            }
        }),
    )
}

/// Who is calling core's `sidekick`, from the route context the daemon bound
/// for this call (harness, session and origin path; never the arguments).
/// A route whose harness is Broca's tool-route harness belongs to a coding
/// worker that Broca runs inside core: its session is the route session with
/// Broca's wrapping removed, and it works in the route's origin path. Any
/// other route is an interactive head whose call `HeadTools::serve` relayed:
/// its session is the head's session, and it works in the session directory
/// the relay checked when one was sent, else the route's origin path.
pub(super) fn sidekick_tool_caller(
    route: &RouteContext,
    call: &ToolCallEnvelope,
    state: &CoreState,
) -> Result<
    prefrontal_core_module::manager_runtime::sidekick_tool::SidekickToolCaller,
    subc_protocol::ErrorBody,
> {
    use prefrontal_core_module::manager_runtime::sidekick_tool::{
        SidekickCallerKind, SidekickToolCaller,
    };
    if is_worker_runner_route(route) {
        let session =
            prefrontal_core_module::llm_runner_consumer::unwrap_broca_session(&route.session)
                .to_string();
        let harness = if route.harness == "opencode" {
            "opencode"
        } else {
            "broca"
        }
        .into();
        if let Some(kind) = module_sidekick_caller_kind(route, state)? {
            let folder = stamped_workdir(route.scope.as_ref()).map(Path::to_path_buf);
            return Ok(SidekickToolCaller {
                attribution_project_id: None,
                kind,
                session: route.session.clone(),
                harness,
                directory: folder.clone().unwrap_or_default(),
                checkout: folder,
                call_key: None,
                worker_call: None,
            });
        }
        if foreign_worker_owner(route).is_some() {
            return Err(subc_protocol::ErrorBody::new(
                "sidekick_module_session_not_admitted",
                "The module that owns this session can't run sidekick for it.",
            ));
        }
        let caller = route.caller_project_from_stamp_or_unstamped_route();
        let folder = caller.folder.ok_or_else(project_required)?;
        return Ok(SidekickToolCaller {
            attribution_project_id: caller
                .project_id
                .filter(|_| !route.provisional)
                .map(str::to_owned),
            kind: SidekickCallerKind::Worker,
            session,
            harness,
            directory: folder.to_path_buf(),
            checkout: Some(folder.to_path_buf()),
            call_key: None,
            worker_call: call
                .call_key
                .as_deref()
                .map(str::trim)
                .filter(|key| !key.is_empty())
                .map(|key| {
                    prefrontal_core_module::manager_runtime::sidekick_tool::WorkerCallIdentity {
                        call_key: key.to_string(),
                        tool_call_id: call
                            .tool_call_id
                            .as_deref()
                            .map(str::trim)
                            .filter(|id| !id.is_empty())
                            .map(str::to_string),
                    }
                }),
        });
    }
    let caller = route.caller_project_from_stamp_or_unstamped_route();
    let directory = call
        .caller_session_directory
        .as_deref()
        .map(std::path::PathBuf::from)
        .filter(|path| path.is_absolute() && path.is_dir())
        .or_else(|| caller.folder.map(Path::to_path_buf))
        .ok_or_else(project_required)?;
    Ok(SidekickToolCaller {
        attribution_project_id: caller
            .project_id
            .filter(|_| !route.provisional)
            .map(str::to_owned),
        kind: SidekickCallerKind::Head,
        session: route.session.clone(),
        harness: route.harness.clone(),
        directory,
        checkout: head_answer_checkout(route, &state.store),
        call_key: call.call_key.clone(),
        worker_call: None,
    })
}

pub(super) fn head_answer_checkout(route: &RouteContext, store: &SharedStore) -> Option<PathBuf> {
    let caller = route.caller_project_from_stamp_or_unstamped_route();
    route_project_root(route, store, caller.project_id)
        .or_else(|| caller.folder.map(Path::to_path_buf))
}

#[cfg(test)]
mod tests {
    use super::*;
    use prefrontal_core_module::manager_runtime::sidekick_tool::SidekickCallerKind;
    use prefrontal_core_module::projects_consumer::ProjectsResolveResult;
    use subc_client_rs::test_support::{FrameType, ModuleHarness};

    mod catalog_vectors_tests;

    fn replica_roots(store: &AlfonsoCoreStore, roots: &[&Path]) {
        use prefrontal_core_store::agent_identity_replica::{Placement, PlacementSnapshot};
        store
            .replace_agent_placement(&PlacementSnapshot {
                watermark: "1".into(),
                last_success_ms: 1,
                lag_ms: 0,
                projects: vec![Placement {
                    project_id: "pj-caller".into(),
                    workspace_id: None,
                    roots: roots
                        .iter()
                        .map(|root| root.to_string_lossy().into_owned())
                        .collect(),
                    rootless: false,
                }],
            })
            .unwrap();
    }

    async fn head_without_working_root() -> (Arc<CoreState>, RouteContext) {
        let (handler, route) =
            crate::bind_identity_tests::session_state_fixture("opencode2", true).await;
        let state = handler.state().unwrap();
        state.store.with_board_write_for_test(|conn| {
            conn.execute(
                r#"UPDATE agent SET residence_address_json='{"session":"ses_caller"}' WHERE project_id='pj-caller'"#,
                [],
            )
        }).unwrap();
        (state, route)
    }

    #[tokio::test]
    async fn knowhow_head_route_uses_the_replica_root_or_falls_back_to_the_route_folder() {
        let (state, route) = head_without_working_root().await;
        let replica = prefrontal_test_support::ScratchDir::new("knowhow-replica-root");
        let other = prefrontal_test_support::ScratchDir::new("knowhow-other-root");
        replica_roots(&state.store, &[replica.path()]);
        assert_eq!(
            knowhow_route_root(&route, &state.store).as_deref(),
            Some(replica.path())
        );
        replica_roots(&state.store, &[replica.path(), other.path()]);
        assert_eq!(
            knowhow_route_root(&route, &state.store).as_deref(),
            route.caller_project_from_stamp_or_unstamped_route().folder
        );
    }

    /// A submodule's Git folder lies inside its superproject's, so counting folders from a
    /// linked checkout leads nowhere, or to the superproject.
    #[tokio::test]
    async fn a_worker_in_a_submodule_reads_the_skills_its_head_sees() {
        let (state, mut route) = head_without_working_root().await;
        let scratch = prefrontal_test_support::ScratchDir::new("knowhow-submodule-worker");
        let main = scratch.path().join("main");
        let submodule = main.join("child");
        let worker = scratch.path().join("worker");
        let modules = main.join(".git/modules/child");
        let admin = modules.join("worktrees/worker");
        for folder in [&submodule, &worker, &admin] {
            std::fs::create_dir_all(folder).unwrap();
        }
        std::fs::write(admin.join("commondir"), "../..\n").unwrap();
        std::fs::write(submodule.join(".git"), "gitdir: ../.git/modules/child\n").unwrap();
        std::fs::write(
            worker.join(".git"),
            format!("gitdir: {}\n", admin.display()),
        )
        .unwrap();
        let skill = |root: &Path| root.join(".agents/skills/submodule-fixture");
        let write = |root: &Path, body: &str| {
            std::fs::create_dir_all(skill(root)).unwrap();
            std::fs::write(
                skill(root).join("SKILL.md"),
                format!("---\nname: submodule-fixture\ndescription: Fixture\n---\n{body}\n"),
            )
            .unwrap();
        };
        state
            .store
            .record_task(
                &prefrontal_core::manager::task_record::RecordTaskInput {
                    background_task_id: "bg_submodule_worker".into(),
                    task_state: Some("running".into()),
                    worktree_json: Some(
                        json!({"path": worker, "repoRoot": submodule, "branch": "task", "baseSha": "base"})
                            .to_string(),
                    ),
                    ..Default::default()
                },
                1,
            )
            .unwrap();
        state
            .store
            .with_board_write_for_test(|conn| {
                conn.execute(
                    "UPDATE manager_task SET session_id='ses_submodule_worker' WHERE background_task_id='bg_submodule_worker'",
                    [],
                )
            })
            .unwrap();
        route.session = "ses_submodule_worker".into();
        let found = |mut params: Value| {
            let root = knowhow_route_root(&route, &state.store).unwrap();
            assert_eq!(root, worker);
            let root = knowhow_skill_root(&route, &state.store, root, &mut params);
            let root = knowhow::catalog_root(&params, Some(&root)).unwrap();
            knowhow::find_skill(Some(&root), "submodule-fixture").map(|skill| skill.body)
        };
        write(&main, "the superproject's");
        for params in [json!({}), json!({"directory": worker})] {
            write(&worker, "as of the base commit");
            for body in ["first", "changed"] {
                write(&submodule, body);
                let read = found(params.clone()).unwrap();
                assert!(read.contains(body), "{read}");
            }
            std::fs::remove_dir_all(skill(&submodule)).unwrap();
            assert_eq!(found(params), None);
        }
    }

    #[tokio::test]
    async fn sidekick_head_route_uses_the_replica_root_or_falls_back_to_the_route_folder() {
        let (state, route) = head_without_working_root().await;
        let replica = prefrontal_test_support::ScratchDir::new("sidekick-replica-root");
        let other = prefrontal_test_support::ScratchDir::new("sidekick-other-root");
        let call = ToolCallEnvelope::default();
        replica_roots(&state.store, &[replica.path()]);
        let caller = sidekick_tool_caller(&route, &call, &state).unwrap();
        assert_eq!(caller.checkout.as_deref(), Some(replica.path()));
        replica_roots(&state.store, &[replica.path(), other.path()]);
        let caller = sidekick_tool_caller(&route, &call, &state).unwrap();
        assert_eq!(
            caller.checkout.as_deref(),
            route.caller_project_from_stamp_or_unstamped_route().folder
        );
    }

    fn stamp(workdir: &Path, kind: &str) -> subc_protocol::scope::ScopeStamp {
        serde_json::from_value(json!({
            "owner":{"kind":"reserved","module_id":"fixture-module"},
            "ref":"65432109876543216543210987654321", "scope_epoch":1,
            "kind":kind, "owner_authorized":true, "attributes":{},
            "project_id":"pj-fixture", "workdir":workdir,
        }))
        .unwrap()
    }

    fn windows_catalog_vector(expected: String, unix_digest: &str, windows_digest: &str) -> String {
        // Change only Sidekick's three absolute-root patterns and the two
        // digests they affect. All other pinned bytes must still match.
        let unix_pattern = r#""pattern": "^/""#;
        let pattern =
            serde_json::to_string(r"^(?:[A-Za-z]:[/\\]|[/\\]{2}[^/\\]+[/\\][^/\\]+)").unwrap();
        let unix_schema = "8c7cb0d028c249a7638459bbc3ff1c52fed757fbee35c2312e027a4123a9a360";
        let windows_schema = "8f3869b64c9ade65e7f2e5f6bac18c3fa3c17026c6e96c6ad27b5547171499df";
        assert_eq!(expected.matches(unix_pattern).count(), 3);
        assert_eq!(expected.matches(unix_schema).count(), 1);
        assert_eq!(expected.matches(unix_digest).count(), 1);
        expected
            .replace(unix_pattern, &format!("\"pattern\": {pattern}"))
            .replace(unix_schema, windows_schema)
            .replace(unix_digest, windows_digest)
    }

    fn vector(name: &str, value: &Value) {
        let bytes = serde_json::to_string_pretty(value).unwrap() + "\n";
        let path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../test-vectors/sidekick-module-caller-v1")
            .join(name);
        if std::env::var_os("SIDEKICK_UPDATE_VECTORS").is_some() {
            assert!(!cfg!(windows), "the files pin the non-Windows catalog");
            std::fs::write(path, bytes).unwrap();
        } else {
            let expected = std::fs::read_to_string(path).unwrap();
            let expected = if cfg!(windows)
                && matches!(name, "owner-catalog-reply.json" | "sidekick-preset.json")
            {
                windows_catalog_vector(
                    expected,
                    "c60e5c294b2fae2c02c5af65c5046f161d563e5cf3728ab1c72b2e2a04f4686a",
                    "77046483d0dfa5669ab9375a6ee7d5207da7826833b3791215f58ed4206781cb",
                )
            } else {
                expected
            };
            assert_eq!(expected, bytes, "{name}");
        }
    }

    async fn request(
        module: &mut ModuleHarness,
        handle: RouteHandle,
        request: &Value,
    ) -> (FrameType, Value) {
        let corr = module
            .send_request(handle, serde_json::to_vec(request).unwrap())
            .await;
        let frame = module.read_reply(handle, corr).await;
        (
            frame.header.ty,
            serde_json::from_slice(&frame.body).unwrap(),
        )
    }

    #[tokio::test]
    async fn module_sidekick_enforces_carriers_and_routes_admitted_reviews() {
        use catalog_vectors_tests::{git, scripted_reader, FixtureRouting};

        let (handler, _) = crate::bind_identity_tests::session_state_fixture_with_manager(
            "opencode",
            true,
            |manager| manager.use_route_cooldown_recorder_for_test(Arc::new(FixtureRouting)),
        )
        .await;
        let workdir = prefrontal_test_support::ScratchDir::new("module-sidekick-catalog");
        let scope = stamp(workdir.path(), "worker");
        let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
        let bind = |channel, principal: &str, harness: &str| {
            RouteBindRequest::new(
                RouteHandle::detached(channel, 1),
                RouteTarget::ToolProvider {
                    module_id: PREFRONTAL_MODULE_ID.into(),
                },
                subc_protocol::BindIdentity::new(harness, "alfonso:module-research"),
            )
            .with_principal(subc_protocol::Principal::Reserved {
                module_id: principal.into(),
            })
            .with_scope(scope.clone())
        };
        let owner = module
            .bind_route(bind(601, "fixture-module", "fixture-module"))
            .await;
        let runner = module
            .bind_route(bind(602, "broca", BROCA_TOOL_ROUTE_HARNESS))
            .await;
        let other = module
            .bind_route(bind(603, "another-module", "another-module"))
            .await;
        let describe = json!({"name":"role.describe", "arguments":{}});
        assert_eq!(
            request(&mut module, owner, &describe).await.0,
            FrameType::Response
        );
        let catalog = json!({"name":"tool.catalog", "arguments":{"preset":"sidekick","params":{}}});
        let (ty, reply) = request(&mut module, owner, &catalog).await;
        assert_eq!(ty, FrameType::Response, "{reply}");
        assert!(reply["tools"][0].get("reply").is_none());
        assert!(reply.get("system_text").is_none());
        vector("owner-catalog-request.json", &catalog);
        vector("owner-catalog-reply.json", &reply);
        assert_eq!(
            request(&mut module, other, &catalog).await.0,
            FrameType::Error
        );
        let sidekick = json!({"name":"sidekick","arguments":{"tasks":[{"explore":"Find the source"}],"background":true}});
        assert_eq!(
            request(&mut module, owner, &sidekick).await.0,
            FrameType::Error
        );
        let (ty, refusal) = request(&mut module, runner, &sidekick).await;
        assert_eq!(ty, FrameType::Response, "{refusal}");
        assert_eq!(
            refusal["errorCode"],
            "sidekick_module_background_unsupported"
        );
        let mut text = catalog.clone();
        text["arguments"]["system_text"] = json!({"preset":"sidekick"});
        for carrier in [owner, runner] {
            let (ty, with_text) = request(&mut module, carrier, &text).await;
            assert_eq!(ty, FrameType::Response, "{with_text}");
            assert_eq!(with_text["tools"], reply["tools"]);
            assert_eq!(with_text["system_text"]["tool_names"], json!(["sidekick"]));
            let material = with_text["system_text"]["text"].as_str().unwrap();
            assert!(material.starts_with("## Sidekick\n`sidekick` hands read-only questions"));
            assert!(material.ends_with("The call returns when all its answers are in."));
            assert_ne!(with_text["catalog_digest"], reply["catalog_digest"]);
        }
        assert_eq!(request(&mut module, other, &text).await.0, FrameType::Error);
        for preset in [
            None,
            Some("worker"),
            Some("head"),
            Some("reader"),
            Some("runner_head"),
            Some("sidekick"),
        ] {
            let mut catalog = json!({"name":"tool.catalog", "arguments":{"params":{}}});
            if let Some(preset) = preset {
                catalog["arguments"]["preset"] = json!(preset);
            }
            let (ty, body) = request(&mut module, runner, &catalog).await;
            assert_eq!(ty, FrameType::Response, "{body}");
            assert_eq!(body["tools"].as_array().unwrap().len(), 1);
            assert_eq!(body["tools"][0]["name"], "sidekick");
            if preset.is_none() {
                assert_eq!(body["presets"], json!(["sidekick"]));
            }
            if preset == Some("sidekick") {
                vector("sidekick-preset.json", &body);
            }
        }
        for tool in ["ask", "notify", "knowhow", "work", "tool.yield"] {
            let (_, refusal) =
                request(&mut module, runner, &json!({"name":tool,"arguments":{}})).await;
            assert_eq!(
                refusal["errorCode"], "module_tool_not_admitted",
                "{tool}: {refusal}"
            );
        }
        let root = workdir.path().canonicalize().unwrap();
        git(&root, &["init", "-q"]);
        git(&root, &["commit", "--allow-empty", "-qm", "Baseline"]);
        std::fs::write(
            root.join("example.rs"),
            "/// Handles the input.\nfn example() {}\n",
        )
        .unwrap();
        git(&root, &["add", "example.rs"]);
        let state = handler.state().unwrap();
        state
            .manager
            .shared_projects_consumer()
            .store(Arc::new(SidekickProjects::registered(&[(
                "pj-fixture",
                &root,
            )])));
        let reader_roots = Arc::new(std::sync::Mutex::new(Vec::new()));
        let fixture = scripted_reader(
            &state.manager,
            &reader_roots,
            r#"{"flags":[{"path":"example.rs","line":1,"quote":"Handles the input.","reason":"Name the accepted input format."}]}"#,
        );
        state
            .manager
            .work
            .set_llm_runner_consumer_for_test(fixture.consumer());

        let review =
            json!({"name":"sidekick","arguments":{"tasks":[{"review":"staged","root":root}]}});
        let (ty, reply) = request(&mut module, runner, &review).await;
        assert_eq!(ty, FrameType::Response, "{reply}");
        assert_eq!(reply["isError"], false, "{reply}");
        assert_eq!(
            reader_roots.lock().unwrap().as_slice(),
            std::slice::from_ref(&root)
        );
        assert!(
            reply["content"][0]["text"]
                .as_str()
                .unwrap()
                .contains("Name the accepted input format."),
            "{reply}"
        );
        module.shutdown().await;
    }

    struct SidekickProjects(Vec<prefrontal_core_module::projects_consumer::EnumeratedProject>);

    impl SidekickProjects {
        fn registered(roots: &[(&str, &Path)]) -> Self {
            use prefrontal_base::task_lifecycle::launch_admission::tests::fixture_root_record;
            use prefrontal_core_module::projects_consumer::EnumeratedProject;

            Self(
                roots
                    .iter()
                    .map(|&(id, path)| {
                        let root = path.to_str().unwrap().to_owned();
                        EnumeratedProject {
                            rootless: false,
                            project_id: id.into(),
                            name: id.into(),
                            workspace_id: None,
                            roots: vec![root.clone()],
                            root_records: Some(vec![fixture_root_record(root, true)]),
                            implicit: false,
                            ref_kind: "registered".into(),
                            device_fingerprint: None,
                            last_route_activity_ms: None,
                        }
                    })
                    .collect(),
            )
        }
    }

    impl prefrontal_core_module::projects_consumer::ProjectsConsumer for SidekickProjects {
        fn is_connected(&self) -> bool {
            true
        }

        fn resolve<'a>(
            &'a self,
            _: &'a str,
        ) -> futures_util::future::BoxFuture<'a, Option<ProjectsResolveResult>> {
            Box::pin(async { None })
        }

        fn enumerate(
            &self,
        ) -> futures_util::future::BoxFuture<
            '_,
            Result<
                prefrontal_core_module::projects_consumer::ProjectsEnumerateResult,
                prefrontal_core_module::projects_consumer::UnavailableCause,
            >,
        > {
            Box::pin(async {
                Ok(
                    prefrontal_core_module::projects_consumer::ProjectsEnumerateResult {
                        workspaces: Vec::new(),
                        projects: self.0.clone(),
                        generation: 1,
                    },
                )
            })
        }
    }

    #[tokio::test]
    async fn module_sidekick_default_root_is_admitted_and_shared_only_with_the_stamped_scope() {
        let (handler, mut owner) =
            crate::bind_identity_tests::session_state_fixture("opencode", true).await;
        let state = handler.state().unwrap();
        let scratch = prefrontal_test_support::ScratchDir::new("module-sidekick-default-root");
        let checkout = |name| {
            let path = scratch.path().join(name);
            let output = std::process::Command::new("git")
                .arg("init")
                .arg("-q")
                .arg(&path)
                .output()
                .unwrap();
            assert!(output.status.success(), "{:?}", output.stderr);
            path
        };
        let root = checkout("allowed");
        let outside = checkout("outside");
        let unregistered = checkout("unregistered");
        state
            .manager
            .shared_projects_consumer()
            .store(Arc::new(SidekickProjects::registered(&[
                ("pj-fixture", &root),
                ("pj-outside", &outside),
            ])));
        owner.scope = Some(stamp(scratch.path(), "worker"));
        owner.carrier = Some(subc_protocol::Principal::Reserved {
            module_id: "fixture-module".into(),
        });
        let mut runner = owner.clone();
        runner.carrier = Some(subc_protocol::Principal::Reserved {
            module_id: "broca".into(),
        });
        runner.harness = BROCA_TOOL_ROUTE_HARNESS.into();
        runner.session = "alfonso:module-research".into();
        let configured = |route: &RouteContext| {
            let caller = sidekick_tool_caller(route, &ToolCallEnvelope::default(), &state).unwrap();
            let SidekickCallerKind::Module { default_root, .. } = caller.kind else {
                panic!("expected module caller");
            };
            default_root
        };
        let arguments = |path: &Path| json!({"preset":"sidekick", "params":{"default_root":path}});
        for path in [&unregistered, &outside, Path::new("relative")] {
            let refusal = module_sidekick_catalog(&state, &owner, &arguments(path))
                .await
                .unwrap_err();
            assert_eq!(refusal.code, "invalid_request");
            assert_eq!(refusal.detail.unwrap()["field"], "params.default_root");
            assert_eq!(configured(&runner), None);
        }
        module_sidekick_catalog(&state, &owner, &arguments(&root))
            .await
            .unwrap();
        assert_eq!(configured(&runner), Some(root));
        let mut newer_scope = runner.clone();
        newer_scope.scope.as_mut().unwrap().scope_epoch += 1;
        assert_eq!(configured(&newer_scope), None);
        module_sidekick_catalog(&state, &owner, &json!({"preset":"sidekick", "params":{}}))
            .await
            .unwrap();
        assert_eq!(configured(&runner), None);
    }

    #[tokio::test]
    async fn module_sidekick_classification_uses_runner_stamp_and_unowned_session() {
        let (handler, mut route) =
            crate::bind_identity_tests::session_state_fixture("opencode", true).await;
        let state = handler.state().unwrap();
        let head = route.session.clone();
        route.harness = BROCA_TOOL_ROUTE_HARNESS.into();
        route.carrier = Some(subc_protocol::Principal::Reserved {
            module_id: "broca".into(),
        });
        route.scope = Some(stamp(&route.route_origin_path, "worker"));
        route.session = "alfonso:module-caller".into();
        assert_eq!(
            module_sidekick_caller_kind(&route, &state).unwrap(),
            Some(SidekickCallerKind::Module {
                module_id: "fixture-module".into(),
                project_id: Some("pj-fixture".into()),
                placement: prefrontal_core::manager::substrate::WorkerPlacement::default(),
                default_root: None,
            })
        );
        route.carrier = Some(subc_protocol::Principal::Reserved {
            module_id: "thalamus-harness".into(),
        });
        route.harness = "opencode".into();
        assert_eq!(
            module_sidekick_caller_kind(&route, &state).unwrap(),
            Some(SidekickCallerKind::Module {
                module_id: "fixture-module".into(),
                project_id: Some("pj-fixture".into()),
                placement: prefrontal_core::manager::substrate::WorkerPlacement::new(
                    "thalamus-harness",
                    Some("opencode"),
                ),
                default_root: None,
            })
        );
        route.session = head;
        assert!(module_sidekick_caller_kind(&route, &state)
            .unwrap()
            .is_none());
        route.session = "alfonso:module-caller".into();
        route.scope = Some(stamp(&route.route_origin_path, "ephemeral"));
        assert!(module_sidekick_caller_kind(&route, &state)
            .unwrap()
            .is_none());
        route.scope = Some(stamp(&route.route_origin_path, "worker"));
        route.carrier = Some(subc_protocol::Principal::Reserved {
            module_id: "fixture-module".into(),
        });
        assert!(module_sidekick_caller_kind(&route, &state)
            .unwrap()
            .is_none());
    }
}
