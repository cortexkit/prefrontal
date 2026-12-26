use super::*;
use cortexkit_role_tool_provider::catalog::{CatalogRequest, SystemTextItem};
use futures_util::future::BoxFuture;
use prefrontal_base::test_support::runner::ScriptedBroca;
use prefrontal_core_module::routing_cooldown::{
    DecisionSurface, RouteCooldownRecorder, RouteCooldownUpdate, RouteSelectInput,
    RouteSelectResult, SelectedRoute,
};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, sync::Mutex};

const VECTOR_ROOT: &str = "/fixture/module-sidekick-catalog";
const RUN_ID: &str = "fixture-review-run";
const ANSWER: &str = r#"{"flags":[]}"#;

pub(super) struct FixtureRouting;

impl RouteCooldownRecorder for FixtureRouting {
    fn record_cooldown(&self, _: RouteCooldownUpdate) -> BoxFuture<'_, Result<(), String>> {
        Box::pin(async { Ok(()) })
    }

    fn select_route(
        &self,
        _: RouteSelectInput,
    ) -> BoxFuture<'_, Result<RouteSelectResult, String>> {
        Box::pin(async {
            Ok(RouteSelectResult {
                selected: SelectedRoute {
                    model: json!({"provider":"fixture-provider", "model":"fixture-reader"}),
                    route_key: "fixture-provider/fixture-reader".into(),
                    capacity_key: "fixture-provider/fixture-reader".into(),
                    prompt_params: json!({}),
                },
                decision_id: "fixture-review".into(),
                decision_surface: DecisionSurface::Legacy,
            })
        })
    }
}

pub(super) fn git(checkout: &Path, args: &[&str]) {
    let output = std::process::Command::new("git")
        .current_dir(checkout)
        .args([
            "-c",
            "core.hooksPath=/dev/null",
            "-c",
            "user.name=Sidekick Fixture",
            "-c",
            "user.email=fixture@example.invalid",
        ])
        .args(args)
        .output()
        .unwrap();
    assert!(output.status.success(), "git {args:?}: {output:?}");
}

fn catalog(preset: &str, default_root: Option<&Path>) -> Value {
    let mut request = CatalogRequest::default()
        .with_preset(preset)
        .with_system_text(SystemTextItem::default().with_preset("sidekick"));
    if let Some(root) = default_root {
        request.params.insert("default_root".into(), json!(root));
    }
    json!({"name":"tool.catalog", "arguments":request})
}

pub(super) fn scripted_reader(
    manager: &Arc<ManagerRuntime>,
    roots: &Arc<Mutex<Vec<PathBuf>>>,
    answer: &'static str,
) -> Arc<ScriptedBroca> {
    let manager = Arc::downgrade(manager);
    let roots = roots.clone();
    let runner = ScriptedBroca::new(Arc::new(move |session, request| {
        let manager = manager.clone();
        let roots = roots.clone();
        Box::pin(async move {
            Ok(match request["method"].as_str().unwrap() {
                "session.send" => {
                    let root = manager
                        .upgrade()
                        .unwrap()
                        .sidekick_reader_root(&session)
                        .expect("sidekick reader must be bound before the first send");
                    roots.lock().unwrap().push(root);
                    json!({"state":"finished", "run_id":RUN_ID, "reason":"completed"})
                }
                "session.read" => json!({
                    "history_version":1, "incarnation":"fixture-history",
                    "messages":[{"ordinal":1, "mid":"m1", "created_at_ms":1,
                        "message":{"role":"assistant", "content":[{"type":"text", "text":answer}]}}],
                    "lineage_state":{"state":"completed", "last_run_id":RUN_ID},
                }),
                "run.status" => {
                    json!({"run_id":RUN_ID, "state":"completed", "final_step_finish_reason":"stop"})
                }
                "run.result" => json!({
                    "run_id":RUN_ID, "state":"completed",
                    "final_message":{"ordinal":1, "mid":"m1", "text":answer},
                }),
                "session.release" => json!({"state":"deleted"}),
                method => panic!("unexpected fixture runner method: {method}"),
            })
        })
    }));
    *runner.description.lock().unwrap() = json!({
        "majors":[{"version":"llm-runner/v1", "ops":["session.send", "session.baseline", "session.read", "run.status", "run.result"]}],
        "capabilities":["plans", "fetch-plan-optional-tools/v1", "delivery_order"],
    });
    runner
}

fn pin_samples(scratch: &Path, samples: BTreeMap<&str, Value>) {
    let path =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/module-sidekick-catalog-v2");
    let update = std::env::var_os("MODULE_SIDEKICK_CATALOG_UPDATE_VECTORS").is_some();
    assert!(
        !update || !cfg!(windows),
        "the files pin the non-Windows catalog"
    );
    let pin = |name: &str, bytes: &[u8]| {
        let file = path.join(name);
        if update {
            std::fs::write(&file, bytes).unwrap_or_else(|error| panic!("write {file:?}: {error}"));
        } else {
            let expected = std::fs::read_to_string(&file)
                .unwrap_or_else(|error| panic!("read {file:?}: {error}"));
            let expected = if cfg!(windows) {
                match name {
                    "catalog-reply.json" | "catalog-without-default-root-reply.json" => {
                        windows_catalog_vector(
                            expected,
                            "52b9a7c836bbe534f5d21b11f49b931bf59fbabf569cc5c1bf97f129207076be",
                            "efe8e2bf83a0965951efc4273a9cc6a855a49377daa511e67685752f62f7489a",
                        )
                    }
                    "SHA256SUMS" => {
                        // Only the two catalog replies have different captured bytes.
                        let unix =
                            "5d316e763ceee05b6264be6b5d7a19f9c0a773d782e0be2787a082b9c13e5f45";
                        let windows =
                            "d333d7827e1ce516bea87446519df0abe95081fdadcece65c39f5bbfc05b243d";
                        assert_eq!(expected.matches(unix).count(), 2);
                        expected.replace(unix, windows)
                    }
                    _ => expected,
                }
            } else {
                expected
            };
            assert_eq!(
                expected,
                std::str::from_utf8(bytes).expect("UTF-8 capture"),
                "{name} drifted",
            );
        }
    };
    let mut sums = format!(
        "{:x}  README.md\n",
        Sha256::digest(std::fs::read(path.join("README.md")).unwrap())
    );
    // The JSON serializer escapes native separators. Replace the encoded
    // scratch prefix and its separator, leaving the checkout name intact.
    let prefix = format!("{}{}", scratch.to_str().unwrap(), std::path::MAIN_SEPARATOR);
    let encoded = serde_json::to_string(&prefix).unwrap();
    let encoded = &encoded[1..encoded.len() - 1];
    for (name, sample) in samples {
        let bytes = (serde_json::to_string_pretty(&sample).unwrap() + "\n")
            .replace(encoded, &format!("{VECTOR_ROOT}/"));
        pin(name, bytes.as_bytes());
        sums.push_str(&format!("{:x}  {name}\n", Sha256::digest(bytes.as_bytes())));
    }
    pin("SHA256SUMS", sums.as_bytes());
}

#[tokio::test]
async fn module_sidekick_catalog_wire_samples_match_pinned_bytes() {
    let (handler, _) = crate::bind_identity_tests::session_state_fixture_with_manager(
        "opencode",
        true,
        |manager| manager.use_route_cooldown_recorder_for_test(Arc::new(FixtureRouting)),
    )
    .await;
    let state = handler.state().unwrap();
    let scratch = prefrontal_test_support::ScratchDir::new("module-sidekick-catalog-vectors");
    let workdir = scratch.path().canonicalize().unwrap();
    let root = workdir.join("checkout");
    let outside = workdir.join("other-checkout");
    for checkout in [&root, &outside] {
        std::fs::create_dir(checkout).unwrap();
        git(checkout, &["init", "-q"]);
    }
    git(
        &root,
        &["commit", "--allow-empty", "-qm", "Review fixture baseline"],
    );
    std::fs::write(
        root.join("example.rs"),
        "/// A fixture comment.\nfn example() {}\n",
    )
    .unwrap();
    git(&root, &["add", "example.rs"]);
    state
        .manager
        .shared_projects_consumer()
        .store(Arc::new(SidekickProjects::registered(&[
            ("pj-fixture", &root),
            ("pj-outside", &outside),
        ])));
    let reader_roots = Arc::new(Mutex::new(Vec::new()));
    let fixture = scripted_reader(&state.manager, &reader_roots, ANSWER);
    state
        .manager
        .work
        .set_llm_runner_consumer_for_test(fixture.consumer());

    let scope = stamp(&workdir, "worker");
    let mut no_project = scope.clone().with_project_id(None);
    no_project.scope_ref = "12345678901234567890123456789012".into();
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let bind = |channel, principal: &str, harness: &str, scope| {
        RouteBindRequest::new(
            RouteHandle::detached(channel, 1),
            RouteTarget::ToolProvider {
                module_id: PREFRONTAL_MODULE_ID.into(),
            },
            subc_protocol::BindIdentity::new(harness, "alfonso:module-catalog-vectors"),
        )
        .with_principal(subc_protocol::Principal::Reserved {
            module_id: principal.into(),
        })
        .with_scope(scope)
    };
    let owner = module
        .bind_route(bind(601, "fixture-module", "fixture-module", scope.clone()))
        .await;
    let caller = module
        .bind_route(bind(602, "broca", BROCA_TOOL_ROUTE_HARNESS, scope))
        .await;
    let projectless = module
        .bind_route(bind(603, "fixture-module", "fixture-module", no_project))
        .await;

    let mut samples = BTreeMap::new();
    let without_root = catalog("sidekick", None);
    let (ty, without_root_reply) = request(&mut module, owner, &without_root).await;
    assert_eq!(ty, FrameType::Response, "{without_root_reply}");
    let with_root = catalog("sidekick", Some(&root));
    let (ty, with_root_reply) = request(&mut module, owner, &with_root).await;
    assert_eq!(ty, FrameType::Response, "{with_root_reply}");
    assert_eq!(
        with_root_reply["system_text"],
        without_root_reply["system_text"]
    );
    samples.insert("catalog-request.json", with_root.clone());
    samples.insert("catalog-reply.json", with_root_reply);
    samples.insert("catalog-without-default-root-request.json", without_root);
    samples.insert(
        "catalog-without-default-root-reply.json",
        without_root_reply,
    );

    // The scope's working directory is outside both checkouts. Without the catalog's remembered
    // root, Sidekick would refuse this rootless task before it opened a reader.
    let tool = json!({"name":"sidekick", "arguments":{"tasks":[{"review":"staged"}]}});
    let (ty, reply) = request(&mut module, caller, &tool).await;
    assert_eq!(ty, FrameType::Response, "{reply}");
    assert_eq!(reply["isError"], false, "{reply}");
    let roots = reader_roots.lock().unwrap();
    assert_eq!(roots.as_slice(), std::slice::from_ref(&root));
    samples.insert(
        "sidekick-rootless-call.json",
        json!({
            "request":tool, "reply":reply, "reader_root":roots[0],
        }),
    );
    drop(roots);

    for (file, route, body) in [
        (
            "catalog-refusal-relative-root.json",
            owner,
            catalog("sidekick", Some(Path::new("checkout"))),
        ),
        (
            "catalog-refusal-wrong-preset.json",
            owner,
            catalog("worker", Some(&root)),
        ),
        ("catalog-refusal-no-project.json", projectless, with_root),
        (
            "catalog-refusal-outside-project.json",
            owner,
            catalog("sidekick", Some(&outside)),
        ),
    ] {
        let (ty, reply) = request(&mut module, route, &body).await;
        assert_eq!(ty, FrameType::Error, "{file}: {reply}");
        samples.insert(file, reply);
    }
    module.shutdown().await;
    pin_samples(&workdir, samples);
}
