//! The `tool_catalogs` member of an open reply, and its published samples.

use super::applied_plan::RunCatalog;
use super::*;
use crate::forwarding_provider::{answer_program_scope_catalog, ServedTools};
use crate::head_tools::{CallFailure, HeadTools, RouteLease};
use crate::BoxFuture;
use prefrontal_core_store::relay_record::RelayContext;
use prefrontal_core_store::runner_head::RunnerHeadBinding;
use prefrontal_core_store::runner_head_typed::RouteProjection;
use std::sync::atomic::AtomicBool;

const NOTICES: &str = cortexkit_role_tool_provider::CATALOG_REMOVED;
const SEARCH_TAG: &str = "code.search.public/v1";

/// AFT serves presets, Entorhinal and Plexus can name removed tools, and core
/// answers as it does in production. Every name and text is invented.
struct Fleet;

fn tool(name: &str, text: &str) -> Value {
    json!({"name":name,"description":text,"schema_digest":format!("digest-{name}"),"semantics":1,
        "capabilities":[],"modes":["classic","codemode"],
        "input_schema":{"type":"object","properties":{"nest":{"type":"string"}}}})
}

fn answer_of(module: &str, request: &Value) -> Value {
    let answer = |digest: &str, tools: Vec<Value>| json!({"generation":"kestrel-1","catalog_digest":digest,"tools":tools});
    match module {
        "aft" => {
            assert!(matches!(
                request["preset"].as_str(),
                Some("head" | "worker")
            ));
            answer(
                "aft-digest",
                vec![
                    tool("read", "Read one nest record."),
                    tool("kestrel_count", "Count the nests on a ridge."),
                ],
            )
        }
        "entorhinal" => {
            assert_eq!(request, &json!({"params":{"removed":true}}));
            let mut answer = answer(
                "entorhinal-digest",
                vec![tool("kestrel_find", "Find a nest by its ridge.")],
            );
            answer["presets"] = json!(["head"]);
            answer["removed"] = json!([
                {"name":"kestrel_sort","message":"Mira switched Kestrel sorting off on 3 May."}
            ]);
            answer
        }
        "plexus" => {
            // A selected read has no room for removal notices, so it doesn't
            // ask for them; a worker's read has no selection.
            assert_eq!(
                request.get("preset").is_none(),
                request["params"]["removed"] == true
            );
            let mut search = tool("kestrel_search", "Search public nest notes.");
            search["capabilities"] = json!([SEARCH_TAG]);
            answer("plexus-digest", vec![search])
        }
        PREFRONTAL_MODULE_ID => crate::forwarding_provider::answer_catalog(
            request,
            &ServedTools::from_catalog_modules(&[]),
        )
        .unwrap(),
        _ => panic!("unexpected module: {module}"),
    }
}

impl crate::head_tools::Port for Fleet {
    fn modules(&self) -> BoxFuture<'_, Result<Vec<Value>, String>> {
        let entry = |id: &str, extra: &[&str]| {
            let mut provides = vec!["tool-provider/v1", "call-modes/v1", "worker-runs/v1"];
            provides.extend(extra);
            json!({"module_id":id,"capabilities":{"provides":provides}})
        };
        let modules = vec![
            entry("aft", &[]),
            entry("entorhinal", &[]),
            entry("plexus", &[]),
            entry(PREFRONTAL_MODULE_ID, &[crate::codemode_head::CAPABILITY]),
        ];
        Box::pin(async { Ok(modules) })
    }

    fn scoped_catalog<'a>(
        &'a self,
        module: &'a str,
        _: &'a Path,
        request: Value,
        _: &'a crate::flow_relay::HeadScope,
    ) -> BoxFuture<'a, Result<Value, String>> {
        Box::pin(async move { Ok(answer_of(module, &request)) })
    }

    fn scoped_describe<'a>(
        &'a self,
        module: &'a str,
        _: &'a Path,
        _: &'a crate::flow_relay::HeadScope,
    ) -> BoxFuture<'a, Result<Value, String>> {
        assert_ne!(module, PREFRONTAL_MODULE_ID, "core doesn't describe itself");
        let capabilities: &[&str] = if module == "aft" { &[] } else { &[NOTICES] };
        Box::pin(async move { Ok(json!({"capabilities":capabilities})) })
    }

    fn catalog<'a>(
        &'a self,
        _: &'a str,
        _: &'a Path,
        _: Value,
    ) -> BoxFuture<'a, Result<Value, String>> {
        panic!("a program's catalog is read under its invoking scope")
    }

    fn ensure_head_route<'a>(
        &'a self,
        _: &'a str,
        _: &'a RelayContext,
    ) -> BoxFuture<'a, Result<RouteLease, ErrorBody>> {
        panic!("the fleet only serves catalogs")
    }

    fn call<'a>(
        &'a self,
        _: &'a str,
        _: &'a RelayContext,
        _: Vec<u8>,
        _: &'a AtomicBool,
    ) -> BoxFuture<'a, Result<Value, CallFailure>> {
        panic!("the fleet only serves catalogs")
    }
}

fn fleet(f: &Fixture) -> RunCatalog {
    RunCatalog(Arc::new(HeadTools::with_port(
        f.store.clone(),
        Arc::new(Fleet),
    )))
}

fn record_head_plan(f: &Fixture) {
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
                    "tool_items":[
                        {"provider":PREFRONTAL_MODULE_ID,"preset":"runner_head"},
                        {"provider":"aft","preset":"head","params":{}},
                        {"provider":"plexus","preset":"head","params":{"tools":["kestrel_search"]}}
                    ],
                    "composition":{"providers":[{"provider":PREFRONTAL_MODULE_ID,"tools":[
                        {"name":"board"}
                    ]},{"provider":"plexus","tools":[
                        {"name":"kestrel_search","capabilities":[SEARCH_TAG]}
                    ]}]}
                }),
                plan_identity: "kestrel-plan".into(),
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
}

fn modules_of(member: &Value) -> Vec<&str> {
    member
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect()
}

/// Every listed tool of a carried module is defined in that module's answer.
fn assert_defines_its_tools(reply: &Value) {
    for listed in reply["catalog"].as_array().unwrap() {
        let Some(entry) = reply["tool_catalogs"].get(listed["module"].as_str().unwrap()) else {
            continue;
        };
        assert!(
            entry["answer"]["tools"]
                .as_array()
                .unwrap()
                .iter()
                .any(|tool| tool["name"] == listed["tool"] && tool["input_schema"].is_object()),
            "{listed}"
        );
    }
}

/// Compare a reply with its published sample. Core's own answer changes with
/// every edit of a tool's text, so of that one only the frame is pinned.
fn check_sample(name: &str, reply: &Value) {
    let folder = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/codemode-run-scope-catalogs-v1");
    let bytes = format!("{}\n", serde_json::to_string_pretty(reply).unwrap());
    if let Some(target) = std::env::var_os("CODEMODE_RUN_SCOPE_CAPTURE_DIR") {
        std::fs::create_dir_all(&target).unwrap();
        std::fs::write(Path::new(&target).join(name), bytes).unwrap();
        return;
    }
    use sha2::{Digest, Sha256};
    let recorded = std::fs::read(folder.join(name)).unwrap();
    let sum = format!("{:x}  {name}", Sha256::digest(&recorded));
    let sums = std::fs::read_to_string(folder.join("SHA256SUMS")).unwrap();
    assert!(sums.lines().any(|line| line == sum), "{name}");
    let without_core = |mut reply: Value| {
        let core = reply
            .pointer_mut(&format!("/tool_catalogs/{PREFRONTAL_MODULE_ID}/answer"))
            .map(Value::take);
        (reply, core.is_some_and(|answer| answer["tools"].is_array()))
    };
    assert_eq!(
        without_core(reply.clone()),
        without_core(serde_json::from_slice(&recorded).unwrap()),
        "{name}"
    );
}

#[tokio::test]
async fn a_heads_open_reply_carries_each_providers_own_answer() {
    let f = Fixture::new();
    record_head_plan(&f);
    let catalog = fleet(&f);
    let reply = f.open_on(&catalog, f.request()).await.unwrap();
    let listed: BTreeSet<_> = reply["catalog"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| tool["module"].as_str().unwrap())
        .collect();
    assert_eq!(
        listed,
        BTreeSet::from(["aft", "entorhinal", "plexus", PREFRONTAL_MODULE_ID])
    );
    let member = &reply["tool_catalogs"];
    // Plexus was read with a selection, so its answer can't say what was
    // switched off: the program's executor asks it itself.
    assert_eq!(
        modules_of(member),
        ["aft", "entorhinal", PREFRONTAL_MODULE_ID]
    );
    assert_defines_its_tools(&reply);
    assert_eq!(
        member["aft"],
        json!({"preset":"head","answer":answer_of("aft", &json!({"preset":"head"}))})
    );
    assert_eq!(
        member["entorhinal"],
        json!({"answer":answer_of("entorhinal", &json!({"params":{"removed":true}}))})
    );
    let own = answer_program_scope_catalog(&ServedTools::from_catalog_modules(&[])).unwrap();
    assert_eq!(member[PREFRONTAL_MODULE_ID], json!({"answer":own}));
    check_sample("open-reply-head.json", &reply);

    // The stored run keeps only the short list, so the same run opened again
    // has no answers to carry. Nothing else differs.
    let repeated = f.open_on(&catalog, f.request()).await.unwrap();
    let mut without = reply;
    without.as_object_mut().unwrap().remove("tool_catalogs");
    assert_eq!(
        serde_json::to_vec(&repeated).unwrap(),
        serde_json::to_vec(&without).unwrap()
    );
    check_sample("open-reply-repeated.json", &repeated);
}

#[tokio::test]
async fn worker_replies_carry_answers_and_sidekick_replies_do_not() {
    let f = Fixture::new();
    let worker = f.worker_scope("mason-task", "mason");
    f.grant_worker_codemode("mason-task");
    let reply = f
        .open_on(&fleet(&f), f.worker_request(&worker))
        .await
        .unwrap();
    assert_eq!(modules_of(&reply["tool_catalogs"]), ["aft"]);
    assert_eq!(reply["tool_catalogs"]["aft"]["preset"], "worker");
    assert_defines_its_tools(&reply);
    check_sample("open-reply-worker.json", &reply);

    let sidekick = f.sidekick_scope("sidekick-kestrel", None);
    let reply = f
        .open_on(&sidekick::ModuleCatalog, f.sidekick_request(&sidekick))
        .await
        .unwrap();
    assert!(reply.get("tool_catalogs").is_none());
    check_sample("open-reply-sidekick.json", &reply);
}

/// The daemon refuses a reply over its frame limit, which would fail the open.
#[test]
fn answers_that_would_not_fit_one_reply_are_left_out() {
    let answer = |bytes: usize| ProviderAnswer {
        preset: None,
        answer: Arc::new(json!({"tools":[],"padding":"x".repeat(bytes)}).into()),
    };
    let mut reply = json!({"catalog":[
        {"tool":"a","module":"large"},{"tool":"b","module":"larger"},{"tool":"c","module":"small"}
    ]});
    super::super::tool_catalogs::add(
        &mut reply,
        BTreeMap::from([
            ("large".into(), answer(2 * 1024 * 1024)),
            ("larger".into(), answer(2 * 1024 * 1024)),
            ("small".into(), answer(10)),
            ("unlisted".into(), answer(10)),
        ]),
    );
    assert_eq!(modules_of(&reply["tool_catalogs"]), ["large", "small"]);
}

#[derive(Clone, Default)]
struct SlowOpens(Arc<Mutex<Vec<BTreeMap<String, u64>>>>);
#[derive(Default)]
struct Fields(BTreeMap<String, u64>, bool);
impl tracing::field::Visit for Fields {
    fn record_u64(&mut self, field: &tracing::field::Field, value: u64) {
        self.0.insert(field.name().into(), value);
    }
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        self.1 |=
            field.name() == "message" && format!("{value:?}") == "codemode_run_scope_open_slow";
    }
}
impl tracing::Subscriber for SlowOpens {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        *metadata.level() == tracing::Level::INFO
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        let mut fields = Fields::default();
        event.record(&mut fields);
        if fields.1 {
            self.0.lock().unwrap().push(fields.0);
        }
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

/// Delays the whole catalog read of a program.
struct Slowly(RunCatalog, Duration);
#[async_trait]
impl FlowCatalogPort for Slowly {
    async fn flow_catalog(&self) -> Result<Vec<Value>, String> {
        self.0.flow_catalog().await
    }
    async fn observed_head_run_catalog(
        &self,
        root: Option<&Path>,
        scope: &crate::flow_relay::HeadScope,
        selection: Option<&HeadSelection>,
    ) -> Result<ObservedRunCatalog, String> {
        tokio::time::sleep(self.1).await;
        self.0
            .observed_head_run_catalog(root, scope, selection)
            .await
    }
}

#[tokio::test(start_paused = true)]
async fn only_an_open_over_a_tenth_of_a_second_logs_where_the_time_went() {
    let f = Fixture::new();
    record_head_plan(&f);
    let log = SlowOpens::default();
    let _guard = tracing::subscriber::set_default(log.clone());
    let mut catalog = Slowly(fleet(&f), Duration::from_millis(100));
    f.open_on(&catalog, f.request()).await.unwrap();
    assert!(log.0.lock().unwrap().is_empty());

    catalog.1 = Duration::from_millis(130);
    let mut second = f.request();
    second["run_id"] = json!("second-run");
    f.open_on(&catalog, second).await.unwrap();
    let lines = log.0.lock().unwrap();
    let expected = [
        ("total_ms", 130),
        ("catalog_ms", 130),
        ("store_ms", 0),
        ("apply_ms", 0),
        ("parent_routes_ms", 0),
        // Plexus is read twice: for its search's current name, then with it.
        ("catalogs", 5),
        ("catalogs_cached", 5),
    ]
    .map(|(name, value)| (name.to_owned(), value));
    assert_eq!(*lines, [BTreeMap::from(expected)]);
}
