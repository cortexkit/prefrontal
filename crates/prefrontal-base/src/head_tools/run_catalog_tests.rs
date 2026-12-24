//! How a program's catalog is read: all providers at once, and not again for
//! the next program while the answers are young.

use super::*;
use crate::flow_relay::HeadScope;
use std::sync::atomic::AtomicUsize;
use tokio::sync::Barrier;

const MODULES: [&str; 9] = [
    "module-a", "module-b", "module-c", "module-d", "module-e", "module-f", "module-g", "module-h",
    "module-i",
];

/// Fake providers, each serving one tool named after the number of the read.
#[derive(Default)]
struct Providers {
    modules: Mutex<Vec<Value>>,
    /// Every catalog read as it arrives: module, scope epoch, request.
    reads: Mutex<Vec<(String, u64, Value)>>,
    /// When set, a read answers only after all modules were asked.
    all_asked: Option<Barrier>,
    delays: Mutex<BTreeMap<&'static str, Duration>>,
    refusals: Mutex<BTreeMap<&'static str, ErrorBody>>,
    answers: Mutex<BTreeMap<&'static str, Value>>,
    names_removed: Mutex<BTreeSet<&'static str>>,
    describe_delay: Mutex<Duration>,
    describes: AtomicUsize,
}

impl Providers {
    fn new(modules: &[&str]) -> Self {
        Self {
            modules: Mutex::new(modules.iter().map(|id| entry(id, 1)).collect()),
            ..Default::default()
        }
    }

    fn take_reads(&self) -> Vec<String> {
        std::mem::take(&mut *self.reads.lock().unwrap())
            .into_iter()
            .map(|(module, _, _)| module)
            .collect()
    }
}

fn entry(id: &str, spawn: u64) -> Value {
    json!({"module_id":id,"state":"running","ready":true,"incarnation":"daemon-1","spawn":spawn,
        "capabilities":{"provides":["tool-provider/v1","call-modes/v1"]}})
}

impl Port for Providers {
    fn modules(&self) -> BoxFuture<'_, Result<Vec<Value>, String>> {
        Box::pin(async { Ok(self.modules.lock().unwrap().clone()) })
    }

    fn scoped_run_catalog<'a>(
        &'a self,
        module: &'a str,
        _: &'a Path,
        request: Value,
        scope: &'a HeadScope,
    ) -> BoxFuture<'a, Result<Value, ErrorBody>> {
        Box::pin(async move {
            let read = {
                let mut reads = self.reads.lock().unwrap();
                reads.push((module.to_owned(), scope.scope_epoch, request));
                reads.iter().filter(|(id, _, _)| id == module).count()
            };
            if let Some(all_asked) = &self.all_asked {
                all_asked.wait().await;
            }
            let delay = self.delays.lock().unwrap().get(module).copied();
            if let Some(delay) = delay {
                tokio::time::sleep(delay).await;
            }
            if let Some(refusal) = self.refusals.lock().unwrap().get(module) {
                return Err(refusal.clone());
            }
            if let Some(answer) = self.answers.lock().unwrap().get(module) {
                return Ok(answer.clone());
            }
            Ok(json!({"generation":read,"catalog_digest":"digest",
                "tools":[{"name":format!("{module}-tool"),"modes":["codemode"]}]}))
        })
    }

    fn scoped_describe<'a>(
        &'a self,
        module: &'a str,
        _: &'a Path,
        _: &'a HeadScope,
    ) -> BoxFuture<'a, Result<Value, String>> {
        self.describes.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            let delay = self.delays.lock().unwrap().get(module).copied();
            let delay = delay.unwrap_or_default() + *self.describe_delay.lock().unwrap();
            if !delay.is_zero() {
                tokio::time::sleep(delay).await;
            }
            let capabilities: Vec<&str> = self
                .names_removed
                .lock()
                .unwrap()
                .contains(module)
                .then_some(cortexkit_role_tool_provider::CATALOG_REMOVED)
                .into_iter()
                .collect();
            Ok(json!({"capabilities":capabilities}))
        })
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
        panic!("a catalog read opens no head route")
    }

    fn call<'a>(
        &'a self,
        _: &'a str,
        _: &'a RelayContext,
        _: Vec<u8>,
        _: &'a AtomicBool,
    ) -> BoxFuture<'a, Result<Value, CallFailure>> {
        panic!("a catalog read calls no tool")
    }
}

fn head_tools(providers: &Arc<Providers>) -> Arc<HeadTools> {
    Arc::new(HeadTools::with_port(
        crate::relay_custody::test_store(),
        providers.clone(),
    ))
}

fn scope(agent: &str, epoch: u64) -> HeadScope {
    HeadScope {
        agent_id: agent.into(),
        session_id: format!("{agent}-session"),
        harness: "runner".into(),
        scope_ref: format!("{agent}-scope"),
        scope_epoch: epoch,
        attributes: Default::default(),
    }
}

fn root() -> &'static Path {
    Path::new(prefrontal_test_support::test_absolute_path!("/project"))
}

/// One program's catalog, as `codemode.run_scope.open` reads it. Answers how
/// many provider answers were kept from an earlier program.
async fn program(tools: &Arc<HeadTools>, scope: &HeadScope) -> usize {
    tools
        .observed_run_catalog(root(), scope, None)
        .await
        .unwrap()
        .reads()
        .cached
}

/// Let background reads that were just started finish.
async fn settle() {
    for _ in 0..20 {
        tokio::task::yield_now().await;
    }
}

#[tokio::test(start_paused = true)]
async fn every_provider_is_asked_before_any_of_them_answers() {
    let providers = Arc::new(Providers {
        all_asked: Some(Barrier::new(MODULES.len())),
        ..Providers::new(&MODULES)
    });
    let tools = head_tools(&providers);
    let scope = scope("agent", 1);
    let catalog = tokio::time::timeout(
        Duration::from_secs(5),
        tools.observed_run_catalog(root(), &scope, None),
    )
    .await
    .expect("a provider waited for another one's answer")
    .unwrap();
    assert_eq!(catalog.modules.len(), MODULES.len());
}

#[derive(Clone, Default)]
struct Warnings(Arc<Mutex<Vec<String>>>);
struct ProviderField(Option<String>);
impl tracing::field::Visit for ProviderField {
    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        if field.name() == "provider" {
            self.0 = Some(value.to_owned());
        }
    }
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        if field.name() == "provider" {
            self.0 = Some(format!("{value:?}"));
        }
    }
}
impl tracing::Subscriber for Warnings {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        *metadata.level() == tracing::Level::WARN
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        let mut provider = ProviderField(None);
        event.record(&mut provider);
        self.0.lock().unwrap().extend(provider.0);
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

#[tokio::test(start_paused = true)]
async fn answers_are_put_together_in_module_order_whatever_order_they_arrive_in() {
    let providers = Arc::new(Providers::new(&[
        "first",
        "refusing",
        "slow",
        "timing-out",
        "last",
    ]));
    // The later a module stands in the list, the sooner it answers.
    *providers.delays.lock().unwrap() = BTreeMap::from([
        ("first", Duration::from_millis(50)),
        ("refusing", Duration::from_millis(40)),
        ("slow", Duration::from_millis(30)),
        ("timing-out", Duration::from_millis(20)),
    ]);
    *providers.refusals.lock().unwrap() = BTreeMap::from([
        (
            "refusing",
            ErrorBody::new("scope_owner_mismatch", "not yours"),
        ),
        (
            "timing-out",
            ErrorBody::new("preflight_timeout", "no answer"),
        ),
    ]);
    let tools = head_tools(&providers);
    let warnings = Warnings::default();
    let _log = tracing::subscriber::set_default(warnings.clone());
    let mut observations = RunCatalogObservations::default();
    let catalog = tools
        .run_catalog_inner(
            root(),
            &scope("agent", 1),
            None,
            None,
            Some(&mut observations),
        )
        .await
        .unwrap();

    let listed: Vec<_> = catalog
        .modules
        .iter()
        .map(|module| {
            let tools = module["roles"][0]["tools"].as_array().unwrap();
            (module["module_id"].as_str().unwrap(), tools.len())
        })
        .collect();
    assert_eq!(
        listed,
        [
            ("first", 1),
            ("refusing", 0),
            ("slow", 1),
            ("timing-out", 0),
            ("last", 1)
        ]
    );
    let observed: Vec<_> = observations
        .providers
        .iter()
        .map(|seen| (seen.provider.as_str(), seen.reply_tool_count, seen.cause))
        .collect();
    assert_eq!(
        observed,
        [
            ("first", Some(1), "no_admitted_program_tools"),
            ("slow", Some(1), "no_admitted_program_tools"),
            ("last", Some(1), "no_admitted_program_tools"),
        ]
    );
    let failures: Vec<_> = observations
        .failures
        .iter()
        .map(|failure| (failure.module.as_str(), failure.code.as_str()))
        .collect();
    assert_eq!(
        failures,
        [
            ("refusing", "scope_owner_mismatch"),
            ("timing-out", "preflight_timeout"),
        ]
    );
    // Each failure warns twice: once per scope and cause, and once per program.
    assert_eq!(
        *warnings.0.lock().unwrap(),
        ["refusing", "refusing", "timing-out", "timing-out"]
    );
}

#[tokio::test(start_paused = true)]
async fn the_first_malformed_module_in_order_names_the_error() {
    let providers = Arc::new(Providers::new(&["good", "bad-first", "bad-second"]));
    *providers.delays.lock().unwrap() = BTreeMap::from([("bad-first", Duration::from_millis(50))]);
    *providers.answers.lock().unwrap() = BTreeMap::from([
        ("bad-first", json!({"generation":1})),
        ("bad-second", json!({"presets":"head","tools":[]})),
    ]);
    let tools = head_tools(&providers);
    for _ in 0..2 {
        let error = tools
            .observed_run_catalog(root(), &scope("agent", 1), None)
            .await
            .err()
            .unwrap();
        assert_eq!(error, "bad-first: catalog has no tools array");
    }
    // A malformed answer isn't kept: the second program asked for it again.
    let reads = providers.take_reads();
    let asked = |module| reads.iter().filter(|read| *read == module).count();
    assert_eq!(
        (asked("good"), asked("bad-first"), asked("bad-second")),
        (1, 2, 2)
    );
}

#[tokio::test(start_paused = true)]
async fn the_next_program_uses_kept_answers_and_refreshes_them_behind_it() {
    let providers = Arc::new(Providers::new(&MODULES));
    let tools = head_tools(&providers);
    let scope = scope("agent", 1);
    assert_eq!(program(&tools, &scope).await, 0);
    assert_eq!(providers.take_reads(), MODULES);

    assert_eq!(program(&tools, &scope).await, MODULES.len());
    settle().await;
    assert!(providers.take_reads().is_empty());

    tokio::time::sleep(Duration::from_secs(6)).await;
    // Reads now take a while, and neither of two programs waits for them.
    *providers.delays.lock().unwrap() = MODULES
        .into_iter()
        .map(|module| (module, Duration::from_secs(1)))
        .collect();
    let asked = tokio::time::Instant::now();
    assert_eq!(program(&tools, &scope).await, MODULES.len());
    settle().await;
    assert_eq!(program(&tools, &scope).await, MODULES.len());
    assert_eq!(asked.elapsed(), Duration::ZERO);
    settle().await;
    assert_eq!(providers.take_reads(), MODULES, "one refresh per provider");
    providers.delays.lock().unwrap().clear();
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(program(&tools, &scope).await, MODULES.len());
    settle().await;
    assert!(providers.take_reads().is_empty(), "the refresh is young");

    tokio::time::sleep(Duration::from_secs(31)).await;
    assert_eq!(program(&tools, &scope).await, 0);
    assert_eq!(providers.take_reads(), MODULES);
    assert_eq!(
        providers.describes.load(Ordering::SeqCst),
        MODULES.len(),
        "one describe per incarnation"
    );
}

#[tokio::test(start_paused = true)]
async fn programs_started_together_share_one_read_per_provider() {
    let providers = Arc::new(Providers::new(&MODULES));
    *providers.delays.lock().unwrap() = MODULES
        .into_iter()
        .map(|module| (module, Duration::from_millis(5)))
        .collect();
    let tools = head_tools(&providers);
    let scope = scope("agent", 1);
    tokio::join!(program(&tools, &scope), program(&tools, &scope));
    assert_eq!(providers.take_reads(), MODULES);
}

#[tokio::test(start_paused = true)]
async fn another_epoch_selection_or_incarnation_asks_again_and_a_refusal_is_not_kept() {
    use crate::fetch_plan::head_selection::HeadSelection;

    let providers = Arc::new(Providers::new(&["stays", "restarts"]));
    let tools = head_tools(&providers);
    let first = scope("agent", 1);
    program(&tools, &first).await;
    providers.take_reads();

    program(&tools, &scope("agent", 2)).await;
    assert_eq!(providers.take_reads(), ["stays", "restarts"]);

    let selection = HeadSelection::parse(Some(&json!({"version":1,"capabilities":{},"providers":{
        "stays":{"preset":"head"}, "restarts":{}
    }})))
    .unwrap()
    .unwrap();
    tools
        .observed_run_catalog(root(), &first, Some(&selection))
        .await
        .unwrap();
    assert_eq!(providers.take_reads(), ["stays", "restarts"]);

    providers.modules.lock().unwrap()[1] = entry("restarts", 2);
    assert_eq!(program(&tools, &first).await, 1);
    assert_eq!(providers.take_reads(), ["restarts"]);

    providers.modules.lock().unwrap()[1] = entry("restarts", 3);
    providers
        .refusals
        .lock()
        .unwrap()
        .insert("restarts", ErrorBody::new("preflight_timeout", "no answer"));
    program(&tools, &first).await;
    program(&tools, &first).await;
    assert_eq!(providers.take_reads(), ["restarts", "restarts"]);
}

#[tokio::test(start_paused = true)]
async fn a_plugin_change_drops_that_agents_answers_even_those_still_on_their_way() {
    let providers = Arc::new(Providers::new(&["plugins"]));
    let tools = head_tools(&providers);
    let (changed, other) = (scope("changed", 1), scope("other", 1));
    program(&tools, &changed).await;
    program(&tools, &other).await;
    providers.take_reads();

    tools.forget_run_catalogs("changed");
    assert_eq!(program(&tools, &other).await, 1);
    assert_eq!(program(&tools, &changed).await, 0);
    assert_eq!(providers.take_reads(), ["plugins"]);

    // A read that began before the change may still list the plugin.
    tools.forget_run_catalogs("changed");
    providers
        .delays
        .lock()
        .unwrap()
        .insert("plugins", Duration::from_millis(5));
    tokio::join!(program(&tools, &changed), async {
        tokio::time::sleep(Duration::from_millis(1)).await;
        tools.forget_run_catalogs("changed");
    });
    assert_eq!(program(&tools, &changed).await, 0);
    assert_eq!(providers.take_reads(), ["plugins", "plugins"]);
}

#[tokio::test(start_paused = true)]
async fn removal_notices_are_asked_for_where_offered_and_change_nothing_here() {
    let providers = Arc::new(Providers::new(&["notices", "plain"]));
    providers.names_removed.lock().unwrap().insert("notices");
    let tool = json!({"name":"kestrel_find","modes":["codemode"]});
    let notice = json!({"name":"kestrel_sort","message":"Mira switched Kestrel off."});
    providers.answers.lock().unwrap().insert(
        "notices",
        json!({"tools":[tool],"removed":[notice, {"name":"kestrel_find","message":"Back again."}]}),
    );
    let tools = head_tools(&providers);
    let mut catalog = tools
        .observed_run_catalog(root(), &scope("agent", 1), None)
        .await
        .unwrap();
    let requests: Vec<_> = providers
        .reads
        .lock()
        .unwrap()
        .iter()
        .map(|(module, _, request)| (module.clone(), request.clone()))
        .collect();
    assert_eq!(
        requests,
        [
            ("notices".into(), json!({"params":{"removed":true}})),
            ("plain".into(), json!({})),
        ]
    );
    assert_eq!(catalog.modules[0]["roles"][0]["tools"], json!([tool]));
    let answers = catalog.take_answers();
    assert_eq!(answers["notices"].answer["removed"][0], notice);
}

/// Until a provider said whether it names removed tools, its answer may lack
/// them, so it doesn't stand in for the read of the program's executor.
#[tokio::test(start_paused = true)]
async fn a_provider_slow_to_describe_itself_delays_a_program_only_briefly() {
    let providers = Arc::new(Providers::new(&["slow"]));
    providers.names_removed.lock().unwrap().insert("slow");
    *providers.describe_delay.lock().unwrap() = Duration::from_secs(10);
    let tools = head_tools(&providers);
    let scope = scope("agent", 1);
    let asked = tokio::time::Instant::now();
    let mut first = tools
        .observed_run_catalog(root(), &scope, None)
        .await
        .unwrap();
    assert!(asked.elapsed() < Duration::from_secs(2));
    assert_eq!(
        first.modules[0]["roles"][0]["tools"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert!(first.take_answers().is_empty());

    tokio::time::sleep(Duration::from_secs(10)).await;
    let mut second = tools
        .observed_run_catalog(root(), &scope, None)
        .await
        .unwrap();
    assert!(second.take_answers().contains_key("slow"));
    let last = providers.reads.lock().unwrap().last().unwrap().2.clone();
    assert_eq!(last, json!({"params":{"removed":true}}));
    assert_eq!(providers.describes.load(Ordering::SeqCst), 1);
}

/// Prints how long a program waits for its catalog when nine providers each
/// need 5 ms for each request. The first program also asks each provider once
/// whether it has removal notices. Run with `--run-ignored only --no-capture`.
#[tokio::test]
#[ignore = "prints timings"]
async fn program_catalog_timing() {
    let providers = Arc::new(Providers::new(&MODULES));
    *providers.delays.lock().unwrap() = MODULES
        .into_iter()
        .map(|module| (module, Duration::from_millis(5)))
        .collect();
    let store = crate::relay_custody::test_store();
    // The first query loads the store's schema; keep that out of the timing.
    crate::codemode_scope::head_run_plan(&store, "agent", "runner", "agent-session").unwrap();
    let mut times = [Vec::new(), Vec::new()];
    for epoch in 0..20 {
        let tools = Arc::new(HeadTools::with_port(store.clone(), providers.clone()));
        let scope = scope("agent", epoch);
        for times in &mut times {
            let started = std::time::Instant::now();
            tools
                .observed_run_catalog(root(), &scope, None)
                .await
                .unwrap();
            times.push(started.elapsed());
        }
    }
    for (name, mut times) in ["first", "second"].into_iter().zip(times) {
        times.sort();
        println!(
            "{name} program: median {:?}, fastest {:?}",
            times[times.len() / 2],
            times[0]
        );
    }
}
