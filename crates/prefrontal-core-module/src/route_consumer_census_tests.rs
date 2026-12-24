use proc_macro2::{TokenStream, TokenTree};
use quote::ToTokens;
use std::{
    fs,
    path::{Path, PathBuf},
};
use syn::{visit::Visit, Item};

#[derive(Default)]
struct Census {
    function: String,
    sites: Vec<String>,
    operations: bool,
    in_work_service: bool,
}

fn test_only(attrs: &[syn::Attribute]) -> bool {
    attrs.iter().any(|attr| {
        let text = attr.meta.to_token_stream().to_string().replace(' ', "");
        matches!(
            text.as_str(),
            "cfg(test)" | r#"cfg(any(test,feature="test-support"))"# | "test" | "tokio::test"
        )
    })
}

impl Census {
    fn record(&mut self, kind: &str, detail: String) {
        self.sites
            .push(format!("{}:{kind}:{detail}", self.function));
    }

    fn consumer_literals(&mut self, tokens: TokenStream) {
        #[derive(Default)]
        struct Names(Vec<String>);
        impl<'ast> Visit<'ast> for Names {
            // Workload and target-agent match patterns are not consumer values.
            fn visit_pat(&mut self, _: &'ast syn::Pat) {}
            fn visit_lit_str(&mut self, literal: &'ast syn::LitStr) {
                let name = literal.value();
                if prefrontal_core::identity::is_self_consumer(&name)
                    || matches!(
                        name.as_str(),
                        "mason" | "sidekick" | "athena" | "athena.gather" | "lab" | "core"
                    )
                {
                    self.0.push(name);
                }
            }
            fn visit_macro(&mut self, mac: &'ast syn::Macro) {
                if mac.path.is_ident("json") {
                    if let Ok(expr) = syn::parse2::<syn::Expr>(mac.tokens.clone()) {
                        self.visit_expr(&expr);
                    }
                }
            }
        }
        let mut names = Names::default();
        if let Ok(expr) = syn::parse2::<syn::Expr>(tokens) {
            names.visit_expr(&expr);
        }
        for name in names.0 {
            let site = format!("{}:consumer:{name}", self.function);
            if !self.sites.contains(&site) {
                self.sites.push(site);
            }
        }
    }

    fn json_consumers(&mut self, tokens: TokenStream) {
        let tokens: Vec<_> = tokens.into_iter().collect();
        for window in tokens.windows(3) {
            if let [TokenTree::Literal(key), TokenTree::Punct(colon), TokenTree::Literal(value)] =
                window
            {
                if colon.as_char() == ':'
                    && syn::parse_str::<syn::LitStr>(&key.to_string())
                        .is_ok_and(|key| key.value() == "consumer")
                {
                    self.consumer_literals(TokenStream::from(TokenTree::Literal(value.clone())));
                }
            }
        }
        for token in tokens {
            if let TokenTree::Group(group) = token {
                self.json_consumers(group.stream());
            }
        }
    }

    fn macro_body(&mut self, tokens: TokenStream) {
        for token in tokens {
            if let TokenTree::Group(group) = token {
                if let Ok(file) = syn::parse2::<syn::File>(group.stream()) {
                    self.visit_file(&file);
                } else {
                    self.macro_body(group.stream());
                }
            }
        }
    }

    fn macro_literals(&mut self, tokens: TokenStream) {
        for token in tokens {
            match token {
                TokenTree::Group(group) => self.macro_literals(group.stream()),
                TokenTree::Literal(literal) => {
                    if let Ok(literal) = syn::parse_str::<syn::LitStr>(&literal.to_string()) {
                        self.visit_lit_str(&literal);
                    }
                }
                _ => {}
            }
        }
    }
}

impl<'ast> Visit<'ast> for Census {
    fn visit_item(&mut self, item: &'ast Item) {
        let attrs = match item {
            Item::Fn(item) => &item.attrs,
            Item::Mod(item) => &item.attrs,
            Item::Impl(item) => &item.attrs,
            Item::Macro(item) => &item.attrs,
            _ => return syn::visit::visit_item(self, item),
        };
        if !test_only(attrs) {
            syn::visit::visit_item(self, item);
        }
    }

    fn visit_item_fn(&mut self, item: &'ast syn::ItemFn) {
        let previous = std::mem::replace(&mut self.function, item.sig.ident.to_string());
        syn::visit::visit_item_fn(self, item);
        self.function = previous;
    }

    fn visit_item_impl(&mut self, item: &'ast syn::ItemImpl) {
        let is_work_service =
            matches!(&*item.self_ty, syn::Type::Path(ty) if ty.path.is_ident("WorkService"));
        let previous = std::mem::replace(&mut self.in_work_service, is_work_service);
        syn::visit::visit_item_impl(self, item);
        self.in_work_service = previous;
    }

    fn visit_impl_item_fn(&mut self, item: &'ast syn::ImplItemFn) {
        if test_only(&item.attrs) {
            return;
        }
        let name = if self.in_work_service {
            format!("WorkService::{}", item.sig.ident)
        } else {
            item.sig.ident.to_string()
        };
        let previous = std::mem::replace(&mut self.function, name);
        syn::visit::visit_impl_item_fn(self, item);
        self.function = previous;
    }

    fn visit_trait_item_fn(&mut self, item: &'ast syn::TraitItemFn) {
        let previous = std::mem::replace(&mut self.function, item.sig.ident.to_string());
        syn::visit::visit_trait_item_fn(self, item);
        self.function = previous;
    }

    fn visit_expr_struct(&mut self, expr: &'ast syn::ExprStruct) {
        if !self.operations
            && expr.path.segments.last().is_some_and(|part| {
                part.ident == "RouteSelectInput" || part.ident == "RouteSelectPanelInput"
            })
            // `Input { field, ..base }` without its own consumer keeps the base's
            // consumer, and the base literal is recorded where it is built.
            && !(expr.rest.is_some()
                && !expr
                    .fields
                    .iter()
                    .any(|field| field.member.to_token_stream().to_string() == "consumer"))
        {
            if let Some(field) = expr
                .fields
                .iter()
                .find(|field| field.member.to_token_stream().to_string() == "consumer")
            {
                self.consumer_literals(field.expr.to_token_stream());
            }
            let consumer = expr
                .fields
                .iter()
                .find(|field| field.member.to_token_stream().to_string() == "consumer")
                .map(|field| field.expr.to_token_stream().to_string().replace(' ', ""))
                .unwrap_or_else(|| "MISSING".into());
            let consumer = if consumer.starts_with("routing.get(\"consumer\")") {
                "$stored".into()
            } else {
                consumer
            };
            self.record("input", consumer);
        }
        syn::visit::visit_expr_struct(self, expr);
    }

    fn visit_local(&mut self, local: &'ast syn::Local) {
        if !self.operations && matches!(&local.pat, syn::Pat::Ident(pat) if pat.ident == "consumer")
        {
            if let Some(init) = &local.init {
                self.consumer_literals(init.expr.to_token_stream());
            }
        }
        syn::visit::visit_local(self, local);
    }

    fn visit_expr_assign(&mut self, expr: &'ast syn::ExprAssign) {
        if !self.operations {
            let consumer = match &*expr.left {
                syn::Expr::Field(field) => field.member.to_token_stream().to_string() == "consumer",
                syn::Expr::Index(index) => {
                    matches!(&*index.index, syn::Expr::Lit(literal) if matches!(&literal.lit, syn::Lit::Str(key) if key.value() == "consumer"))
                }
                _ => false,
            };
            if consumer {
                self.consumer_literals(expr.right.to_token_stream());
            }
        }
        syn::visit::visit_expr_assign(self, expr);
    }

    fn visit_expr_tuple(&mut self, expr: &'ast syn::ExprTuple) {
        if !self.operations
            && expr.elems.len() == 2
            && matches!(&expr.elems[0], syn::Expr::Lit(literal) if matches!(&literal.lit, syn::Lit::Str(key) if key.value() == "consumer"))
        {
            self.consumer_literals(expr.elems[1].to_token_stream());
        }
        syn::visit::visit_expr_tuple(self, expr);
    }

    fn visit_expr_call(&mut self, expr: &'ast syn::ExprCall) {
        if !self.operations
            && expr
                .func
                .to_token_stream()
                .to_string()
                .ends_with("core_oneshot_route_input")
        {
            self.consumer_literals(expr.args.first().unwrap().to_token_stream());
            self.record(
                "oneshot",
                expr.args.first().unwrap().to_token_stream().to_string(),
            );
        }
        syn::visit::visit_expr_call(self, expr);
    }

    fn visit_expr_method_call(&mut self, expr: &'ast syn::ExprMethodCall) {
        if !self.operations && expr.method == "consumer_models" {
            if let Some(consumer) = expr.args.first() {
                self.consumer_literals(consumer.to_token_stream());
            }
        }
        if self.operations {
            let method = expr.method.to_string();
            if matches!(
                method.as_str(),
                "record_usage"
                    | "record_cooldown"
                    | "set_decision_outcome"
                    | "set_decision_outcome_with_provider"
                    | "set_seat_decision_outcome_with_provider"
                    | "report"
                    | "pool_acquire"
                    | "pool_renew"
                    | "pool_release"
                    | "pool_wall"
            ) {
                self.record("operation", method);
            }
        } else if expr.method == "select_route"
            || expr.method == "select_pinned_route"
            || expr.method == "select_route_waiting"
            || expr.method == "select_route_pin_only"
            || expr.method == "select_route_reporting_pin"
            || expr.method == "select_panel"
            || expr.method == "estimate_panel"
            || expr.method == "select_legacy_panel"
        {
            self.record("send", expr.method.to_string());
        }
        syn::visit::visit_expr_method_call(self, expr);
    }

    fn visit_lit_str(&mut self, literal: &'ast syn::LitStr) {
        if self.operations
            && matches!(
                literal.value().as_str(),
                "route.record_usage"
                    | "route.record_cooldown"
                    | "route.set_decision_outcome"
                    | "route.account_observe"
                    | "route.report"
                    | "route.pool_acquire"
                    | "route.pool_renew"
                    | "route.pool_release"
                    | "route.pool_wall"
            )
        {
            self.record("wire", literal.value());
        } else if !self.operations && literal.value() == "route.select" {
            self.record("wire", "route.select".into());
        }
    }

    fn visit_macro(&mut self, mac: &'ast syn::Macro) {
        // Domain runtime methods live inside macro_rules bodies, so scanning only
        // ordinary Rust items would silently omit most routing callers.
        if mac.path.is_ident("macro_rules") {
            self.macro_body(mac.tokens.clone());
        } else {
            // Work-tool demand is assembled from (key, value) tuples in vec!,
            // so visit those expressions as well as ordinary struct fields.
            if !self.operations && mac.path.is_ident("vec") {
                if let Ok(items) = syn::parse::Parser::parse2(
                    syn::punctuated::Punctuated::<syn::Expr, syn::Token![,]>::parse_terminated,
                    mac.tokens.clone(),
                ) {
                    for item in items {
                        self.visit_expr(&item);
                    }
                }
            }
            if !self.operations && mac.path.is_ident("json") {
                self.json_consumers(mac.tokens.clone());
            }
            self.macro_literals(mac.tokens.clone());
        }
    }
}

fn sources(path: &Path, files: &mut Vec<PathBuf>) {
    for entry in fs::read_dir(path).unwrap() {
        let path = entry.unwrap().path();
        let name = path.file_name().unwrap().to_string_lossy();
        if path.is_dir() {
            if !matches!(name.as_ref(), "tests" | "runtime_tests") {
                sources(&path, files);
            }
        } else if path.extension().is_some_and(|ext| ext == "rs")
            && name != "tests.rs"
            && !name.ends_with("_tests.rs")
            && name != "route_consumer_census_tests.rs"
        {
            files.push(path);
        }
    }
}

fn parse_source(source: &str) -> syn::File {
    // The census records consumer values, not whether their spelling came from
    // a literal or the static identity-name macro.
    let names = regex::Regex::new(r#"prefrontal_core::module_name!\(\s*"([^"]*)"\s*\)"#).unwrap();
    let source = names.replace_all(source, |captures: &regex::Captures<'_>| {
        format!(
            "{:?}",
            format!("{}{}", prefrontal_core::MODULE_ID, &captures[1])
        )
    });
    syn::parse_file(&source).unwrap()
}

#[test]
fn consumer_census_reads_dynamic_and_panel_origins() {
    let syntax = syn::parse_file(
        r#"
        fn request() {
            let declarations = json!({"consumers": [
                {"name": "prefrontal-core.scenario", "priority": "interactive"},
                {"name": "prefrontal-core.athena.classifier", "priority": "blocking"},
                {"name": "prefrontal-core.athena", "priority": "worker"},
                {"name": "prefrontal-core.wake", "priority": "background"}
            ]});
            let consumer = if gather { "athena.gather" } else { "lab" };
            let input = RouteSelectInput { consumer: Some(match lane {
                Map => "sidekick", _ => "prefrontal-core.sidekick.explore",
            }.into()) };
            let panel = RouteSelectPanelInput { consumer: "athena".into() };
            input.consumer = Some("mason".into());
            let stored = json!({"consumer":"prefrontal-core.mason"});
            let demand = vec![("consumer", json!("prefrontal-core.lab"))];
            core_oneshot_route_input("core", None, vec![]);
        }
    "#,
    )
    .unwrap();
    let mut census = Census::default();
    census.visit_file(&syntax);
    // Declarations classify consumers but do not originate routing requests.
    let actual: std::collections::BTreeSet<_> = census
        .sites
        .iter()
        .filter_map(|site| site.strip_prefix("request:consumer:"))
        .collect();
    let expected = [
        "athena.gather",
        "lab",
        "sidekick",
        "prefrontal-core.sidekick.explore",
        "athena",
        "mason",
        "prefrontal-core.mason",
        "prefrontal-core.lab",
        "core",
    ]
    .into_iter()
    .collect();
    assert_eq!(actual, expected);
}

#[test]
fn route_select_consumer_census_matches_constraints() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let mut files = Vec::new();
    for source in [
        "crates/prefrontal-core-module/src",
        "crates/prefrontal-ground/src",
        "crates/prefrontal-base/src",
        "crates/prefrontal-campaign/src",
    ] {
        sources(&root.join(source), &mut files);
    }
    assert!(
        files.len() > 300,
        "routing census must scan production sources"
    );
    let mut actual = Vec::new();
    for file in files {
        let syntax = parse_source(&fs::read_to_string(&file).unwrap());
        let mut census = Census::default();
        census.visit_file(&syntax);
        let relative = file
            .strip_prefix(&root)
            .unwrap()
            .to_string_lossy()
            .replace(std::path::MAIN_SEPARATOR, "/");
        actual.extend(
            census
                .sites
                .into_iter()
                .map(|site| format!("{relative}:{site}")),
        );
    }
    actual.sort();
    // Request builders carry the role; shared transports and retry sends are
    // counted too so a new caller cannot bypass the ownership decision.
    let mut expected: Vec<String> = [
        "crates/prefrontal-core-module/src/scenario_routing.rs:scenario_route_input:input:Some(\"prefrontal-core.scenario\".into())",
        "crates/prefrontal-core-module/src/scenario_routing.rs:select_scenario_route:send:select_route",
        // Consult/spec Gather-phase retries keep the gather consumer.
        // Classify and Merge retries still use prefrontal-core.lab for verdict/spec consults.
        "crates/prefrontal-campaign/src/campaign/scaffolding.rs:create_rerouted_sidekick_successor:input:Some(consumer.to_string())",
        "crates/prefrontal-campaign/src/campaign/scaffolding.rs:create_rerouted_sidekick_successor:send:select_route",
        // One exact route admitted with no fallback: the synthesizer pin before
        // synthesis or a spec merge, and the stored aggregator route a mint-only
        // spec refire re-admits for each of its legs.
        "crates/prefrontal-campaign/src/consult/runtime/chair_credit.rs:synthesizer_route_input:input:Some(\"prefrontal-core.athena.synthesizer\".into())",
        "crates/prefrontal-campaign/src/consult/runtime/chair_credit.rs:admit_chair_after_credit_refusal:send:select_route",
        "crates/prefrontal-campaign/src/consult/runtime/seating.rs:admit_consult_route_pin_inner:send:select_route_pin_only",
        "crates/prefrontal-campaign/src/consult/runtime/seating.rs:first_uncooled_runner_up:input:Some(\"prefrontal-core.athena\".into())",
        "crates/prefrontal-campaign/src/consult/runtime/seating.rs:first_uncooled_runner_up:send:select_route_pin_only",
        "crates/prefrontal-campaign/src/consult/runtime/seating.rs:select_synthesizer_route:send:select_route",
        "crates/prefrontal-campaign/src/consult/runtime/attempts.rs:prepare_classify_attempt:input:Some(\"prefrontal-core.athena.classifier\".to_string())",
        "crates/prefrontal-campaign/src/consult/runtime/attempts.rs:prepare_classify_attempt:send:select_route",
        "crates/prefrontal-campaign/src/consult/runtime/seating.rs:select_round_zero_panel:send:select_panel",
        "crates/prefrontal-campaign/src/consult/runtime/seating.rs:probe_package_ceiling:send:estimate_panel",
        // A wall roster preflight estimates the panel using the round-zero
        // Athena consumer; it changes the exclusions, not the consumer.
        "crates/prefrontal-campaign/src/spec/runtime/wall_roster.rs:preflight_wall_roster:send:estimate_panel",
        "crates/prefrontal-campaign/src/consult/runtime/seating.rs:enter_fanout_with_panel:send:select_panel",
        "crates/prefrontal-campaign/src/consult/runtime/seating.rs:routed_member_reseat:send:select_legacy_panel",
        "crates/prefrontal-campaign/src/gather_evidence/runtime.rs:prepare_gather_attempt:input:Some(\"prefrontal-core.athena.gather\".to_string())",
        "crates/prefrontal-campaign/src/gather_evidence/runtime.rs:prepare_gather_attempt:send:select_route",
        "crates/prefrontal-campaign/src/gather_evidence/runtime.rs:prepare_merge_gather_attempt:input:Some(\"prefrontal-core.athena.gather\".to_string())",
        "crates/prefrontal-campaign/src/gather_evidence/runtime.rs:prepare_merge_gather_attempt:send:select_route",
        "crates/prefrontal-base/src/llm_runner_consumer/service_items.rs:routing_select_input:input:$stored",
        "crates/prefrontal-core-module/src/manager_runtime.rs:author_wake_plan:oneshot:\"prefrontal-core.wake\"",
        "crates/prefrontal-core-module/src/manager_runtime.rs:author_wake_plan:send:select_route_waiting",
        "crates/prefrontal-core-module/src/manager_runtime.rs:core_oneshot_route_input:input:Some(consumer.to_string())",
        "crates/prefrontal-base/src/routing_cooldown.rs::wire:route.select",
        "crates/prefrontal-base/src/routing_cooldown.rs:pool_call:wire:route.select",
        // A group-less runner's continuation reads its existing account limit
        // with the stored consumer; it does not select a model again.
        "crates/prefrontal-base/src/llm_runner_consumer/continuation_account.rs:revalidate_worker_account:input:routing[\"consumer\"].as_str().map(str::to_owned)",
        // Every launch path uses the public select. Both the trait default and
        // the wire implementation preserve the reporting-pin caller's consumer.
        // Exact pins delegate once with fallback disabled, not to another model.
        "crates/prefrontal-base/src/routing_cooldown.rs:select_pinned_route:send:select_route",
        "crates/prefrontal-base/src/routing_cooldown.rs:select_route_pin_only:send:select_route",
        "crates/prefrontal-base/src/routing_cooldown.rs:select_route_reporting_pin:send:select_route",
        "crates/prefrontal-base/src/routing_cooldown.rs:select_route_reporting_pin:send:select_route",
        // The trait's default for a capacity preference is an ordinary select
        // on the caller's input; the wire client sends the preference itself.
        "crates/prefrontal-base/src/routing_cooldown.rs:select_route_preferred:send:select_route",
        "crates/prefrontal-base/src/routing_cooldown.rs:select_route_waiting:send:select_route",
        "crates/prefrontal-base/src/routing_cooldown.rs:select_legacy_panel:send:select_panel",
        // Lane sessions select under their own consumer and retain it on retry
        // and on the one failover after a runner interruption.
        "crates/prefrontal-base/src/sidekick/lanes/retry.rs:failover_route:send:select_route",
        "crates/prefrontal-base/src/sidekick/lanes/retry.rs:next:send:select_route",
        // The one rerun after the runner stopped a slot for repeating a call.
        "crates/prefrontal-base/src/sidekick/lanes/retry.rs:reroute_tool_loop:send:select_route",
        "crates/prefrontal-core-module/src/sidekick_lanes_runtime.rs:route_input:input:Some(matchlane{Lane::Explore=>\"prefrontal-core.sidekick.explore\",Lane::Map=>\"prefrontal-core.sidekick.map\",Lane::Review=>\"prefrontal-core.sidekick.review\",}.to_string(),)",
        "crates/prefrontal-core-module/src/sidekick_lanes_runtime.rs:route:send:select_route",
        // Reserve a distinct route before stopping an otherwise live silent attempt.
        "crates/prefrontal-core-module/src/sidekick_lanes_runtime/silent_run.rs:reserve_and_move_silent_run:send:select_route",
        "crates/prefrontal-campaign/src/spec/runtime/rounds.rs:spec_evidence_regather_route_input:input:Some(\"prefrontal-core.athena.gather\".to_string())",
        "crates/prefrontal-campaign/src/spec/runtime/rounds.rs:prepare_spec_evidence_regather_attempt:send:select_route",
        "crates/prefrontal-campaign/src/spec/runtime/rounds.rs:spec_refused_reseat_slots:send:select_legacy_panel",
        "crates/prefrontal-campaign/src/spec/runtime/mint.rs:select_spec_mint_only_route:send:select_panel",
        // Spec slice dispatch stores demand only. The worker's launch scope
        // makes the mason selection at the task-lifecycle sites below.
        "crates/prefrontal-base/src/task_lifecycle/service.rs:WorkService::apply_policy_refusal_retry_routing:send:select_route",
        // Mason launch-pin checks and Broca retries use the launch constraints
        // and mason consumer, whether routing chooses freely or honors a pin.
        "crates/prefrontal-base/src/task_lifecycle/service_runner_recovery.rs:WorkService::drive_broca_provider_retry:send:select_route",
        "crates/prefrontal-base/src/task_lifecycle/service_runner_recovery.rs:WorkService::drive_broca_provider_retry:send:select_pinned_route",
        "crates/prefrontal-base/src/task_lifecycle/service.rs:WorkService::complete_mason_launch_pin:send:select_pinned_route",
        "crates/prefrontal-base/src/task_lifecycle/service.rs:WorkService::complete_frozen_launch_decision:send:select_route_pin_only",
        // A follow-up run whose requested service tier changed reselects the same
        // model with the stored routing record's consumer, through routing_select_input.
        "crates/prefrontal-base/src/task_lifecycle/service_launch.rs:WorkService::refresh_mason_service_tier:send:select_pinned_route",
        // Queued launches reselect with their stored consumer through routing_select_input,
        // optionally preferring the model of a slot that a pause or cancel yielded to its owner.
        // A worker whose model is out of quota on every account selects again
        // with the exhausted execution's stored consumer, through routing_select_input.
        "crates/prefrontal-base/src/task_lifecycle/service_prompt_recovery.rs:WorkService::drive_quota_model_move:send:select_route",
        "crates/prefrontal-base/src/task_lifecycle/service_prompts.rs:WorkService::reselect_zombie_follow_up_route:send:select_route_waiting",
        // A host-routed mason launching on Broca selects anew under core's
        // Mason consumer rather than adopting the host's consumer.
        "crates/prefrontal-base/src/task_lifecycle/service_launch.rs:WorkService::route_unpinned_broca_mason:send:select_route",
        "crates/prefrontal-base/src/task_lifecycle/service_prompts.rs:WorkService::switch_launch_route_and_prompt:send:select_route",
        // Panels carry their caller's consumer independently of their class.
        "crates/prefrontal-campaign/src/consult/runtime/seating.rs:round_zero_select_input:input:\"prefrontal-core.athena\".to_string()",
        "crates/prefrontal-campaign/src/consult/runtime/evidence.rs:enforce_include_intake_ceiling:input:\"prefrontal-core.athena\".to_string()",
        "crates/prefrontal-campaign/src/spec/runtime/rounds.rs:spec_refused_reseat_slots:input:\"prefrontal-core.athena\".to_string()",
        // Literal origins include lane matches, consumer assignments and stored
        // launch demand, not only direct single-route request fields.
        "crates/prefrontal-campaign/src/campaign/scaffolding.rs:create_rerouted_sidekick_successor:consumer:prefrontal-core.athena.gather",
        "crates/prefrontal-campaign/src/campaign/scaffolding.rs:create_rerouted_sidekick_successor:consumer:prefrontal-core.lab",
        "crates/prefrontal-campaign/src/consult/runtime/chair_credit.rs:synthesizer_route_input:consumer:prefrontal-core.athena.synthesizer",
        "crates/prefrontal-campaign/src/consult/runtime/seating.rs:first_uncooled_runner_up:consumer:prefrontal-core.athena",
        "crates/prefrontal-campaign/src/consult/runtime/attempts.rs:prepare_classify_attempt:consumer:prefrontal-core.athena.classifier",
        "crates/prefrontal-campaign/src/consult/runtime/seating.rs:round_zero_select_input:consumer:prefrontal-core.athena",
        "crates/prefrontal-campaign/src/consult/runtime/evidence.rs:enforce_include_intake_ceiling:consumer:prefrontal-core.athena",
        "crates/prefrontal-campaign/src/gather_evidence/runtime.rs:prepare_gather_attempt:consumer:prefrontal-core.athena.gather",
        "crates/prefrontal-campaign/src/gather_evidence/runtime.rs:prepare_merge_gather_attempt:consumer:prefrontal-core.athena.gather",
        "crates/prefrontal-core-module/src/manager_runtime.rs:author_wake_plan:consumer:prefrontal-core.wake",
        "crates/prefrontal-core-module/src/scenario_routing.rs:scenario_route_input:consumer:prefrontal-core.scenario",
        "crates/prefrontal-core-module/src/sidekick_lanes_runtime.rs:route_input:consumer:prefrontal-core.sidekick.explore",
        "crates/prefrontal-core-module/src/sidekick_lanes_runtime.rs:route_input:consumer:prefrontal-core.sidekick.map",
        "crates/prefrontal-core-module/src/sidekick_lanes_runtime.rs:route_input:consumer:prefrontal-core.sidekick.review",
        "crates/prefrontal-campaign/src/spec/runtime/rounds.rs:spec_evidence_regather_route_input:consumer:prefrontal-core.athena.gather",
        "crates/prefrontal-campaign/src/spec/runtime/rounds.rs:spec_refused_reseat_slots:consumer:prefrontal-core.athena",
        "crates/prefrontal-campaign/src/spec/runtime/dispatch.rs:route_spec_slice_worker:consumer:prefrontal-core.mason",
        "crates/prefrontal-base/src/task_lifecycle/service_launch.rs:WorkService::route_unpinned_broca_mason:consumer:prefrontal-core.mason",
        "crates/prefrontal-base/src/task_lifecycle/service.rs:WorkService::complete_frozen_launch_decision:consumer:prefrontal-core.mason",
        "crates/prefrontal-base/src/task_lifecycle/service.rs:WorkService::complete_frozen_launch_decision:consumer:prefrontal-core.sidekick",
        "crates/prefrontal-base/src/task_lifecycle/service.rs:WorkService::complete_frozen_launch_decision:consumer:prefrontal-core.athena",
        "crates/prefrontal-base/src/task_lifecycle/service.rs:WorkService::complete_frozen_launch_decision:consumer:prefrontal-core.lab",
        "crates/prefrontal-base/src/task_lifecycle/service.rs:WorkService::complete_frozen_launch_decision:consumer:prefrontal-core.wake",
        "crates/prefrontal-base/src/llm_runner_consumer/service_items.rs:routing_select_input:consumer:prefrontal-core.mason",
        "crates/prefrontal-base/src/llm_runner_consumer/service_items.rs:routing_select_input:consumer:prefrontal-core.sidekick",
        "crates/prefrontal-core-module/src/work_tool_runtime/run.rs:run:consumer:prefrontal-core.mason",
        "crates/prefrontal-base/src/routing_cooldown.rs:model_reasoning_variants:consumer:prefrontal-core.athena",
        "crates/prefrontal-base/src/routing_cooldown.rs:catalog_model_keys:consumer:prefrontal-core.wake",
        "crates/prefrontal-base/src/routing_cooldown.rs:available_models_text:consumer:prefrontal-core.wake",
    ].into_iter().map(|site| {
            let (path, call) = site.split_once(':').expect("routing site has a source path");
            format!("{path}:{}", call.replace(prefrontal_core::LEGACY_MODULE_ID, prefrontal_core::MODULE_ID))
        }).collect();
    expected.sort();
    assert_eq!(
        actual, expected,
        "route.select callers changed; reconcile their consumer role with the constraints table"
    );
}

#[test]
fn report_operation_census_pins_the_remaining_legacy_allowlist() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let mut files = Vec::new();
    for source in [
        "crates/prefrontal-core-module/src",
        "crates/prefrontal-ground/src",
        "crates/prefrontal-base/src",
        "crates/prefrontal-campaign/src",
    ] {
        sources(&root.join(source), &mut files);
    }
    assert!(
        files.len() > 300,
        "operation census must include production sources"
    );
    let mut actual = Vec::new();
    for file in files {
        let syntax = syn::parse_file(&fs::read_to_string(&file).unwrap()).unwrap();
        let mut census = Census {
            operations: true,
            ..Default::default()
        };
        census.visit_file(&syntax);
        let relative = file
            .strip_prefix(&root)
            .unwrap()
            .to_string_lossy()
            .replace(std::path::MAIN_SEPARATOR, "/");
        actual.extend(
            census
                .sites
                .into_iter()
                .map(|site| format!("{relative}:{site}")),
        );
    }
    actual.sort();
    // Internal spend ledgers share record_usage's spelling and are intentionally
    // counted: a new routing sender cannot hide behind a differently named receiver.
    let mut expected: Vec<String> = [
        // Only stored core-owned admissions use these pool lifecycle senders.
        "crates/prefrontal-base/src/llm_runner_consumer/mod.rs:lease_pool_key:operation:pool_acquire",
        "crates/prefrontal-base/src/task_lifecycle/service.rs:WorkService::renew_pool_lease:operation:pool_renew",
        "crates/prefrontal-base/src/task_lifecycle/service.rs:WorkService::release_pool_session:operation:pool_release",
        "crates/prefrontal-base/src/task_lifecycle/service.rs:WorkService::wall_pool_key_for_run_error:operation:pool_wall",
        "crates/prefrontal-base/src/routing_cooldown.rs:pool_acquire:wire:route.pool_acquire",
        "crates/prefrontal-base/src/routing_cooldown.rs:pool_renew:wire:route.pool_renew",
        "crates/prefrontal-base/src/routing_cooldown.rs:pool_release:wire:route.pool_release",
        "crates/prefrontal-base/src/routing_cooldown.rs:pool_wall:wire:route.pool_wall",
        // The only routing usage sender is generation timing, guarded by speed_sample.
        "crates/prefrontal-base/src/llm_runner_consumer/routing_usage.rs:report_broca_generation_sample:operation:record_usage",
        // Provider-wide, capacity-wide, long-lived, unbound and runner-owned local cooldowns.
        "crates/prefrontal-campaign/src/consult/runtime/recovery.rs:record_consult_cooldown_signal:operation:record_cooldown",
        "crates/prefrontal-base/src/llm_runner_consumer/quota.rs:record_short_call_terminal_wall:operation:record_cooldown",
        "crates/prefrontal-base/src/task_lifecycle/service_prompt_recovery.rs:WorkService::record_broca_billing_wall:operation:record_cooldown",
        "crates/prefrontal-base/src/task_lifecycle/service_session_recovery.rs:WorkService::record_capacity_route_cooldown:operation:record_cooldown",
        "crates/prefrontal-base/src/task_lifecycle/service_session_events.rs:WorkService::record_rate_limit_signal_for_task_with_recorder:operation:record_cooldown",
        "crates/prefrontal-base/src/worker_liveness/service_watch.rs:WorkService::record_silent_hang_cooldown_for_task_with_recorder:operation:record_cooldown",
        // Unregistered decisions retain their recorded protocol; registered decisions
        // use these branches only for the explicit quota/reset/credential evidence cases.
        "crates/prefrontal-campaign/src/consult/runtime/recovery.rs:report_consult_route_outcomes:operation:set_decision_outcome",
        "crates/prefrontal-campaign/src/consult/runtime/recovery.rs:report_consult_route_outcomes:operation:set_decision_outcome_with_provider",
        "crates/prefrontal-campaign/src/consult/runtime/recovery.rs:report_consult_route_outcomes:operation:set_seat_decision_outcome_with_provider",
        "crates/prefrontal-core-module/src/manager_runtime.rs:author_wake_plan:operation:set_decision_outcome",
        "crates/prefrontal-core-module/src/sidekick_lanes_runtime.rs:route:operation:set_decision_outcome",
        "crates/prefrontal-core-module/src/sidekick_lanes_runtime.rs:route:operation:set_decision_outcome",
        "crates/prefrontal-core-module/src/sidekick_lanes_runtime.rs:settle_route:operation:set_decision_outcome",
        "crates/prefrontal-core-module/src/sidekick_lanes_runtime.rs:settle_route:operation:set_decision_outcome_with_provider",
        "crates/prefrontal-base/src/task_lifecycle/service_completion.rs:WorkService::finalize_terminal_durable_at_row_version:operation:set_decision_outcome",
        "crates/prefrontal-base/src/task_lifecycle/service_completion.rs:WorkService::finalize_terminal_durable_at_row_version:operation:set_decision_outcome_with_provider",
        "crates/prefrontal-base/src/task_lifecycle/service_prompt_recovery.rs:WorkService::handle_broca_quota_exhaustion_inner:operation:set_decision_outcome",
        "crates/prefrontal-base/src/task_lifecycle/service_prompt_recovery.rs:WorkService::handle_broca_quota_exhaustion_inner:operation:set_decision_outcome_with_provider",
        "crates/prefrontal-base/src/task_lifecycle/service.rs:WorkService::report_credential_refusal:operation:set_decision_outcome_with_provider",
        "crates/prefrontal-base/src/task_lifecycle/service.rs:WorkService::report_credential_refusal:operation:set_decision_outcome_with_provider",
        "crates/prefrontal-base/src/task_lifecycle/service_prompts.rs:WorkService::switch_launch_route_and_prompt:operation:set_decision_outcome",
        // Shared wire constants, fallback adapters and the durable report boundary.
        "crates/prefrontal-base/src/routing_cooldown.rs::wire:route.record_cooldown",
        "crates/prefrontal-base/src/routing_cooldown.rs::wire:route.record_usage",
        "crates/prefrontal-base/src/routing_cooldown.rs::wire:route.set_decision_outcome",
        "crates/prefrontal-base/src/routing_cooldown.rs:cancel_route_decision:operation:set_decision_outcome",
        "crates/prefrontal-base/src/routing_cooldown.rs:cancel_selection:operation:report",
        "crates/prefrontal-base/src/routing_cooldown.rs:set_decision_outcome_with_provider:operation:set_decision_outcome",
        "crates/prefrontal-base/src/routing_cooldown.rs:set_seat_decision_outcome_with_provider:operation:set_decision_outcome_with_provider",
        "crates/prefrontal-base/src/routing_report.rs:sweep:operation:report",
        // Non-routing counters and traces share the method names; keeping them in
        // the census prevents a new sender bypassing the inventory by changing receiver.
        "crates/prefrontal-ground/src/runtime_lag.rs:report_outbound_call:operation:report",
        "crates/prefrontal-ground/src/runtime_lag.rs:start_with_reporter:operation:report",
        "crates/prefrontal-core-module/src/sidekick_lanes_runtime.rs:trace_lanes:operation:report",
        "crates/prefrontal-core-module/src/sidekick_module_call.rs:serve_module_sidekick:operation:report",
        "crates/prefrontal-base/src/worktree_runtime/janitor/artifact_pass.rs:run_pass:operation:report",
        "crates/prefrontal-base/src/subscription_hub/mod.rs:ingest_subscription_control_at:operation:record_usage",
    ].into_iter().map(str::to_owned).collect();
    expected.sort();
    assert_eq!(
        actual, expected,
        "reconcile every remaining legacy report/evidence/timing call site"
    );
}
