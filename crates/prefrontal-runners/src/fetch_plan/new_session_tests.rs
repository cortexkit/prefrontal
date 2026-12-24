use std::{collections::BTreeMap, path::Path, sync::Arc};

use prefrontal_core_store::runner_head_typed::ProviderAbsence;
use serde_json::json;

use super::*;
use crate::fetch_plan::{
    plan::{build_plan, FetchPlan, PlanItem, RunnerCapabilities, StepHooks, CORE_PROVIDER},
    preflight::ManifestCache,
    production::{compose_session_with_worker_params_until, launch_preflight_deadline},
    provider::ProviderObservation,
    required::RequiredCapabilities,
    step_transform::STEP_TRANSFORM_PROVIDES,
};
use crate::persona::revision::CatalogRevisionCapabilities;
use crate::runner_head::PROVIDER_LATE;

/// The repository provider, which every plan needs.
const REPOSITORY: &str = "aft";
/// A persona's name for a capability that names no module, and its tool tag.
const SEARCH: (&str, &str) = ("cap/web.search@1", "cap-web-search/v1");

type Reply<'a> = std::pin::Pin<Box<dyn Future<Output = Result<Value, PreflightError>> + Send + 'a>>;

#[derive(Clone, Copy)]
enum When {
    /// Requests are answered from this second on; earlier ones hang until then.
    From(u64),
    /// Describes itself at once, but answers no catalog request.
    OnlyDescribes,
    /// Says what it serves at once, but not what its hooks are.
    NoHooks,
    Refuses,
    Never,
}

struct Providers {
    started: Instant,
    modules: Vec<(&'static str, When, &'static [&'static str])>,
    asked: Mutex<Vec<(String, &'static str, u64)>>,
}

impl Providers {
    async fn answer(&self, module: &str, stage: &'static str) -> Result<Value, PreflightError> {
        let at = self.started.elapsed().as_secs();
        self.asked.lock().unwrap().push((module.into(), stage, at));
        let (_, when, tags) = self
            .modules
            .iter()
            .find(|(name, _, _)| *name == module)
            .unwrap_or_else(|| panic!("{module} isn't a tool provider"));
        match (when, stage) {
            (When::Refuses, _) => {
                return Err(PreflightError::Refused {
                    module: module.into(),
                    code: "module_warming".into(),
                    message: "still starting".into(),
                    temporary: None,
                })
            }
            (When::Never, _)
            | (When::OnlyDescribes, CATALOG)
            | (When::NoHooks, TRANSFORM_DECLARE) => std::future::pending().await,
            (When::From(second), _) => {
                tokio::time::sleep_until(self.started + Duration::from_secs(*second)).await
            }
            _ => (),
        }
        Ok(match stage {
            DESCRIBE => json!({"implementation_version":"test","majors":[{
                "version":"tool-provider/v1","stability":"alpha","ops":[DESCRIBE, CATALOG]}]}),
            CATALOG => json!({"tools": tags.iter().map(|tag| json!({
                "name": format!("{module}_tool"), "capabilities": [tag],
            })).collect::<Vec<_>>()}),
            _ => json!({"subscriptions":[{"hook":"pre_user","ops":["prepend"],
                "on_unavailable":"pass","budget_ms":900}]}),
        })
    }
}

impl PreflightPort for Providers {
    fn catalog<'a>(&'a self, module: &'a str, _: &'a Path, _: Value) -> Reply<'a> {
        Box::pin(self.answer(module, CATALOG))
    }

    fn describe<'a>(&'a self, module: &'a str, _: &'a Path) -> Reply<'a> {
        Box::pin(self.answer(module, DESCRIBE))
    }

    fn transform_declare<'a>(&'a self, module: &'a str, _: &'a Path, _: &'a str) -> Reply<'a> {
        Box::pin(self.answer(module, TRANSFORM_DECLARE))
    }
}

type Listed = (&'static str, When, &'static [&'static str]);

/// The start of one session against modules that answer at different times.
struct Start {
    preflighter: Preflighter<Providers>,
    modules: Vec<Value>,
    capabilities: RunnerCapabilities,
    started: Instant,
}

type Outcome = Result<(FetchPlan, BTreeMap<String, ProviderAbsence>), ErrorBody>;

impl Start {
    fn new(modules: &[Listed]) -> Self {
        let started = Instant::now();
        let listed = modules
            .iter()
            .map(|(module, _, _)| {
                json!({"module_id":module,"ready":true,"capabilities":{"provides":["tool-provider/v1"]}})
            })
            .collect();
        let mut preflighter = Preflighter::new(
            Arc::new(ManifestCache::new()),
            Providers {
                started,
                modules: modules.to_vec(),
                asked: Mutex::default(),
            },
            "machine",
        )
        .with_hook_policy(crate::fetch_plan::module_hooks::HookPolicy::everyone())
        .with_required_fetches(true);
        preflighter.persona_capabilities = Some(CatalogRevisionCapabilities::new(
            vec![],
            // Every other provider's tools are in the plan when it answers.
            vec!["cap/spare.tool@1".into()],
        ));
        Self {
            preflighter,
            modules: listed,
            capabilities: RunnerCapabilities::default(),
            started,
        }
    }

    fn requiring_search(mut self) -> Self {
        self.preflighter.persona_capabilities = Some(CatalogRevisionCapabilities::new(
            vec![SEARCH.0.into()],
            vec![],
        ));
        self
    }

    fn providing(mut self, module: &str, capability: &str) -> Self {
        let entry = self
            .modules
            .iter_mut()
            .find(|entry| entry["module_id"] == module)
            .unwrap();
        let provides = entry["capabilities"]["provides"].as_array_mut().unwrap();
        provides.push(json!(capability));
        self
    }

    async fn once(&self, deadline: Instant) -> Result<FetchPlan, ErrorBody> {
        let composed = compose_session_with_worker_params_until(
            "runner",
            &self.preflighter,
            &self.modules,
            Path::new("/project"),
            SessionKind::Head,
            PlanItem::new(CORE_PROVIDER, "head", json!({})),
            self.capabilities,
            false,
            None,
            false,
            None,
            deadline,
        )
        .await;
        let spec = self.preflighter.finish_head_plan(composed)?;
        Ok(build_plan(&spec).unwrap())
    }

    /// The outcome and the second at which it came.
    async fn run(&self) -> (Outcome, u64) {
        let deadline = launch_preflight_deadline();
        let outcome = compose(
            &self.preflighter,
            "agent_new",
            &self.modules,
            Path::new("/project"),
            false,
            deadline,
            || self.once(deadline),
        )
        .await;
        (outcome, self.started.elapsed().as_secs())
    }

    fn asked(&self, module: &str) -> Vec<(&'static str, u64)> {
        let asked = self.preflighter.port_for_tests().asked.lock().unwrap();
        let of_module = asked.iter().filter(|(name, _, _)| name == module);
        of_module.map(|(_, stage, at)| (*stage, *at)).collect()
    }
}

const SPARE: &[&str] = &["cap-spare-tool/v1"];
const READS: Listed = (REPOSITORY, When::From(0), &[REPOSITORY_READ]);

fn has_tool(plan: &FetchPlan, module: &str) -> bool {
    plan.tool_names.contains(&format!("{module}_tool"))
}

/// The request that each left-out provider didn't serve.
fn rows(absences: &BTreeMap<String, ProviderAbsence>) -> Vec<(&str, &str)> {
    absences
        .iter()
        .map(|(module, row)| {
            assert!(row.is_left_out() && row.absent_since_ms.is_some());
            let diagnostics = row.diagnostics.as_ref().unwrap();
            assert!(!diagnostics.reason.is_empty());
            (module.as_str(), diagnostics.stage.as_str())
        })
        .collect()
}

#[tokio::test(start_paused = true)]
async fn a_session_starts_after_thirty_seconds_without_a_silent_module_it_doesnt_need() {
    for (when, stage) in [(When::Never, DESCRIBE), (When::OnlyDescribes, CATALOG)] {
        let (outcome, second) = Start::new(&[READS, ("spare", when, SPARE)]).run().await;
        let (plan, absences) = outcome.unwrap();
        assert_eq!(second, 30);
        assert!(has_tool(&plan, REPOSITORY));
        assert!(!plan.value.to_string().contains("spare"));
        assert_eq!(rows(&absences), [("spare", stage)]);
    }
}

#[tokio::test(start_paused = true)]
async fn a_refusal_is_an_answer_and_leaves_the_module_out_at_once() {
    let (outcome, second) = Start::new(&[READS, ("spare", When::Refuses, SPARE)])
        .run()
        .await;
    let (plan, absences) = outcome.unwrap();
    assert_eq!(second, 0);
    assert!(!plan.value.to_string().contains("spare"));
    assert_eq!(rows(&absences), [("spare", DESCRIBE)]);
    assert!(absences["spare"]
        .diagnostics
        .as_ref()
        .unwrap()
        .reason
        .contains("module_warming"));
}

#[tokio::test(start_paused = true)]
async fn a_session_that_misses_a_capability_waits_and_then_names_the_first_silent_module() {
    let start = Start::new(&[
        READS,
        ("zeta", When::Never, &[SEARCH.1]),
        ("spare", When::Never, SPARE),
    ])
    .requiring_search();
    let (outcome, second) = start.run().await;
    let error = outcome.unwrap_err();
    assert_eq!(second, 75);
    assert_eq!(error.code, PROVIDER_LATE);
    assert_eq!(error.detail.unwrap()["provider"], "spare");

    // No module that could still answer serves it, so there is nothing to wait for.
    let start = Start::new(&[READS, ("spare", When::From(3), SPARE)]).requiring_search();
    let (outcome, second) = start.run().await;
    assert_eq!(outcome.unwrap_err().code, UNSERVED_CODE);
    assert_eq!(second, 3);
}

#[tokio::test(start_paused = true)]
async fn a_session_starts_in_the_moment_its_last_need_is_covered() {
    let start = Start::new(&[
        READS,
        ("search", When::From(40), &[SEARCH.1]),
        ("spare", When::Never, SPARE),
    ])
    .requiring_search();
    let (outcome, second) = start.run().await;
    let (plan, absences) = outcome.unwrap();
    assert_eq!(second, 40);
    assert!(has_tool(&plan, "search"));
    assert_eq!(rows(&absences), [("spare", DESCRIBE)]);

    // An answer that doesn't cover it doesn't start the session.
    let start = Start::new(&[
        READS,
        ("search", When::Never, &[SEARCH.1]),
        ("spare", When::From(40), SPARE),
    ])
    .requiring_search();
    let (outcome, second) = start.run().await;
    let error = outcome.unwrap_err();
    assert_eq!((error.code.as_str(), second), (PROVIDER_LATE, 75));
    assert_eq!(error.detail.unwrap()["provider"], "search");
}

#[tokio::test(start_paused = true)]
async fn a_slow_module_that_nobody_needs_is_still_in_the_first_plan() {
    let (outcome, second) = Start::new(&[READS, ("spare", When::From(19), SPARE)])
        .run()
        .await;
    let (plan, absences) = outcome.unwrap();
    assert_eq!(second, 19);
    assert!(has_tool(&plan, "spare"));
    assert!(absences.is_empty());
}

#[tokio::test(start_paused = true)]
async fn silent_modules_are_waited_for_together_and_dont_delay_another_ones_answer() {
    let start = Start::new(&[
        ("a-silent", When::Never, SPARE),
        ("b-silent", When::Never, SPARE),
        READS,
        ("last", When::From(0), SPARE),
    ]);
    let (outcome, second) = start.run().await;
    let (plan, absences) = outcome.unwrap();
    assert_eq!(second, 30);
    assert_eq!(
        rows(&absences),
        [("a-silent", DESCRIBE), ("b-silent", DESCRIBE)]
    );
    assert!(has_tool(&plan, "last"));
    assert_eq!(start.asked("last")[..2], [(DESCRIBE, 0), (CATALOG, 0)]);
    for silent in ["a-silent", "b-silent"] {
        let asked = start.asked(silent);
        assert_eq!(asked[0], (DESCRIBE, 0));
        assert!(asked
            .iter()
            .all(|(stage, at)| *stage == DESCRIBE && *at < 30));
    }
}

#[tokio::test(start_paused = true)]
async fn the_plan_doesnt_depend_on_the_order_of_the_answers() {
    let mut plans = Vec::new();
    for [aft, search, spare] in [[0, 1, 2], [2, 1, 0], [1, 2, 0]] {
        let mut start = Start::new(&[
            ("spare", When::From(spare), SPARE),
            ("search", When::From(search), &[SEARCH.1]),
            (REPOSITORY, When::From(aft), &[REPOSITORY_READ]),
        ]);
        start.preflighter.persona_capabilities = Some(CatalogRevisionCapabilities::new(
            vec![SEARCH.0.into()],
            vec!["cap/spare.tool@1".into()],
        ));
        let (outcome, second) = start.run().await;
        assert_eq!(second, 2);
        let (plan, absences) = outcome.unwrap();
        assert!(absences.is_empty());
        plans.push(plan);
    }
    assert!(has_tool(&plans[0], "search") && has_tool(&plans[0], "spare"));
    assert_eq!(plans[0], plans[1]);
    assert_eq!(plans[0], plans[2]);
}

/// Its chat can't get compaction later, so a session never starts without the
/// context provider.
#[tokio::test(start_paused = true)]
async fn a_session_waits_for_its_context_provider() {
    let compacts = cortexkit_role_compaction::COMPACTION_PROVIDES;
    for (when, expected) in [(When::Never, None), (When::From(40), Some(40))] {
        let start = Start::new(&[
            ("a-silent", When::Never, SPARE),
            READS,
            ("context", when, &["memory/v1"]),
        ])
        .providing("context", compacts);
        let (outcome, second) = start.run().await;
        let Some(expected) = expected else {
            let error = outcome.unwrap_err();
            assert_eq!((error.code.as_str(), second), (PROVIDER_LATE, 75));
            assert_eq!(error.detail.unwrap()["provider"], "context");
            continue;
        };
        let (plan, absences) = outcome.unwrap();
        assert_eq!(second, expected);
        assert!(has_tool(&plan, "context"));
        assert_eq!(rows(&absences), [("a-silent", DESCRIBE)]);
    }
}

#[tokio::test(start_paused = true)]
async fn required_hooks_are_waited_for_and_those_of_a_left_out_module_are_not_planned() {
    let start = |when, tag: Option<&str>| {
        let mut start = Start::new(&[READS, ("rules", when, SPARE)])
            .providing("rules", STEP_TRANSFORM_PROVIDES)
            .providing("rules", "command-check/v1");
        start.capabilities.step_hooks = StepHooks::ALL;
        start.preflighter.required_capabilities = RequiredCapabilities {
            tags: tag.map(str::to_owned).into_iter().collect(),
            wait: true,
            ..Default::default()
        };
        start
    };
    let (outcome, _) = start(When::From(0), None).run().await;
    let (plan, _) = outcome.unwrap();
    assert_eq!(plan.value["step_transform_items"][0]["provider"], "rules");

    // The hooks that the module just declared aren't used once it is left out.
    let left_out = start(When::Never, None);
    let (outcome, second) = left_out.run().await;
    let (plan, absences) = outcome.unwrap();
    assert_eq!(second, 30);
    assert_eq!(plan.value["step_transform_items"], json!([]));
    assert_eq!(rows(&absences), [("rules", DESCRIBE)]);
    assert!(left_out
        .asked("rules")
        .iter()
        .all(|(stage, _)| *stage == DESCRIBE));

    crate::fetch_plan::step_transform::forget_declarations();
    let (outcome, second) = start(When::NoHooks, Some("rules:command_check/v1"))
        .run()
        .await;
    let error = outcome.unwrap_err();
    assert_eq!((error.code.as_str(), second), (UNSERVED_CODE, 75));
    let detail = error.detail.unwrap();
    assert_eq!(detail["module"], "rules");
    assert_eq!(detail["reason"], "not_answering");
}

/// A move needs every provider's answer, and a refresh goes on at once.
#[tokio::test(start_paused = true)]
async fn other_compositions_keep_their_own_rules() {
    let moving = Start::new(&[READS, ("spare", When::Never, SPARE)]);
    let error = moving.once(launch_preflight_deadline()).await.unwrap_err();
    assert_eq!(moving.started.elapsed().as_secs(), 75);
    assert_eq!(error.code, PROVIDER_LATE);
    assert_eq!(error.detail.unwrap()["provider"], "spare");

    let mut refreshed = Start::new(&[READS, ("spare", When::Never, SPARE)]);
    refreshed.preflighter = refreshed.preflighter.with_required_fetches(false);
    let plan = refreshed.once(launch_preflight_deadline()).await.unwrap();
    assert!(refreshed.started.elapsed() < PATIENCE);
    assert!(plan.left_out_providers.is_none());
    assert!(matches!(
        plan.provider_observations["spare"],
        ProviderObservation::Unavailable { .. }
    ));
}
