//! What happens to the plan of a running Fonso when a module that the person
//! allowed crashes, is stopped or comes back.

use super::*;
use crate::catalog_follower::RawCatalog;
use crate::fetch_plan::{
    module_hooks::HookPolicy,
    plan::{build_plan, PlanSpec, RunnerCapabilities, SessionKind, StepHooks},
    preflight::{ManifestCache, PreflightError, PreflightPort, Preflighter},
    production::{add_allowed_modules, ComposeError},
};
use prefrontal_core_store::module_hook_permission::ModuleHookPermission;
use std::path::Path;

const GUARD: &str = "key-guard";
const TAG: &str = "key-guard:mask_keys/v1";
const HOOKS: &str = r#"[{"hook":"pre_user","on_unavailable":"refuse","ops":["replace"]}]"#;

type Reply<'a> =
    std::pin::Pin<Box<dyn std::future::Future<Output = Result<Value, PreflightError>> + Send + 'a>>;

#[derive(Clone)]
struct Module(Arc<Mutex<bool>>, Arc<Mutex<Option<Value>>>);

impl PreflightPort for Module {
    fn catalog<'a>(&'a self, _: &'a str, _: &'a Path, _: Value) -> Reply<'a> {
        unreachable!("the plan has no tools")
    }
    fn describe<'a>(&'a self, _: &'a str, _: &'a Path) -> Reply<'a> {
        unreachable!("the plan has no tools")
    }
    fn transform_declare<'a>(&'a self, module: &'a str, _: &'a Path, _: &'a str) -> Reply<'a> {
        let answers = *self.0.lock().unwrap();
        let instead = self.1.lock().unwrap().clone();
        Box::pin(async move {
            if let Some(instead) = instead.filter(|_| answers) {
                return Ok(instead);
            }
            if answers {
                return Ok(
                    json!({"subscriptions":[{"hook":"pre_user","ops":["replace"],
                    "on_unavailable":"refuse","budget_ms":500}]}),
                );
            }
            Err(PreflightError::Transport {
                module: module.into(),
                stage: "transform.declare",
                code: "preflight_unavailable".into(),
                message: "route closed".into(),
            })
        })
    }
}

/// Composes with the real rules for modules' hooks, from the saved answers and
/// a list of modules that the test changes.
struct HookBackend {
    fixture: Backend,
    runner: ChatPlanRunner,
    listed: Mutex<Vec<Value>>,
    module: Module,
    persona_needs_it: bool,
}

impl HookBackend {
    fn catalog(&self) -> RawCatalog {
        RawCatalog {
            modules: self.listed.lock().unwrap().clone(),
            complete: Some(true),
        }
    }

    fn list(&self, state: Option<&str>) {
        *self.module.0.lock().unwrap() = state == Some("running");
        *self.listed.lock().unwrap() = state
            .map(|state| {
                let mut entry = json!({"module_id":GUARD,"state":state,
                    "configured_enabled":state != "disabled",
                    "capabilities":{"provides":["step-transform-provider/v2","mask-keys/v1"]},
                    "hooks":serde_json::from_str::<Value>(HOOKS).unwrap()});
                if state == "running" {
                    entry["nonce_verified"] = json!(true);
                }
                entry
            })
            .into_iter()
            .collect();
    }
}

#[async_trait]
impl RunnerHeadStartBackend for HookBackend {
    async fn target(&self, request: &AdoptRequest) -> Result<RunnerHeadPlanTarget, ErrorBody> {
        let mut target = self.fixture.target(request).await?;
        target.port = Box::new(self.runner.clone());
        Ok(target)
    }

    async fn compose(
        &self,
        _: &AdoptRequest,
        _: &RunnerHeadPlanTarget,
        _: bool,
    ) -> Result<FetchPlan, ErrorBody> {
        let saved = self.fixture.store.module_hook_permissions().unwrap();
        let policy = Arc::new(HookPolicy::new(saved, &self.catalog()));
        let preflighter = Preflighter::new(
            Arc::new(ManifestCache::new()),
            self.module.clone(),
            "machine",
        )
        .with_hook_policy(policy);
        let mut running = self.listed.lock().unwrap().clone();
        running.retain(|entry| entry["state"] == "running");
        let mut spec = PlanSpec {
            runner_capabilities: RunnerCapabilities {
                step_hooks: StepHooks::ALL,
                declares_pre_user_replace: true,
                declares_hook_structured: true,
                ..Default::default()
            },
            ..Default::default()
        };
        add_allowed_modules(
            &preflighter,
            &running,
            Path::new("/project"),
            SessionKind::Head,
            &mut spec,
            false,
            Instant::now() + Duration::from_secs(5),
        )
        .await
        .map_err(|error| match error {
            ComposeError::RequiredCapabilityUnserved(unserved) => unserved.refusal(),
            error => panic!("{error}"),
        })?;
        if self.persona_needs_it {
            let policy = spec.module_hooks.policy.clone().unwrap_or_default();
            spec.module_hooks.missing = policy.missing_permission(&running, TAG);
        }
        build_plan(&spec).map_err(|error| ErrorBody::new(error.code(), error.to_string()))
    }

    async fn sync_binding(&self) -> Result<(), ErrorBody> {
        unreachable!()
    }
    async fn register(&self, _: &RunnerHeadBinding) {
        unreachable!()
    }
}

struct Chat {
    manager: ManagerRuntime,
    backend: HookBackend,
    heads: BTreeSet<String>,
    effect: std::cell::RefCell<BTreeMap<String, Value>>,
    _dir: ScratchDir,
}

impl Chat {
    fn new() -> Self {
        let (manager, fixture, heads, dir) = fixture();
        fixture
            .store
            .save_module_hook_card(GUARD, "el_1", HOOKS)
            .unwrap();
        fixture
            .store
            .answer_module_hook_card(GUARD, "el_1", true, 10)
            .unwrap();
        Self {
            manager,
            backend: HookBackend {
                fixture,
                runner: ChatPlanRunner::default(),
                listed: Mutex::default(),
                module: Module(Arc::default(), Arc::default()),
                persona_needs_it: false,
            },
            heads: heads.into_iter().collect(),
            effect: Default::default(),
            _dir: dir,
        }
    }

    /// The service lists the module in this state. Refresh the Fonsos exactly
    /// when the watcher would, and answer how it went.
    async fn module(&self, state: Option<&str>) -> Option<Passes> {
        self.backend.list(state);
        let saved: Vec<ModuleHookPermission> =
            self.manager.store.module_hook_permissions().unwrap();
        let policy = HookPolicy::new(saved, &self.backend.catalog());
        let before = self.effect.borrow().clone();
        let effect = policy.effect(&before);
        if effect == before {
            return None;
        }
        *self.effect.borrow_mut() = effect;
        Some(self.refresh().await)
    }

    /// Any refresh of all Fonsos, whatever caused it.
    async fn refresh(&self) -> Passes {
        let (_snapshots, updates) = watch::channel(None);
        let batch = reactive::Batch {
            heads: self.heads.clone(),
            ..Default::default()
        };
        self.manager
            .refresh_runner_heads(
                batch,
                &mut HeadPlans::default(),
                &mut Compositions::new(updates),
                &self.backend,
            )
            .await
    }

    /// Whether every running Fonso's plan has the module's hooks.
    fn hooked(&self) -> bool {
        let hooked: BTreeSet<bool> = self
            .heads
            .iter()
            .map(|agent| {
                let binding = self.manager.store.runner_head_binding(agent).unwrap();
                let plan = binding.unwrap().plan;
                // The plan that a Fonso starts with here has no such list.
                let items = plan["step_transform_items"].as_array().cloned();
                let items = items.unwrap_or_default();
                let granted = plan.get("user_grants").is_some();
                assert_eq!(!items.is_empty(), granted, "{plan}");
                items.iter().any(|item| item["provider"] == GUARD)
            })
            .collect();
        assert_eq!(hooked.len(), 1, "one Fonso differs from the others");
        hooked.contains(&true)
    }

    fn sent(&self) -> usize {
        self.backend.runner.0.lock().unwrap().len()
    }
}

#[tokio::test]
async fn a_crashed_module_stays_in_the_plans_however_long_it_is_away() {
    let chat = Chat::new();
    chat.module(Some("running")).await.unwrap();
    assert!(chat.hooked());
    let sent = chat.sent();
    for state in ["restarting", "failed"] {
        assert_eq!(chat.module(Some(state)).await, None);
    }
    // Long after any grace for a silent module, something else refreshes.
    for _ in 0..3 {
        let passes = chat.refresh().await;
        assert_eq!(passes.unreachable, chat.heads, "tried again until it runs");
        assert!(chat.hooked());
    }
    assert_eq!(chat.module(Some("running")).await, None);
    assert!(chat.refresh().await.unreachable.is_empty());
    assert!(chat.hooked());
    assert_eq!(chat.sent(), sent, "no plan changed");
}

#[tokio::test]
async fn a_stopped_or_removed_module_leaves_the_plans_and_returns_by_itself() {
    for gone in [Some("disabled"), None] {
        let chat = Chat::new();
        chat.module(Some("running")).await.unwrap();
        assert!(chat.hooked());
        let passes = chat.module(gone).await.expect("the plans change");
        assert!(passes.unreachable.is_empty());
        assert!(!chat.hooked());
        // It is started again. Until it runs there is nothing to compose.
        assert_eq!(chat.module(Some("starting")).await, None);
        let passes = chat.module(Some("running")).await;
        assert_eq!(passes.expect("the plans change").refreshed, chat.heads);
        assert!(chat.hooked());
    }
}

#[tokio::test]
async fn a_module_that_runs_but_does_not_answer_yet_is_asked_again() {
    let chat = Chat::new();
    chat.module(None).await.unwrap();
    chat.backend.list(Some("running"));
    *chat.backend.module.0.lock().unwrap() = false;
    let passes = chat.refresh().await;
    assert_eq!(passes.unreachable, chat.heads);
    assert!(!chat.hooked());
    *chat.backend.module.0.lock().unwrap() = true;
    chat.refresh().await;
    assert!(chat.hooked());
}

/// The person allows the module while its running version answers nonsense. The
/// Fonsos keep the plan they have. The next version offers the same hooks, so
/// only its entry in the service's list tells that they can have it now.
#[tokio::test(start_paused = true)]
async fn a_fixed_module_comes_into_the_plans_of_the_fonsos_that_lack_it() {
    use crate::module_permissions::{pass, State};
    use crate::runner_head_runtime::Returns;

    let chat = Chat::new();
    let (state, mut returns) = (State::default(), Returns::default());
    let mut process = async |spawn: u64| {
        chat.backend.list(Some("running"));
        chat.backend.listed.lock().unwrap()[0]["spawn"] = json!(spawn);
        crate::fetch_plan::module_hooks::policy::list_for_tests(
            chat.manager.connection_file(),
            chat.backend.catalog(),
        );
        pass(&chat.manager, &state, "example-mac", &mut returns)
            .await
            .unwrap();
        chat.manager.take_runner_head_recompose_requests_for_test()
    };
    *chat.backend.module.1.lock().unwrap() = Some(json!({"hooks":[]}));
    assert_eq!(process(1).await, chat.heads, "it was just allowed");
    let passes = chat.refresh().await;
    assert!(passes.unreachable.is_empty(), "nobody asks it again");
    assert!(!chat.hooked());
    assert!(process(1).await.is_empty(), "nothing changed");

    // It restarts, still broken: asked once, and refused again.
    assert_eq!(process(2).await, chat.heads);
    chat.refresh().await;
    assert!(!chat.hooked());
    assert!(process(2).await.is_empty());

    // The next version comes at once, so its turn is a little later.
    *chat.backend.module.1.lock().unwrap() = None;
    assert!(process(3).await.is_empty());
    tokio::time::advance(Duration::from_secs(15)).await;
    assert_eq!(process(3).await, chat.heads);
    assert_eq!(chat.refresh().await.refreshed, chat.heads);
    assert!(chat.hooked());

    // Every plan has its hooks now, so its restarts concern nobody here.
    tokio::time::advance(Duration::from_secs(600)).await;
    assert!(process(4).await.is_empty());
}

/// An update breaks the list in the module's manifest, and the next one mends
/// it. The Fonsos that have the module keep their plans. Those that lack it get
/// it from the readable list alone, without a new session or a message.
#[tokio::test(start_paused = true)]
async fn a_list_that_can_be_read_again_brings_the_module_into_the_plans() {
    use crate::module_permissions::{pass, State};
    use crate::runner_head_runtime::Returns;

    for had_it in [true, false] {
        let chat = Chat::new();
        let (state, mut returns) = (State::default(), Returns::default());
        let mut process = async |spawn: u64, readable: bool| {
            chat.backend.list(Some("running"));
            {
                let mut listed = chat.backend.listed.lock().unwrap();
                listed[0]["spawn"] = json!(spawn);
                if !readable {
                    listed[0]["hooks"] = json!({"malformed":"hooks[0].ops is missing"});
                }
            }
            crate::fetch_plan::module_hooks::policy::list_for_tests(
                chat.manager.connection_file(),
                chat.backend.catalog(),
            );
            pass(&chat.manager, &state, "example-mac", &mut returns)
                .await
                .unwrap();
            chat.manager.take_runner_head_recompose_requests_for_test()
        };
        if had_it {
            assert_eq!(process(1, true).await, chat.heads);
            chat.refresh().await;
        }
        assert_eq!(chat.hooked(), had_it);
        let sent = chat.sent();

        assert_eq!(process(2, false).await, chat.heads);
        let passes = chat.refresh().await;
        assert!(passes.unreachable.is_empty(), "asking again can't help");
        assert_eq!(chat.hooked(), had_it, "they keep the plan they have");
        assert_eq!(chat.sent(), sent);
        assert!(process(2, false).await.is_empty(), "nothing changed");

        assert_eq!(process(3, true).await, chat.heads);
        assert_eq!(chat.refresh().await.refreshed, chat.heads);
        assert!(chat.hooked());
    }
}

#[tokio::test]
async fn a_removed_yes_leaves_the_plans_at_once() {
    let chat = Chat::new();
    chat.module(Some("running")).await.unwrap();
    assert!(chat.hooked());
    assert!(chat
        .manager
        .store
        .remove_module_hook_yes(GUARD, Some(HOOKS), 20)
        .unwrap());
    chat.module(Some("running"))
        .await
        .expect("the plans change");
    assert!(!chat.hooked());
}

#[tokio::test]
async fn a_fonso_whose_persona_needs_the_module_waits_for_the_person() {
    let mut chat = Chat::new();
    chat.backend.persona_needs_it = true;
    let store = chat.manager.store.clone();
    let agent = chat.heads.first().unwrap().clone();
    let state = || {
        store
            .catalog_hire_start_status(&agent)
            .unwrap()
            .map(|status| prefrontal_base::agent_hire::start_status::value(&status))
    };
    chat.module(Some("running")).await.unwrap();
    assert!(chat.hooked());
    assert_eq!(state(), None);

    store
        .remove_module_hook_yes(GUARD, Some(HOOKS), 20)
        .unwrap();
    chat.module(Some("running"))
        .await
        .expect("the plans change");
    assert!(!chat.hooked(), "the module is out of the running chat");
    assert_eq!(
        state().unwrap(),
        json!({"state":"waiting","code":"not_allowed","text":
            "This Fonso needs the module key-guard, and you haven't allowed it in your chats. You can change that on the Permissions page."})
    );
    // Another refresh, as after a restart, leaves it held.
    chat.refresh().await;
    assert!(store.head_module_hold(&agent).unwrap().is_some());

    // The person takes the no back. The card comes, and they allow the module.
    store.remove_module_hook_no(GUARD).unwrap();
    store.save_module_hook_card(GUARD, "el_2", HOOKS).unwrap();
    chat.module(Some("running"))
        .await
        .expect("the reason changes");
    let waiting = state().unwrap();
    assert_eq!(waiting["code"], "waiting_for_permission");
    assert_eq!(waiting["card_id"], "el_2");
    store
        .answer_module_hook_card(GUARD, "el_2", true, 30)
        .unwrap();
    chat.module(Some("running"))
        .await
        .expect("the plans change");
    assert!(chat.hooked());
    assert_eq!(state(), None);
}
