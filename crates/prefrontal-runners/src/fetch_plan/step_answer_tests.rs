//! A step-transform provider whose answer breaks the contract, and one that
//! needs a capability group which the runner doesn't declare.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use prefrontal_core_store::module_hook_permission::{HookAnswer, ModuleHookPermission};
use serde_json::{json, Value};

use super::*;
use crate::catalog_follower::RawCatalog;
use crate::fetch_plan::{
    plan::{build_plan, ComposedTool, PlanSpec, RunnerCapabilities, ToolItem},
    preflight::ManifestCache,
    production::{add_allowed_modules, add_catalog_worker_hooks, ComposeError},
    required::Unserved,
};
use crate::runner_head::declared_groups;

type Reply<'a, T = Value> =
    std::pin::Pin<Box<dyn std::future::Future<Output = Result<T, PreflightError>> + Send + 'a>>;

/// What the one module of a computer answers. `None` is a module that can't be
/// reached.
struct Module(Mutex<Option<(Value, Value)>>);

impl PreflightPort for Module {
    fn catalog<'a>(&'a self, _: &'a str, _: &'a Path, _: Value) -> Reply<'a> {
        unreachable!("the tools are final already")
    }
    fn describe<'a>(&'a self, _: &'a str, _: &'a Path) -> Reply<'a> {
        unreachable!("the tools are final already")
    }
    fn step_declaration<'a>(
        &'a self,
        module: &'a str,
        _: &'a Path,
        preset: &'a str,
    ) -> Reply<'a, StepDeclaration> {
        Box::pin(ask(module, preset, move |method, _| {
            let answers = self.0.lock().unwrap().clone();
            async move {
                let (description, declaration) =
                    answers.ok_or_else(|| PreflightError::Transport {
                        module: module.into(),
                        stage: method,
                        code: "preflight_unavailable".into(),
                        message: "route closed".into(),
                    })?;
                Ok(match method {
                    "role.describe" => description,
                    _ => declaration,
                })
            }
        }))
    }
}

fn description(groups: &[&str]) -> Value {
    json!({"majors":[{"version":STEP_TRANSFORM_PROVIDES,"stability":"alpha",
            "ops":cortexkit_role_step_transform_provider::REQUIRED_OPS}],
        "implementation_version":"test","runner_groups":groups})
}

fn appends(on_unavailable: &str) -> Value {
    json!({"hook":"pre_user","ops":["append"],"on_unavailable":on_unavailable,"budget_ms":900})
}

/// The compositions that add the hooks of allowed modules.
#[derive(Debug, Clone, Copy)]
enum Session {
    /// A coding worker, a sidekick or a review seat.
    Worker,
    /// A Fonso or a quick session.
    Chat,
    CatalogWorker,
    RefreshedChat,
    RefreshedCatalogWorker,
}

const SESSIONS: [Session; 5] = [
    Session::Worker,
    Session::Chat,
    Session::CatalogWorker,
    Session::RefreshedChat,
    Session::RefreshedCatalogWorker,
];

/// A computer on which the person allowed one module to append to messages.
struct Computer {
    module: &'static str,
    preflighter: Preflighter<Module>,
}

impl Computer {
    /// Chats wait for the module when `on_unavailable` is `refuse`.
    fn new(module: &'static str, on_unavailable: &str) -> Self {
        let hooks = json!([{"hook":"pre_user","ops":["append"],"on_unavailable":on_unavailable}]);
        let allowed = ModuleHookPermission {
            module_id: module.into(),
            allowed: Some(HookAnswer {
                hooks: hooks.to_string(),
                at_ms: 1,
                card_id: None,
            }),
            ..Default::default()
        };
        let mut entry = Self::entry(module);
        entry["hooks"] = hooks;
        let catalog = RawCatalog {
            modules: vec![entry],
            complete: Some(true),
        };
        let preflighter = Preflighter::new(
            Arc::new(ManifestCache::new()),
            Module(Mutex::new(None)),
            "machine",
        )
        .with_hook_policy(Arc::new(HookPolicy::new(vec![allowed], &catalog)));
        Self {
            module,
            preflighter,
        }
    }

    fn entry(module: &str) -> Value {
        json!({"module_id":module,"state":"running","nonce_verified":true,
            "capabilities":{"provides":[STEP_TRANSFORM_PROVIDES]}})
    }

    fn runner(mut self, groups: Option<&[&str]>) -> Self {
        let groups = groups.map(|groups| groups.iter().map(|&group| group.into()).collect());
        self.preflighter = self.preflighter.with_runner_groups(groups);
        self
    }

    fn answers(&self, description: Value, declaration: Value) {
        *self.preflighter.port_for_tests().0.lock().unwrap() = Some((description, declaration));
    }

    fn declares(&self, groups: &[&str], subscriptions: &[Value]) {
        self.answers(description(groups), json!({"subscriptions": subscriptions}));
    }

    fn goes_silent(&self) {
        *self.preflighter.port_for_tests().0.lock().unwrap() = None;
    }

    fn bare() -> PlanSpec {
        PlanSpec {
            tool_items: vec![ToolItem {
                item: PlanItem::new("aft", "worker", json!({})),
                tools: vec![ComposedTool::new("bash", &["shell.exec/v1"])],
            }],
            runner_capabilities: RunnerCapabilities {
                step_hooks: StepHooks::ALL,
                ..Default::default()
            },
            ..Default::default()
        }
    }

    async fn compose(&self, session: Session) -> Result<PlanSpec, ComposeError> {
        let mut spec = Self::bare();
        let modules = [Self::entry(self.module)];
        let (root, preflighter) = (Path::new("/project"), &self.preflighter);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let allowed = async |kind, new_chat, spec: &mut PlanSpec| {
            add_allowed_modules(preflighter, &modules, root, kind, spec, new_chat, deadline).await
        };
        let catalog = async |refresh, spec: &mut PlanSpec| {
            add_catalog_worker_hooks(preflighter, &modules, root, spec, refresh, deadline).await
        };
        match session {
            Session::Worker => allowed(SessionKind::Worker, true, &mut spec).await,
            Session::Chat => allowed(SessionKind::Head, true, &mut spec).await,
            Session::RefreshedChat => allowed(SessionKind::Head, false, &mut spec).await,
            Session::CatalogWorker => catalog(false, &mut spec).await,
            Session::RefreshedCatalogWorker => catalog(true, &mut spec).await,
        }
        .map(|()| spec)
    }

    async fn plan(&self, session: Session) -> String {
        plan(&self.compose(session).await.unwrap())
    }

    async fn refused(&self, session: Session) -> Unserved {
        let error = self.compose(session).await.expect_err("a refused plan");
        assert!(!error.may_start_later(), "{session:?}: {error:?}");
        match error {
            ComposeError::RequiredCapabilityUnserved(unserved) => unserved,
            error => panic!("{session:?}: {error:?}"),
        }
    }

    fn detail(&self, reason: &str) -> Value {
        json!({"capability":format!("{}:step_transform_provider/v2", self.module),
            "module":self.module,"reason":reason})
    }
}

fn plan(spec: &PlanSpec) -> String {
    build_plan(spec).unwrap().value.to_string()
}

/// Every way in which an answer can break the contract, with one that keeps it
/// beside the broken entry of a list.
fn unusable() -> Vec<(Value, Value)> {
    let mut another_major = description(&[]);
    another_major["majors"][0]["version"] = json!("step-transform-provider/v9");
    let good = json!({"subscriptions":[appends("refuse")]});
    let mut answers = vec![(json!({}), good.clone()), (another_major, good)];
    answers.extend(
        [
            json!({}),
            json!({"subscriptions":null}),
            json!({"subscriptions":[appends("refuse"),{"hook":"pre_user"}]}),
            json!({"subscriptions":[appends("refuse"),"pre_user"]}),
        ]
        .map(|declaration| (description(&[]), declaration)),
    );
    answers
}

#[tokio::test(start_paused = true)]
async fn an_unusable_answer_refuses_every_session_that_waits_for_the_module() {
    let computer = Computer::new("unusable-waited", "refuse");
    let started = tokio::time::Instant::now();
    for (description, declaration) in unusable() {
        computer.answers(description.clone(), declaration.clone());
        for session in SESSIONS {
            let unserved = computer.refused(session).await;
            assert_eq!(
                unserved.detail(),
                computer.detail("answer_unusable"),
                "{session:?}: {description} {declaration}"
            );
        }
    }
    // The same module answers the same way, so nothing waits for another answer.
    assert_eq!(started.elapsed(), Duration::ZERO);
}

#[tokio::test]
async fn an_unusable_answer_leaves_out_a_module_that_no_session_waits_for() {
    let computer = Computer::new("unusable-passes", "pass");
    for (description, declaration) in unusable() {
        computer.answers(description, declaration);
        for session in SESSIONS {
            let spec = computer.compose(session).await.unwrap();
            assert_eq!(plan(&spec), plan(&Computer::bare()), "{session:?}");
            assert_eq!(
                spec.step_transform_omissions[computer.module],
                UnservedReason::AnswerUnusable.into(),
                "{session:?}"
            );
        }
    }
}

/// The module says that it does nothing here, or only what the yes doesn't
/// cover. Both are answers, so there is nothing to wait for.
#[tokio::test]
async fn a_declaration_of_nothing_holds_up_no_session() {
    let computer = Computer::new("declares-nothing", "refuse");
    let not_allowed =
        json!({"hook":"post_tool","ops":["append"],"on_unavailable":"refuse","budget_ms":900});
    for subscriptions in [vec![], vec![not_allowed]] {
        computer.declares(&[], &subscriptions);
        for session in SESSIONS {
            let spec = computer.compose(session).await.unwrap();
            assert_eq!(plan(&spec), plan(&Computer::bare()), "{session:?}");
            assert_eq!(
                spec.step_transform_omissions[computer.module],
                UnservedReason::NothingDeclared.into(),
                "{session:?}"
            );
        }
    }
}

#[tokio::test(start_paused = true)]
async fn an_unusable_answer_does_not_fall_back_to_the_last_declaration() {
    let computer = Computer::new("unusable-later", "refuse");
    for (description, declaration) in unusable() {
        computer.declares(&[], &[appends("refuse")]);
        let whole = computer.plan(Session::RefreshedChat).await;
        assert!(whole.contains(computer.module));
        computer.goes_silent();
        assert_eq!(computer.plan(Session::RefreshedChat).await, whole);

        computer.answers(description, declaration);
        let unserved = computer.refused(Session::RefreshedChat).await;
        assert_eq!(unserved.reason, Some(UnservedReason::AnswerUnusable));
        // Nor does a module that is silent afterwards.
        computer.goes_silent();
        let Err(ComposeError::RequiredCapabilityUnserved(unserved)) =
            computer.compose(Session::RefreshedChat).await
        else {
            panic!("the hooks of the earlier version came back");
        };
        assert_eq!(unserved.reason, Some(UnservedReason::NotAnswering));
    }
}

#[tokio::test]
async fn fitting_groups_and_unknown_groups_change_no_byte_of_a_plan() {
    let declared = ["plans", "transcript_reads", "delivery_order"];
    let plans = async |module, runner: Option<&[&str]>, needed: &[&str]| {
        let computer = Computer::new(module, "refuse").runner(runner);
        computer.declares(needed, &[appends("refuse")]);
        let mut plans = Vec::new();
        for session in SESSIONS {
            plans.push(computer.plan(session).await);
        }
        plans
    };
    let plain = plans("fitting-groups", None, &[]).await;
    assert!(plain.iter().all(|plan| plan.contains("fitting-groups")));
    for (runner, needed) in [
        (Some(&declared[..]), &["transcript_reads"][..]),
        (Some(&declared[..]), &[]),
        (Some(&[]), &[]),
        // No description of the runner is at hand.
        (None, &["transcript_reads"]),
    ] {
        assert_eq!(
            plans("fitting-groups", runner, needed).await,
            plain,
            "{runner:?} {needed:?}"
        );
    }
}

const NEEDED: [&str; 3] = ["transcript_reads", "plans", "later_group"];

#[tokio::test(start_paused = true)]
async fn a_missing_group_refuses_every_session_that_waits_for_the_module() {
    let computer = Computer::new("needs-group-waited", "refuse").runner(Some(&["plans"]));
    computer.declares(&NEEDED, &[appends("refuse")]);
    let started = tokio::time::Instant::now();
    for session in SESSIONS {
        let mut detail = computer.detail("runner_lacks_group");
        detail["groups"] = json!(["transcript_reads", "later_group"]);
        let unserved = computer.refused(session).await;
        assert_eq!(unserved.detail(), detail, "{session:?}");
        // The person's own reason comes from the detail that crossed the wire.
        let error = unserved.refusal();
        assert_eq!(Unserved::refusal_reason(&error), unserved.reason_text());
    }
    assert_eq!(started.elapsed(), Duration::ZERO);
}

#[tokio::test]
async fn a_missing_group_leaves_out_a_module_that_no_session_waits_for() {
    let computer = Computer::new("needs-group-passes", "pass").runner(Some(&["plans"]));
    computer.declares(&NEEDED, &[appends("pass")]);
    for session in SESSIONS {
        let spec = computer.compose(session).await.unwrap();
        assert_eq!(plan(&spec), plan(&Computer::bare()), "{session:?}");
        let omission = &spec.step_transform_omissions[computer.module];
        assert_eq!(omission.reason, UnservedReason::RunnerLacksGroup);
        assert_eq!(omission.groups, ["transcript_reads", "later_group"]);
    }
}

#[tokio::test]
async fn a_module_s_groups_are_remembered_as_long_as_its_declaration() {
    let computer = Computer::new("changes-groups", "refuse").runner(Some(&["plans"]));
    let chat = Session::RefreshedChat;
    computer.declares(&[], &[appends("refuse")]);
    let whole = computer.plan(chat).await;

    // An update needs more, and is away for a moment.
    computer.declares(&["later_group"], &[appends("refuse")]);
    for silent in [false, true] {
        if silent {
            computer.goes_silent();
        }
        let unserved = computer.refused(chat).await;
        assert_eq!(unserved.reason, Some(UnservedReason::RunnerLacksGroup));
        assert_eq!(unserved.groups, ["later_group"]);
    }
    // The next one doesn't need it any more.
    computer.declares(&["plans"], &[appends("refuse")]);
    assert_eq!(computer.plan(chat).await, whole);
    computer.goes_silent();
    assert_eq!(computer.plan(chat).await, whole);
}

#[tokio::test]
async fn a_module_that_is_left_out_is_logged_once() {
    let logs = prefrontal_ground::log_capture::LogCapture::default();
    let _guard = tracing::subscriber::set_default(logs.clone());
    let computer = Computer::new("left-out-logged", "pass").runner(Some(&["plans"]));
    let mut expected = Vec::new();
    for (needed, outcome) in [
        (
            Some(&NEEDED[..]),
            "skipped rule=runner_lacks_group groups=transcript_reads,later_group",
        ),
        (None, "skipped rule=declaration_malformed"),
    ] {
        match needed {
            Some(needed) => computer.declares(needed, &[appends("pass")]),
            None => computer.answers(description(&[]), json!({})),
        }
        for _ in 0..3 {
            computer.compose(Session::Chat).await.unwrap();
        }
        expected.push(format!(
            "plan_step_transform module=left-out-logged preset=\"head\" outcome={outcome}"
        ));
    }
    let logged: Vec<String> = logs
        .entries()
        .into_iter()
        .filter_map(|(_, line)| line.strip_prefix(" message=").map(str::to_owned))
        .filter(|line| line.starts_with("plan_step_transform"))
        .collect();
    assert_eq!(logged, expected);
}

#[test]
fn a_runner_without_a_description_has_unknown_groups() {
    assert_eq!(declared_groups(&Value::Null), None);
    assert_eq!(declared_groups(&json!({})), Some(vec![]));
    assert_eq!(
        declared_groups(&json!({"capabilities":["plans", "retract"]})),
        Some(vec!["plans".into(), "retract".into()])
    );
}

/// The first `role.describe` answer inside a recording. Some hold the answer
/// alone, others the whole exchange.
fn recorded_answer(recording: &Value) -> Option<&Value> {
    let members: Vec<&Value> = match recording {
        Value::Object(map) if map.contains_key("majors") && map.contains_key("capabilities") => {
            return Some(recording);
        }
        Value::Object(map) => map.values().collect(),
        Value::Array(items) => items.iter().collect(),
        _ => return None,
    };
    members.into_iter().find_map(recorded_answer)
}

fn recordings(folder: &Path, found: &mut Vec<PathBuf>) {
    for entry in std::fs::read_dir(folder).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            recordings(&path, found);
        } else if path.extension().is_some_and(|kind| kind == "json")
            && path
                .file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.replace('_', "-").contains("role-describe"))
        {
            found.push(path);
        }
    }
}

/// Magic Context's own answer against that of every runner recorded in
/// `test-vectors`, so that one which can't host its hooks is found here.
#[test]
fn every_recorded_runner_declares_what_magic_context_needs() {
    let folder = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors");
    let read =
        |path: &Path| -> Value { serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap() };
    let memory = read(&folder.join("mode3-runner/mc-role-describe.json"));
    let needed: Vec<String> = serde_json::from_value(memory["runner_groups"].clone()).unwrap();
    assert_eq!(needed, ["transcript_reads"]);

    let mut paths = Vec::new();
    recordings(&folder, &mut paths);
    let mut runners = 0;
    for path in paths {
        let recording = read(&path);
        let Some(answer) = recorded_answer(&recording) else {
            continue;
        };
        let majors = answer["majors"].as_array().unwrap();
        if !majors
            .iter()
            .any(|major| major["version"] == cortexkit_role_llm_runner::PROVIDES)
        {
            continue;
        }
        runners += 1;
        let declared = declared_groups(answer);
        assert_eq!(
            unmet_groups(&needed, declared.as_deref()),
            [""; 0],
            "{}",
            path.display()
        );
    }
    assert!(runners > 50, "only {runners} recorded runners were found");
}
