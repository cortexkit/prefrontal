//! What a row of the Permissions page says about an allowed module that can't be
//! used, from the policy and from real compositions.

use std::path::Path;

use super::*;
use crate::fetch_plan::plan::{PlanSpec, RunnerCapabilities, SessionKind, StepHooks};
use crate::fetch_plan::preflight::{
    ManifestCache, PreflightError, PreflightPort, Preflighter, StepDeclaration,
};

type Reply<'a, T = Value> =
    std::pin::Pin<Box<dyn std::future::Future<Output = Result<T, PreflightError>> + Send + 'a>>;

/// The module adds text to messages and needs one group of the runner.
struct NeedsAGroup;

impl PreflightPort for NeedsAGroup {
    fn catalog<'a>(&'a self, _: &'a str, _: &'a Path, _: Value) -> Reply<'a> {
        unreachable!("the plan has no tools")
    }
    fn describe<'a>(&'a self, _: &'a str, _: &'a Path) -> Reply<'a> {
        unreachable!("the plan has no tools")
    }
    fn step_declaration<'a>(
        &'a self,
        _: &'a str,
        _: &'a Path,
        _: &'a str,
    ) -> Reply<'a, StepDeclaration> {
        Box::pin(async {
            Ok(StepDeclaration {
                declaration: json!({"subscriptions":[
                    {"hook":"pre_user","ops":["append"],"on_unavailable":"refuse","budget_ms":500},
                ]}),
                runner_groups: vec!["example_group".into()],
            })
        })
    }
}

/// `key-guard` in this process and state, beside two runners.
fn modules(spawn: u64, state: &str, hooks: Value) -> Vec<Value> {
    let mut entry = guard(hooks);
    entry["spawn"] = json!(spawn);
    entry["state"] = json!(state);
    let runner = |module: &str| json!({"module_id":module,"state":"running"});
    vec![entry, runner("broca"), runner("opencode")]
}

impl Computer {
    /// The person allowed `key-guard` to add text to messages.
    async fn allowed(label: &str) -> Self {
        let computer = Self::new(label);
        computer.pass(modules(1, "running", adds())).await;
        computer.approvals.answer(card::ALLOW, true);
        computer.pass(modules(1, "running", adds())).await;
        computer
    }

    /// Compose a new session for `runner`. Answers whether it can start.
    async fn starts(&self, runner: &str, groups: &[&str]) -> bool {
        let modules = modules(1, "running", adds());
        let catalog = RawCatalog {
            modules: modules.clone(),
            complete: Some(true),
        };
        let saved = self.store.module_hook_permissions().unwrap();
        let groups = groups.iter().map(|&group| group.into()).collect();
        let preflighter = Preflighter::new(Arc::new(ManifestCache::new()), NeedsAGroup, "machine")
            .with_hook_policy(Arc::new(HookPolicy::new(saved, &catalog)))
            .with_runner(runner, Some(groups));
        let mut spec = PlanSpec {
            runner_capabilities: RunnerCapabilities {
                step_hooks: StepHooks::ALL,
                ..Default::default()
            },
            ..Default::default()
        };
        crate::fetch_plan::production::add_allowed_modules(
            &preflighter,
            &modules,
            Path::new("/project"),
            SessionKind::Head,
            &mut spec,
            true,
            tokio::time::Instant::now() + Duration::from_secs(5),
        )
        .await
        .is_ok()
    }

    fn rows(&self) -> Vec<Value> {
        let reply = list(&self.store, &self.state, &json!({})).unwrap();
        reply["grants"].as_array().unwrap().clone()
    }

    /// The reason on the one row, whose text names the module.
    fn problem(&self) -> Option<String> {
        let rows = self.rows();
        assert_eq!(rows.len(), 1);
        let problem = rows[0].get("problem")?;
        assert!(problem["text"].as_str().unwrap().contains(GUARD));
        assert_eq!(problem.as_object().unwrap().len(), 2, "{problem}");
        Some(problem["reason"].as_str().unwrap().to_owned())
    }
}

#[tokio::test]
async fn the_row_of_a_module_whose_list_cannot_be_read_has_a_problem() {
    let computer = Computer::allowed("module-permissions-problem-list").await;
    let plain = computer.rows();
    assert_eq!(computer.problem(), None);

    let unreadable = || json!({"malformed":"ops is missing"});
    computer.pass(modules(2, "running", unreadable())).await;
    assert_eq!(computer.problem().as_deref(), Some("answer_unusable"));
    let mut row = computer.rows().remove(0);
    row.as_object_mut().unwrap().remove("problem");
    row["words"].as_object_mut().unwrap().remove("problem");
    assert_eq!([row], plain[..], "nothing else on the row changes");

    // How a module works says nothing while it doesn't run.
    for state in ["failed", "disabled"] {
        computer.pass(modules(2, state, unreadable())).await;
        assert_eq!(computer.problem(), None, "{state}");
    }
    computer.pass(modules(3, "running", adds())).await;
    assert_eq!(computer.problem(), None);

    // Without a yes the module is in no chat, so nothing is missing there.
    computer.pass(modules(4, "running", unreadable())).await;
    let id = json!({"id": computer.rows()[0]["id"]});
    revoke(&computer.store, &computer.state, &id).unwrap();
    computer.pass(modules(4, "running", unreadable())).await;
    assert_eq!(computer.problem(), None);
}

#[tokio::test]
async fn the_row_has_the_last_outcome_of_a_composition_until_the_module_restarts() {
    let computer = Computer::allowed("module-permissions-problem-composed").await;
    assert!(!computer.starts("broca", &[]).await);
    assert_eq!(computer.problem().as_deref(), Some("runner_lacks_group"));
    // The other runner has the group. That helps nobody whose chats run on the
    // first one.
    assert!(computer.starts("opencode", &["example_group"]).await);
    computer.pass(modules(1, "running", adds())).await;
    assert_eq!(computer.problem().as_deref(), Some("runner_lacks_group"));
    assert!(computer.starts("broca", &["example_group"]).await);
    assert_eq!(computer.problem(), None);

    // The next process may be a version that needs less.
    assert!(!computer.starts("broca", &[]).await);
    assert!(computer.problem().is_some());
    computer.pass(modules(2, "running", adds())).await;
    assert_eq!(computer.problem(), None);

    // A runner that was uninstalled takes its outcome along.
    assert!(!computer.starts("broca", &[]).await);
    let mut without_runner = modules(2, "running", adds());
    without_runner.remove(1);
    computer.pass(without_runner).await;
    assert_eq!(computer.problem(), None);
}
