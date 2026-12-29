use super::*;
use crate::projects_consumer::{decode_admission_fixture, ProjectsResolveResult};
use serde_json::{json, Value};
#[cfg(test)]
use std::process::Command;
use std::{future::Future, pin::Pin};

pub struct Authority(pub ProjectAdmission);

/// Readiness looks up the current project policy before it checks the saved checkout binding.
pub struct ReadinessAuthority(pub ProjectAdmission, pub ExecutionBinding);

impl ProjectsConsumer for ReadinessAuthority {
    fn resolve_admission<'a>(
        &'a self,
        _: &'a str,
        binding: Option<&'a ExecutionBinding>,
    ) -> Pin<Box<dyn Future<Output = ProjectAdmission> + Send + 'a>> {
        let mut answer = self.0.clone();
        if let Some(binding) = binding {
            assert_eq!(binding, &self.1, "readiness must use the captured binding");
        } else if let ProjectAdmission::Resolved { scope, .. } = &mut answer {
            scope.binding_status = None;
        }
        Box::pin(async move { answer })
    }

    fn resolve<'a>(
        &'a self,
        _: &'a str,
    ) -> Pin<Box<dyn Future<Output = Option<ProjectsResolveResult>> + Send + 'a>> {
        Box::pin(async { None })
    }

    fn is_connected(&self) -> bool {
        true
    }
}

impl ProjectsConsumer for Authority {
    fn resolve_admission<'a>(
        &'a self,
        _: &'a str,
        binding: Option<&'a ExecutionBinding>,
    ) -> Pin<Box<dyn Future<Output = ProjectAdmission> + Send + 'a>> {
        assert!(binding.is_some(), "drain must ask about the captured epoch");
        Box::pin(async { self.0.clone() })
    }
    fn resolve<'a>(
        &'a self,
        _: &'a str,
    ) -> Pin<Box<dyn Future<Output = Option<ProjectsResolveResult>> + Send + 'a>> {
        Box::pin(async {
            match &self.0 {
                ProjectAdmission::Resolved { project_id, .. } => Some(ProjectsResolveResult {
                    project_id: project_id.clone(),
                    workspace_id: None,
                    via: None,
                    generation: None,
                    workspace_root: None,
                    implicit: None,
                }),
                _ => None,
            }
        })
    }

    fn is_connected(&self) -> bool {
        true
    }
}

#[cfg(test)]
struct SlowAuthority {
    answer: ProjectAdmission,
    timeouts: usize,
    calls: std::sync::atomic::AtomicUsize,
}

#[cfg(test)]
impl ProjectsConsumer for SlowAuthority {
    fn resolve_admission<'a>(
        &'a self,
        _: &'a str,
        _: Option<&'a ExecutionBinding>,
    ) -> Pin<Box<dyn Future<Output = ProjectAdmission> + Send + 'a>> {
        let call = self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Box::pin(async move {
            if call < self.timeouts {
                std::future::pending::<()>().await;
            }
            self.answer.clone()
        })
    }
    fn resolve<'a>(
        &'a self,
        _: &'a str,
    ) -> Pin<Box<dyn Future<Output = Option<ProjectsResolveResult>> + Send + 'a>> {
        Box::pin(async { None })
    }

    fn is_connected(&self) -> bool {
        true
    }
}

#[cfg(test)]
#[tokio::test(start_paused = true)]
async fn resolve_admission_timeout_is_distinct_and_retries_only_once() {
    let authority = SlowAuthority {
        answer: ProjectAdmission::Unavailable {
            cause: crate::projects_consumer::UnavailableCause::Transport,
        },
        timeouts: 3,
        calls: Default::default(),
    };
    let refusal = resolve_admission(&authority, "/root", None)
        .await
        .unwrap_err();
    assert_eq!(refusal.code, "project_identity_timeout");
    assert_eq!(authority.calls.load(std::sync::atomic::Ordering::SeqCst), 2);
    assert!(refusal.message.contains("resolve_admission"));
    assert!(refusal.message.contains("core's Entorhinal read deadline"));
    assert!(refusal.message.contains("6000 ms"), "{}", refusal.message);
}

#[cfg(test)]
#[tokio::test(start_paused = true)]
async fn binding_verification_succeeds_after_one_read_timeout() {
    let (_temp, store, worktree, answer) = fixture();
    let authority = SlowAuthority {
        answer,
        timeouts: 1,
        calls: Default::default(),
    };
    verify(&authority, &store, &worktree, false).await.unwrap();
    assert_eq!(authority.calls.load(std::sync::atomic::Ordering::SeqCst), 2);
}

#[cfg(test)]
#[tokio::test(start_paused = true)]
async fn legacy_verification_reports_read_timeout_not_unavailable() {
    let (_temp, store, mut worktree, answer) = fixture();
    worktree.execution_binding = None;
    let authority = SlowAuthority {
        answer,
        timeouts: 3,
        calls: Default::default(),
    };
    let refusal = verify(&authority, &store, &worktree, false)
        .await
        .unwrap_err();
    assert_eq!(refusal.code, "project_identity_timeout");
    assert_eq!(authority.calls.load(std::sync::atomic::Ordering::SeqCst), 2);
}

#[cfg(test)]
#[tokio::test(start_paused = true)]
async fn authority_unavailable_is_not_retried() {
    let (_temp, store, worktree, _) = fixture();
    let authority = SlowAuthority {
        answer: ProjectAdmission::Unavailable {
            cause: crate::projects_consumer::UnavailableCause::Transport,
        },
        timeouts: 0,
        calls: Default::default(),
    };
    assert_eq!(
        verify(&authority, &store, &worktree, false)
            .await
            .unwrap_err()
            .code,
        "project_identity_unavailable"
    );
    assert_eq!(authority.calls.load(std::sync::atomic::Ordering::SeqCst), 1);
}

pub fn bind(worktree: &mut TaskWorktree) -> ProjectAdmission {
    decode_admission_fixture(bound_golden(worktree))
}

/// Record an execution binding on `worktree` and return the registry's resolve
/// reply envelope that approves it.
fn bound_golden(worktree: &mut TaskWorktree) -> Value {
    let mut golden: Value = serde_json::from_str(include_str!(
        "../../prefrontal-core-module/tests/fixtures/entorhinal-goldens/resolve-root.json"
    ))
    .unwrap();
    let reply = &mut golden["result"];
    let mut record = reply["rootRecords"][1].clone();
    record["root"] = json!(worktree.repo_root);
    reply["rootRecords"] = json!([record]);
    reply["canonicalRoot"] = json!(worktree.repo_root);
    reply["matchedRoot"] = json!(worktree.repo_root);
    reply["bindingStatus"] = json!("active");
    let common = Path::new(&worktree.repo_root)
        .join(".git")
        .canonicalize()
        .unwrap();
    let incarnation = serde_json::from_value(record["incarnation"].clone()).unwrap();
    let binding = ExecutionBinding {
        project_id: reply["projectId"].as_str().unwrap().into(),
        root: worktree.repo_root.clone(),
        common_dir: common.to_string_lossy().into_owned(),
        incarnation,
        registration_epoch: record["registrationEpoch"].as_str().unwrap().into(),
    };
    std::fs::write(
        common.join("cortexkit-root-incarnation"),
        format!("{}\n", binding.incarnation.value),
    )
    .unwrap();
    worktree.project_id_hint = Some(binding.project_id.clone());
    worktree.execution_binding = Some(binding);
    golden
}

#[cfg(test)]
fn fixture() -> (
    std::path::PathBuf,
    Arc<prefrontal_core_store::AlfonsoCoreStore>,
    TaskWorktree,
    ProjectAdmission,
) {
    let (temp, store, worktree, reply) = fixture_with_reply();
    (temp, store, worktree, decode_admission_fixture(reply))
}

#[cfg(test)]
fn fixture_with_reply() -> (
    std::path::PathBuf,
    Arc<prefrontal_core_store::AlfonsoCoreStore>,
    TaskWorktree,
    Value,
) {
    let temp = prefrontal_test_support::scratch_root().join(format!(
        "binding-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let repo = temp.join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    for args in [
        vec!["init"],
        vec![
            "-c",
            "user.name=test",
            "-c",
            "user.email=test@example.test",
            "commit",
            "--allow-empty",
            "-m",
            "base",
        ],
    ] {
        let output = Command::new("git")
            .args([
                "-c",
                "commit.gpgsign=false",
                "-c",
                "core.hooksPath=/dev/null",
            ])
            .arg("-C")
            .arg(&repo)
            .args(&args)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    let repo = repo.canonicalize().unwrap();
    let repo = prefrontal_process::strip_windows_verbatim_prefix(&repo).into_owned();
    let mut worktree: TaskWorktree = serde_json::from_value(
        json!({"path": repo, "repoRoot": repo, "branch": "main", "baseSha": "unused"}),
    )
    .unwrap();
    let authority = bound_golden(&mut worktree);
    let descriptor = prefrontal_core_store::dev_descriptor(
        "binding",
        temp.join("store.sqlite").to_string_lossy().into_owned(),
    );
    let store = Arc::new(prefrontal_core_store::open_migrated_for_tests(&descriptor).unwrap());
    (temp, store, worktree, authority)
}

#[cfg(test)]
#[tokio::test]
async fn worker_worktree_of_a_replaced_incarnation_does_not_resolve() {
    let (_temp, _store, worktree, authority) = fixture();
    verify(
        &Authority(authority.clone()),
        _store.as_ref(),
        &worktree,
        false,
    )
    .await
    .unwrap();
    std::fs::write(
        Path::new(&worktree.repo_root).join(".git/cortexkit-root-incarnation"),
        format!("{}\n", "f".repeat(64)),
    )
    .unwrap();
    assert_eq!(
        verify(&Authority(authority), _store.as_ref(), &worktree, false)
            .await
            .unwrap_err()
            .code,
        "root_replaced"
    );
}

#[cfg(test)]
#[tokio::test]
async fn remove_and_readd_same_path_leaves_old_worktree_unapproved() {
    let (_temp, _store, worktree, mut authority) = fixture();
    verify(
        &Authority(authority.clone()),
        _store.as_ref(),
        &worktree,
        false,
    )
    .await
    .unwrap();
    if let ProjectAdmission::Resolved { scope, .. } = &mut authority {
        scope.root_records.as_mut().unwrap()[0].registration_epoch = Some("new-epoch".into());
    }
    assert_eq!(
        verify(&Authority(authority), _store.as_ref(), &worktree, false)
            .await
            .unwrap_err()
            .code,
        "execution_binding_unverifiable"
    );
}

#[cfg(test)]
#[tokio::test]
async fn drain_refuses_retryably_during_identity_outage() {
    let (_temp, _store, worktree, authority) = fixture();
    verify(&Authority(authority), _store.as_ref(), &worktree, true)
        .await
        .unwrap();
    let unavailable = Authority(ProjectAdmission::Unavailable {
        cause: crate::projects_consumer::UnavailableCause::Transport,
    });
    assert_eq!(
        verify(&unavailable, _store.as_ref(), &worktree, true)
            .await
            .unwrap_err()
            .code,
        "project_identity_unavailable"
    );
}

#[cfg(test)]
#[tokio::test]
async fn retired_binding_only_allows_drain() {
    let (_temp, _store, worktree, _) = fixture();
    let retired = Authority(decode_admission_fixture(
        serde_json::from_str(include_str!(
            "../../prefrontal-core-module/tests/fixtures/entorhinal-goldens/resolve-binding-retired.json"
        ))
        .unwrap(),
    ));
    verify(&retired, _store.as_ref(), &worktree, true)
        .await
        .unwrap();
    assert_eq!(
        verify(&retired, _store.as_ref(), &worktree, false)
            .await
            .unwrap_err()
            .code,
        "binding_retired"
    );
}

#[cfg(test)]
#[tokio::test]
async fn legacy_single_root_execution_without_binding_keeps_compatibility_without_backfill() {
    let (_temp, store, mut worktree, _) = fixture();
    worktree.execution_binding = None;
    let authority = legacy_authority(&worktree.repo_root, None);
    verify(authority.as_ref(), store.as_ref(), &worktree, true)
        .await
        .unwrap();
    assert!(worktree.execution_binding.is_none());
}

#[cfg(test)]
#[test]
fn worktree_json_records_the_approved_incarnation() {
    let (_temp, _store, worktree, _) = fixture();
    let encoded = serde_json::to_value(&worktree).unwrap();
    assert_eq!(
        encoded["executionBinding"]["incarnation"],
        json!({"kind":"token", "value": format!("{:064}",5)})
    );
    let decoded: TaskWorktree = serde_json::from_value(encoded).unwrap();
    assert_eq!(decoded.execution_binding, worktree.execution_binding);
}

#[cfg(test)]
#[tokio::test]
async fn approval_is_required_for_new_work_without_changing_existing_effect_policy() {
    use crate::task_lifecycle::launch_admission as policy;
    use prefrontal_core::manager::ManagerTaskStore;
    for mode in [
        "single",
        "multi",
        "sticky_admission",
        "sticky_pool",
        "sticky_admission_root",
        "sticky_pool_root",
    ] {
        let (_temp, store, worktree, mut answer) = fixture();
        if let ProjectAdmission::Resolved { scope, .. } = &mut answer {
            let records = scope.root_records.as_mut().unwrap();
            records[0].approval.as_mut().unwrap().state = "unapproved".into();
            if mode == "multi" {
                let mut second = records[0].clone();
                second.root.push_str("-second");
                records.push(second);
            }
        }
        let binding = worktree.recorded_execution_binding().unwrap();
        if mode.starts_with("sticky") {
            let namespace = if mode.contains("pool") {
                "worktree_pool_disabled"
            } else {
                "root_admission_required"
            };
            let key = if mode.ends_with("_root") {
                format!("{namespace}:root:{}", binding.root)
            } else {
                format!("{namespace}:project:{}", binding.project_id)
            };
            store.save_module_config(&key, "true", 1).unwrap();
        }
        let sticky = policy::root_admission_is_sticky(
            store.as_ref(),
            &binding.root,
            Some(&binding.project_id),
        )
        .unwrap();
        let consumer =
            crate::projects_consumer::SharedProjectsConsumer::new(Arc::new(Authority(answer)));
        let admission = policy::admit(
            &consumer,
            &binding.root,
            None,
            true,
            false,
            Some(binding),
            sticky,
        )
        .await;
        let effects = verify(consumer.load().as_ref(), store.as_ref(), &worktree, true).await;
        assert_eq!(
            policy::manager_error(admission.unwrap_err()).code,
            "root_not_approved",
            "{mode}"
        );
        assert_eq!(
            effects.is_ok(),
            mode == "single",
            "effects {mode}: {effects:?}"
        );
    }
}

pub struct LegacyAuthority {
    reply: ProjectAdmission,
    enumeration: Result<
        crate::projects_consumer::ProjectsEnumerateResult,
        crate::projects_consumer::UnavailableCause,
    >,
}
impl ProjectsConsumer for LegacyAuthority {
    fn resolve_admission<'a>(
        &'a self,
        _: &'a str,
        _: Option<&'a ExecutionBinding>,
    ) -> Pin<Box<dyn Future<Output = ProjectAdmission> + Send + 'a>> {
        Box::pin(async { self.reply.clone() })
    }
    fn enumerate<'a>(
        &'a self,
    ) -> Pin<
        Box<
            dyn Future<
                    Output = Result<
                        crate::projects_consumer::ProjectsEnumerateResult,
                        crate::projects_consumer::UnavailableCause,
                    >,
                > + Send
                + 'a,
        >,
    > {
        Box::pin(async { self.enumeration.clone() })
    }
    fn resolve<'a>(
        &'a self,
        _: &'a str,
    ) -> Pin<Box<dyn Future<Output = Option<ProjectsResolveResult>> + Send + 'a>> {
        Box::pin(async {
            match &self.reply {
                ProjectAdmission::Resolved { project_id, .. } => Some(ProjectsResolveResult {
                    project_id: project_id.clone(),
                    workspace_id: None,
                    via: None,
                    generation: None,
                    workspace_root: None,
                    implicit: None,
                }),
                _ => None,
            }
        })
    }

    fn is_connected(&self) -> bool {
        true
    }
}

pub fn legacy_authority(root: &str, second_root: Option<&str>) -> Arc<LegacyAuthority> {
    let mut reply: Value = serde_json::from_str(include_str!(
        "../../prefrontal-core-module/tests/fixtures/entorhinal-goldens/legacy-resolve-root.json"
    ))
    .unwrap();
    reply["result"]["canonicalRoot"] = json!(root);
    let enumeration: Value = serde_json::from_str(include_str!(
        "../../prefrontal-core-module/tests/fixtures/entorhinal-goldens/legacy-enumerate.json"
    ))
    .unwrap();
    let mut enumeration = crate::projects_consumer::decode_enumerate_envelope(enumeration).unwrap();
    enumeration
        .projects
        .retain(|p| p.project_id == "pj-openai-auth");
    enumeration.projects[0].roots = std::iter::once(root.to_string())
        .chain(second_root.map(str::to_string))
        .collect();
    Arc::new(LegacyAuthority {
        reply: decode_admission_fixture(reply),
        enumeration: Ok(enumeration),
    })
}

#[cfg(test)]
#[tokio::test]
async fn legacy_golden_is_not_enough_to_launch_but_existing_single_root_effects_continue() {
    use crate::task_lifecycle::launch_admission as policy;
    use prefrontal_core::manager::ManagerTaskStore;
    for mode in ["single", "multi", "sticky"] {
        let (_temp, store, mut worktree, _) = fixture();
        worktree.execution_binding = None;
        let second = format!("{}-second", worktree.repo_root);
        std::fs::create_dir_all(&second).unwrap();
        assert!(Command::new("git")
            .args(["init", &second])
            .output()
            .unwrap()
            .status
            .success());
        let authority = legacy_authority(
            &worktree.repo_root,
            (mode == "multi").then_some(second.as_str()),
        );
        let consumer = crate::projects_consumer::SharedProjectsConsumer::new(authority.clone());
        if mode == "sticky" {
            store
                .save_module_config("root_admission_required:project:pj-openai-auth", "true", 1)
                .unwrap();
        }
        let admission = policy::admit(
            &consumer,
            &worktree.repo_root,
            None,
            true,
            false,
            None,
            mode == "sticky",
        )
        .await;
        let effect = verify(authority.as_ref(), store.as_ref(), &worktree, true).await;
        if mode == "single" {
            assert_eq!(
                policy::manager_error(admission.unwrap_err()).code,
                "project_identity_unavailable"
            );
            effect.unwrap();
        } else {
            assert!(
                admission
                    .unwrap_err()
                    .contains("root_identity_unverifiable"),
                "{mode}"
            );
            assert_eq!(
                effect.unwrap_err().code,
                "root_identity_unverifiable",
                "{mode}"
            );
        }
    }
}

#[cfg(test)]
#[tokio::test]
async fn finalized_legacy_checkout_may_be_removed_in_ungated_and_gated_projects() {
    use prefrontal_core::manager::ManagerTaskStore;

    let (container, store, worktree) = legacy_removal_fixture();
    let authority = legacy_authority(&worktree.repo_root, None);
    verify(authority.as_ref(), &store, &worktree, true)
        .await
        .unwrap();
    verify_removal(
        authority.clone(),
        Arc::clone(&store),
        &container,
        LEGACY_REMOVAL_TASK,
        &worktree,
        RemovalKind::Checkout,
    )
    .await
    .unwrap();

    store
        .save_module_config("root_admission_required:project:pj-openai-auth", "true", 1)
        .unwrap();
    let effect = verify(authority.as_ref(), &store, &worktree, true)
        .await
        .unwrap_err();
    assert_eq!(effect.code, "root_identity_unverifiable");
    assert!(!effect.message.contains("ck projects approve"));
    verify_removal(
        authority,
        store,
        &container,
        LEGACY_REMOVAL_TASK,
        &worktree,
        RemovalKind::Checkout,
    )
    .await
    .expect("a finalized legacy checkout can be removed despite sticky admission");
}

#[cfg(test)]
const LEGACY_REMOVAL_TASK: &str = "bg_legacy-removal";

#[cfg(test)]
#[tokio::test]
async fn unfinalized_terminal_legacy_checkout_may_be_removed_in_gated_project() {
    let (config, store, worktree) = gated_unfinalized_legacy_checkout("error");
    verify_legacy_checkout_in_gated_project(&config, store, &worktree)
        .await
        .expect(
            "a terminal legacy checkout with a closed stop can be removed without finalization",
        );
}

#[cfg(test)]
#[tokio::test]
async fn unfinalized_live_legacy_checkout_removal_is_refused_in_gated_project() {
    let (config, store, worktree) = gated_unfinalized_legacy_checkout("running");
    let refusal = verify_legacy_checkout_in_gated_project(&config, store, &worktree)
        .await
        .unwrap_err();
    assert_eq!(refusal.code, "root_identity_unverifiable");
}

#[cfg(test)]
#[tokio::test]
async fn unfinalized_legacy_checkout_removal_is_refused_with_unconfirmed_stop() {
    use prefrontal_core::effects::{store::EffectStore, types::RecordIntentInput};

    let (config, store, worktree) = gated_unfinalized_legacy_checkout("error");
    store
        .record_intent(
            &RecordIntentInput {
                effect_id: "abort-legacy-owner".into(),
                task_id: Some(LEGACY_REMOVAL_TASK.into()),
                effect_type: "abort_session".into(),
                target_session: Some("ses_legacy_owner".into()),
                owner_provider: "prov_legacy_owner".into(),
                intent_epoch: 1,
                transport: None,
                payload_json: "{}".into(),
                reconcile_deadline: None,
            },
            2,
        )
        .unwrap();
    assert_eq!(
        store.closed_execution_stop_confirmed(LEGACY_REMOVAL_TASK),
        Ok(false)
    );
    let refusal = verify_legacy_checkout_in_gated_project(&config, store, &worktree)
        .await
        .unwrap_err();
    assert_eq!(refusal.code, "root_identity_unverifiable");
}

#[cfg(test)]
#[tokio::test]
async fn unfinalized_legacy_checkout_removal_is_refused_with_open_work_item() {
    use prefrontal_core::work_graph::{
        types::{CreateWorkItemInput, WorkItemType},
        WorkGraphStore,
    };

    let (config, store, worktree) = gated_unfinalized_legacy_checkout("error");
    let item = store
        .create_item(&CreateWorkItemInput::new(WorkItemType::Task, "Open work"))
        .unwrap();
    store.link_execution(&item.id, LEGACY_REMOVAL_TASK).unwrap();
    assert_eq!(
        store.execution_has_open_work_item(LEGACY_REMOVAL_TASK),
        Ok(true)
    );
    let refusal = verify_legacy_checkout_in_gated_project(&config, store, &worktree)
        .await
        .unwrap_err();
    assert_eq!(refusal.code, "root_identity_unverifiable");
}

#[cfg(test)]
async fn verify_legacy_checkout_in_gated_project(
    config: &crate::worktree::WorktreesConfig,
    store: Arc<prefrontal_core_store::AlfonsoCoreStore>,
    worktree: &TaskWorktree,
) -> Result<(), BindingRefusal> {
    verify_removal(
        legacy_authority(&worktree.repo_root, None),
        store,
        config,
        LEGACY_REMOVAL_TASK,
        worktree,
        RemovalKind::Checkout,
    )
    .await
}

#[cfg(test)]
fn gated_unfinalized_legacy_checkout(
    state: &str,
) -> (
    crate::worktree::WorktreesConfig,
    Arc<prefrontal_core_store::AlfonsoCoreStore>,
    TaskWorktree,
) {
    use prefrontal_core::manager::ManagerTaskStore;

    let (config, store, worktree) = legacy_checkout();
    record_legacy_removal_task(&store, &worktree, state);
    assert!(store
        .get_task(LEGACY_REMOVAL_TASK)
        .unwrap()
        .unwrap()
        .finalized_at
        .is_none());
    store
        .save_module_config("root_admission_required:project:pj-openai-auth", "true", 1)
        .unwrap();
    (config, store, worktree)
}

#[cfg(test)]
fn legacy_removal_fixture() -> (
    crate::worktree::WorktreesConfig,
    Arc<prefrontal_core_store::AlfonsoCoreStore>,
    TaskWorktree,
) {
    let (config, store, worktree) = legacy_checkout();
    record_finalized_legacy_removal_task(&store, &worktree);
    (config, store, worktree)
}

#[cfg(test)]
fn legacy_checkout() -> (
    crate::worktree::WorktreesConfig,
    Arc<prefrontal_core_store::AlfonsoCoreStore>,
    TaskWorktree,
) {
    let (dir, store, worktree, _) = fixture();
    let config = crate::worktree::WorktreesConfig {
        root: Some(dir.join("worktrees").to_string_lossy().into_owned()),
        hydrate_enabled: false,
        ..Default::default()
    };
    let worktree = crate::worktree::create_task_worktree(
        &config,
        LEGACY_REMOVAL_TASK,
        "legacy removal",
        &worktree.repo_root,
    )
    .unwrap()
    .unwrap();
    assert!(worktree.recorded_execution_binding().is_none());
    (config, store, worktree)
}

#[cfg(test)]
fn record_finalized_legacy_removal_task(
    store: &prefrontal_core_store::AlfonsoCoreStore,
    worktree: &TaskWorktree,
) {
    use prefrontal_core::manager::{store::FinalizeDisposition, ManagerTaskStore};

    record_legacy_removal_task(store, worktree, "completed");
    store
        .mark_finalized_if_terminal(LEGACY_REMOVAL_TASK, FinalizeDisposition::Accept, 2)
        .unwrap();
}

#[cfg(test)]
fn record_legacy_removal_task(
    store: &prefrontal_core_store::AlfonsoCoreStore,
    worktree: &TaskWorktree,
    state: &str,
) {
    use prefrontal_core::manager::{task_record::RecordTaskInput, ManagerTaskStore};

    store
        .record_task(
            &RecordTaskInput {
                background_task_id: LEGACY_REMOVAL_TASK.into(),
                status_snapshot: state.into(),
                task_state: Some(state.into()),
                worktree_json: Some(serde_json::to_string(worktree).unwrap()),
                ..Default::default()
            },
            1,
        )
        .unwrap();
}

#[cfg(test)]
#[tokio::test]
async fn finalized_legacy_removal_still_requires_container_and_matching_common_directory() {
    use prefrontal_core::manager::ManagerTaskStore;

    let (mut config, store, mut worktree) = legacy_removal_fixture();
    let authority = legacy_authority(&worktree.repo_root, None);
    store
        .save_module_config("root_admission_required:project:pj-openai-auth", "true", 1)
        .unwrap();
    let outside = prefrontal_test_support::ScratchDir::new("legacy-removal-other-container");
    let original_container = config.root.replace(outside.to_string_lossy().into_owned());
    let refusal = verify_removal(
        authority,
        Arc::clone(&store),
        &config,
        LEGACY_REMOVAL_TASK,
        &worktree,
        RemovalKind::Checkout,
    )
    .await
    .unwrap_err();
    assert_eq!(refusal.code, "root_identity_unverifiable");

    config.root = original_container;
    let (_, other_store, other_repo, _) = fixture();
    worktree.repo_root = other_repo.repo_root;
    record_finalized_legacy_removal_task(&other_store, &worktree);
    let refusal = removal::verify_legacy_removal(
        &other_store,
        &config,
        LEGACY_REMOVAL_TASK,
        &worktree,
        RemovalKind::Checkout,
    )
    .unwrap_err();
    assert_eq!(refusal.code, "root_replaced");
}

#[cfg(test)]
#[tokio::test]
async fn recorded_binding_is_not_downgraded_during_legacy_wire_rollback() {
    let (_temp, store, worktree, _) = fixture();
    let authority = legacy_authority(&worktree.repo_root, None);
    assert_eq!(
        verify(authority.as_ref(), store.as_ref(), &worktree, true)
            .await
            .unwrap_err()
            .code,
        "execution_binding_unverifiable"
    );
}

#[cfg(test)]
#[tokio::test]
async fn legacy_wire_unknown_root_count_refuses_retryably() {
    let (_temp, store, mut worktree, _) = fixture();
    worktree.execution_binding = None;
    let mut authority = legacy_authority(&worktree.repo_root, None);
    Arc::get_mut(&mut authority).unwrap().enumeration =
        Err(crate::projects_consumer::UnavailableCause::Transport);
    let consumer = crate::projects_consumer::SharedProjectsConsumer::new(authority.clone());
    let admission = crate::task_lifecycle::launch_admission::admit(
        &consumer,
        &worktree.repo_root,
        None,
        true,
        false,
        None,
        false,
    )
    .await;
    assert!(admission
        .unwrap_err()
        .contains("project_identity_unavailable"));
    assert_eq!(
        verify(authority.as_ref(), store.as_ref(), &worktree, true)
            .await
            .unwrap_err()
            .code,
        "project_identity_unavailable"
    );
}

/// A registry connection answered by an I/O task that the dial spawned on
/// whichever runtime ran it, as the real daemon connection's reader is. When
/// that runtime is dropped the task dies and every later call fails.
#[cfg(test)]
struct TaskBackedLink {
    requests: tokio::sync::mpsc::UnboundedSender<tokio::sync::oneshot::Sender<Vec<u8>>>,
}

#[cfg(test)]
impl crate::projects_consumer::RegistryLink for TaskBackedLink {
    fn call(
        &self,
        _: Vec<u8>,
        _: Duration,
    ) -> Pin<
        Box<
            dyn Future<Output = Result<Vec<u8>, crate::projects_consumer::RegistryCallError>>
                + Send
                + '_,
        >,
    > {
        let gone = || {
            crate::projects_consumer::RegistryCallError::Transport("connection task gone".into())
        };
        let (reply, answer) = tokio::sync::oneshot::channel();
        let sent = self.requests.send(reply);
        Box::pin(async move {
            sent.map_err(|_| gone())?;
            answer.await.map_err(|_| gone())
        })
    }

    fn registry_in_catalog(
        &self,
    ) -> Pin<
        Box<
            dyn Future<Output = Result<crate::projects_consumer::RegistryCatalogAnswer, String>>
                + Send
                + '_,
        >,
    > {
        Box::pin(async { Err("not used by binding verification".into()) })
    }
}

#[cfg(test)]
struct TaskBackedDialer {
    reply: Vec<u8>,
    dials: std::sync::atomic::AtomicUsize,
}

#[cfg(test)]
impl crate::projects_consumer::RegistryDialer for TaskBackedDialer {
    fn dial(
        &self,
    ) -> Pin<
        Box<
            dyn Future<Output = Result<Arc<dyn crate::projects_consumer::RegistryLink>, String>>
                + Send
                + '_,
        >,
    > {
        self.dials.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let reply = self.reply.clone();
        Box::pin(async move {
            let (requests, mut incoming) =
                tokio::sync::mpsc::unbounded_channel::<tokio::sync::oneshot::Sender<Vec<u8>>>();
            tokio::spawn(async move {
                while let Some(answer) = incoming.recv().await {
                    let _ = answer.send(reply.clone());
                }
            });
            Ok(Arc::new(TaskBackedLink { requests })
                as Arc<dyn crate::projects_consumer::RegistryLink>)
        })
    }
}

#[cfg(test)]
fn task_backed_consumer(reply: &Value) -> (Arc<dyn ProjectsConsumer>, Arc<TaskBackedDialer>) {
    let dialer = Arc::new(TaskBackedDialer {
        reply: serde_json::to_vec(reply).unwrap(),
        dials: Default::default(),
    });
    let consumer = crate::projects_consumer::LazyProjectsConsumer::with_dialer(
        Arc::clone(&dialer) as Arc<dyn crate::projects_consumer::RegistryDialer>,
        Arc::new(|_: &str| {}),
    );
    (Arc::new(consumer), dialer)
}

/// The lazy projects consumer caches the connection the first verification
/// dials. Synchronous verification must run on a runtime that outlives the
/// call, or the cached connection's I/O task dies with it and the next caller
/// is refused. Covers every context synchronous callers run in.
#[cfg(test)]
#[test]
fn sync_verification_keeps_the_registry_connection_it_dials_usable() {
    let (_temp, store, worktree, reply) = fixture_with_reply();
    let twice = |consumer: Arc<dyn ProjectsConsumer>,
                 store: Arc<prefrontal_core_store::AlfonsoCoreStore>,
                 worktree: TaskWorktree| {
        [(); 2].map(|_| verify_sync(Arc::clone(&consumer), Arc::clone(&store), &worktree, false))
    };
    let multi_thread = || {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap()
    };
    let contexts: [(
        &str,
        &dyn Fn(Arc<dyn ProjectsConsumer>) -> [Result<(), BindingRefusal>; 2],
    ); 4] = [
        ("no runtime", &|consumer| {
            twice(consumer, Arc::clone(&store), worktree.clone())
        }),
        ("current-thread runtime", &|consumer| {
            let (store, worktree) = (Arc::clone(&store), worktree.clone());
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(async move { twice(consumer, store, worktree) })
        }),
        ("multi-thread worker", &|consumer| {
            let (store, worktree) = (Arc::clone(&store), worktree.clone());
            let runtime = multi_thread();
            let task = runtime.spawn(async move { twice(consumer, store, worktree) });
            runtime.block_on(task).unwrap()
        }),
        ("multi-thread blocking pool", &|consumer| {
            let (store, worktree) = (Arc::clone(&store), worktree.clone());
            let runtime = multi_thread();
            let task = runtime.spawn_blocking(move || twice(consumer, store, worktree));
            runtime.block_on(task).unwrap()
        }),
    ];
    for (context, run) in contexts {
        let (consumer, dialer) = task_backed_consumer(&reply);
        assert_eq!(run(consumer), [Ok(()), Ok(())], "{context}");
        assert_eq!(
            dialer.dials.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "{context}: the second verification must reuse the cached connection"
        );
    }
}

/// Answers only after a task queued on the caller's runtime has run.
#[cfg(test)]
struct GatedAuthority {
    answer: ProjectAdmission,
    gate: Arc<tokio::sync::Notify>,
}

#[cfg(test)]
impl ProjectsConsumer for GatedAuthority {
    fn resolve_admission<'a>(
        &'a self,
        _: &'a str,
        _: Option<&'a ExecutionBinding>,
    ) -> Pin<Box<dyn Future<Output = ProjectAdmission> + Send + 'a>> {
        Box::pin(async move {
            self.gate.notified().await;
            self.answer.clone()
        })
    }
    fn resolve<'a>(
        &'a self,
        _: &'a str,
    ) -> Pin<Box<dyn Future<Output = Option<ProjectsResolveResult>> + Send + 'a>> {
        Box::pin(async { None })
    }

    fn is_connected(&self) -> bool {
        true
    }
}

/// Synchronous verification on the runtime's only worker must not stall the
/// tasks queued behind it: the authority answers only after such a task runs.
#[cfg(test)]
#[test]
fn sync_verification_on_a_runtime_worker_lets_queued_tasks_run() {
    let (_temp, store, worktree, answer) = fixture();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let gate = Arc::new(tokio::sync::Notify::new());
    let consumer: Arc<dyn ProjectsConsumer> = Arc::new(GatedAuthority {
        answer,
        gate: Arc::clone(&gate),
    });
    let task = runtime.spawn(async move {
        // Queued on this worker; it runs only if the worker is not held by
        // the synchronous call below.
        tokio::spawn(async move { gate.notify_one() });
        verify_sync(consumer, store, &worktree, false)
    });
    let result = runtime.block_on(task).unwrap();
    assert_eq!(result, Ok(()));
}
