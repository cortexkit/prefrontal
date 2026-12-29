//! Source-root admission before task planning, adoption, or host effects.
pub use prefrontal_ground::launch_admission::*;

#[cfg(any(test, feature = "test-support"))]
pub mod tests {
    use super::*;
    use crate::projects_consumer::*;
    use serde_json::{json, Value};
    use std::path::{Path, PathBuf};
    use std::{
        future::Future,
        pin::Pin,
        sync::{Arc, Mutex},
    };

    /// Older lifecycle fixtures exercise scheduling, not registry outages. Their
    /// authority explicitly approves one root.
    pub struct SingleRootAuthority;
    pub struct FixtureRootAuthority(pub String, pub Option<bool>);

    pub fn fixture_root_record(root: String, approved: bool) -> ProjectRootRecord {
        ProjectRootRecord {
            root,
            replaced_roots: Vec::new(),
            remotes: Vec::new(),
            identity: Some(RootIdentity::Bound),
            incarnation: Some(RootIncarnation {
                kind: "token".into(),
                value: "0".repeat(64),
            }),
            registration_epoch: Some("fixture-epoch".into()),
            approval: Some(RootApproval {
                state: if approved { "approved" } else { "unapproved" }.into(),
                journal_seq: approved.then_some(1),
            }),
        }
    }

    #[cfg(test)]
    #[test]
    fn sticky_root_markers_do_not_reenter_the_writer_for_unchanged_censuses() {
        use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ScratchDir};

        let scratch = ScratchDir::new("sticky-root-census");
        let store = open_migrated_for_tests(&dev_descriptor(
            "sticky-root-census",
            scratch.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        let census = |project| {
            let roots = (1..=3)
                .map(|root| format!("/fixture/project-{project}/root-{root}"))
                .collect::<Vec<_>>();
            ProjectScope {
                root_records: Some(
                    roots
                        .iter()
                        .cloned()
                        .map(|r| fixture_root_record(r, true))
                        .collect(),
                ),
                roots,
                ..Default::default()
            }
        };
        let run_census = |now| {
            for project in 1..=3 {
                remember_root_approval_policy(
                    &store,
                    &format!("project-{project}"),
                    &census(project),
                    now,
                )
                .unwrap();
            }
        };
        let writers = store.writer_access_call_count();
        run_census(1);
        assert_eq!(store.writer_access_call_count() - writers, 3);

        let before = store.connection_access_call_count();
        let writers = store.writer_access_call_count();
        run_census(30_001);
        run_census(30_002);
        assert_eq!(store.writer_access_call_count() - writers, 0);
        assert_eq!(store.connection_access_call_count() - before, 6);
        for project in 1..=3 {
            let project_id = format!("project-{project}");
            assert!(
                root_admission_is_sticky(&store, "/fixture/unlisted", Some(&project_id)).unwrap()
            );
            for root in census(project).roots {
                assert!(root_admission_is_sticky(&store, &root, None).unwrap());
            }
        }
    }

    impl ProjectsConsumer for FixtureRootAuthority {
        fn resolve<'a>(
            &'a self,
            _: &'a str,
        ) -> futures_util::future::BoxFuture<'a, Option<ProjectsResolveResult>> {
            Box::pin(async { None })
        }
        fn resolve_admission<'a>(
            &'a self,
            query: &'a str,
            _: Option<&'a ExecutionBinding>,
        ) -> futures_util::future::BoxFuture<'a, ProjectAdmission> {
            Box::pin(async move {
                ProjectAdmission::Resolved {
                    project_id: self.0.clone(),
                    via: ProjectResolveVia::Registered,
                    gone: Some(false),
                    workspace_root: None,
                    scope: ProjectScope {
                        matched_root: Some(query.into()),
                        roots: vec![query.into()],
                        root_records: self
                            .1
                            .map(|approved| vec![fixture_root_record(query.into(), approved)]),
                        ..Default::default()
                    },
                }
            })
        }
        fn is_connected(&self) -> bool {
            true
        }
    }

    impl ProjectsConsumer for SingleRootAuthority {
        fn resolve_admission<'a>(
            &'a self,
            query: &'a str,
            _: Option<&'a ExecutionBinding>,
        ) -> Pin<Box<dyn Future<Output = ProjectAdmission> + Send + 'a>> {
            Box::pin(async move {
                let root = checkout(query)
                    .map(|(top, _)| top.to_string_lossy().into_owned())
                    .unwrap_or_else(|_| query.into());
                ProjectAdmission::Resolved {
                    project_id: "pj-single-fixture".into(),
                    via: ProjectResolveVia::Registered,
                    gone: Some(false),
                    workspace_root: None,
                    scope: ProjectScope {
                        matched_root: Some(root.clone()),
                        roots: vec![root.clone()],
                        root_records: Some(vec![fixture_root_record(root, true)]),
                        ..Default::default()
                    },
                }
            })
        }
        fn resolve<'a>(
            &'a self,
            canonical_root: &'a str,
        ) -> Pin<Box<dyn Future<Output = Option<ProjectsResolveResult>> + Send + 'a>> {
            Box::pin(async move {
                Path::new(canonical_root)
                    .is_dir()
                    .then(|| ProjectsResolveResult {
                        project_id: "pj-single-fixture".into(),
                        workspace_id: None,
                        via: Some("registered".into()),
                        generation: Some(1),
                        workspace_root: None,
                        implicit: None,
                    })
            })
        }

        fn is_connected(&self) -> bool {
            true
        }
    }

    pub struct Authority {
        pub reply: Mutex<Value>,
        pub unavailable: Mutex<bool>,
        pub attach_error: Mutex<Option<AttachmentError>>,
        pub attachments: Mutex<Vec<(ExecutionBinding, String)>>,
        pub binding_status_override: Mutex<Option<BindingStatus>>,
        pub containment: Mutex<Option<(String, String)>>,
        pub revoke_after: Mutex<Option<usize>>,
        pub foreign_root: Mutex<Option<String>>,
        pub reads: std::sync::atomic::AtomicUsize,
    }
    impl ProjectsConsumer for Authority {
        fn attach_derived_parent<'a>(
            &'a self,
            binding: &'a ExecutionBinding,
            container: &'a str,
        ) -> Pin<Box<dyn Future<Output = Result<(), AttachmentError>> + Send + 'a>> {
            Box::pin(async move {
                assert!(Path::new(container).is_dir());
                self.attachments
                    .lock()
                    .unwrap()
                    .push((binding.clone(), container.to_string()));
                match self.attach_error.lock().unwrap().clone() {
                    Some(error) => Err(error),
                    None => Ok(()),
                }
            })
        }
        fn resolve_admission<'a>(
            &'a self,
            query: &'a str,
            binding: Option<&'a ExecutionBinding>,
        ) -> Pin<Box<dyn Future<Output = ProjectAdmission> + Send + 'a>> {
            Box::pin(async move {
                if *self.unavailable.lock().unwrap() {
                    return ProjectAdmission::Unavailable {
                        cause: UnavailableCause::Transport,
                    };
                }
                let mut reply = self.reply.lock().unwrap().clone();
                let count = self
                    .reads
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
                    + 1;
                if self
                    .revoke_after
                    .lock()
                    .unwrap()
                    .is_some_and(|limit| count > limit)
                {
                    for record in reply["result"]["rootRecords"].as_array_mut().unwrap() {
                        record["approval"] = json!({"state":"unapproved","journalSeq":null});
                    }
                }
                let records = reply["result"]["rootRecords"].as_array().unwrap();
                if let Some((worktree, source)) = self
                    .containment
                    .lock()
                    .unwrap()
                    .as_ref()
                    .filter(|(w, _)| Path::new(query).starts_with(w))
                {
                    let mut value: Value = serde_json::from_str(include_str!(
                        "../../../prefrontal-core-module/tests/fixtures/entorhinal-goldens/resolve-containment.json"
                    ))
                    .unwrap();
                    value["result"]["matchedRoot"] = json!(worktree);
                    value["result"]["sourceRoot"] = json!(source);
                    value["result"]["rootRecords"] = json!([records
                        .iter()
                        .find(|r| r["root"] == *source)
                        .unwrap()
                        .clone()]);
                    value["result"]["rootRecords"][0]["root"] = json!(worktree);
                    let ProjectAdmission::Resolved { mut scope, .. } =
                        decode_admission_fixture(value)
                    else {
                        panic!("containment fixture must resolve");
                    };
                    scope.binding_status = binding.map(|_| {
                        self.binding_status_override
                            .lock()
                            .unwrap()
                            .clone()
                            .unwrap_or(BindingStatus::Active)
                    });
                    return ProjectAdmission::Resolved {
                        project_id: "pj-openai-auth".into(),
                        via: ProjectResolveVia::Containment,
                        gone: Some(false),
                        workspace_root: None,
                        scope,
                    };
                }
                let Some(record) = records
                    .iter()
                    .find(|r| Path::new(query).starts_with(r["root"].as_str().unwrap()))
                else {
                    return ProjectAdmission::NotAProject { gone: None };
                };
                let ProjectAdmission::Resolved { mut scope, .. } =
                    decode_admission_fixture(reply.clone())
                else {
                    panic!("registered-root fixture must resolve");
                };
                scope.matched_root = Some(record["root"].as_str().unwrap().into());
                scope.canonical_root = Some(query.into());
                scope.binding_status = binding.map(|_| {
                    self.binding_status_override
                        .lock()
                        .unwrap()
                        .clone()
                        .unwrap_or(BindingStatus::Active)
                });
                let foreign =
                    self.foreign_root.lock().unwrap().as_deref() == scope.matched_root.as_deref();
                if foreign {
                    scope
                        .root_records
                        .as_mut()
                        .unwrap()
                        .retain(|r| Some(&r.root) == scope.matched_root.as_ref());
                }
                ProjectAdmission::Resolved {
                    project_id: if foreign {
                        "pj-foreign"
                    } else {
                        "pj-openai-auth"
                    }
                    .into(),
                    via: ProjectResolveVia::Registered,
                    gone: Some(false),
                    workspace_root: None,
                    scope,
                }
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
    static NEXT_FIXTURE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    pub struct Fixture {
        pub dir: PathBuf,
        pub home: String,
        pub second: String,
        pub authority: Arc<Authority>,
        pub consumer: SharedProjectsConsumer,
    }
    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }
    fn git(root: &Path, args: &[&str]) {
        let output = prefrontal_process::native_git_command()
            .current_dir(root)
            .args(args)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{:?}: {}",
            args,
            String::from_utf8_lossy(&output.stderr)
        );
    }
    impl Fixture {
        pub fn new() -> Self {
            // Tests cut linked worktrees from these repositories; keep their Git admin paths short on Windows.
            let dir = prefrontal_test_support::scratch_root().join(format!(
                "ra-{:x}-{:x}",
                std::process::id(),
                NEXT_FIXTURE.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            ));
            std::fs::create_dir_all(&dir).unwrap();
            // The registry names roots without the prefix of Windows' canonical paths.
            let dir = std::fs::canonicalize(dir).unwrap();
            let dir = prefrontal_process::strip_windows_verbatim_prefix(&dir).into_owned();
            let home = dir.join("home");
            let second = dir.join("second");
            let mut reply: Value = serde_json::from_str(include_str!(
                "../../../prefrontal-core-module/tests/fixtures/entorhinal-goldens/resolve-root.json"
            ))
            .unwrap();
            for (i, root) in [&second, &home].iter().enumerate() {
                std::fs::create_dir_all(root).unwrap();
                assert!(
                    !root.join(".git").exists(),
                    "fixture must not reuse a Git repository"
                );
                git(root, &["init", "-q"]);
                git(
                    root,
                    &[
                        "-c",
                        "user.name=Test",
                        "-c",
                        "user.email=test@example.test",
                        "commit",
                        "--allow-empty",
                        "-qm",
                        "base",
                    ],
                );
                let record = &mut reply["result"]["rootRecords"][i];
                record["root"] = json!(root.to_str().unwrap());
                std::fs::write(
                    root.join(".git/cortexkit-root-incarnation"),
                    format!("{}\n", record["incarnation"]["value"].as_str().unwrap()),
                )
                .unwrap();
            }
            let authority = Arc::new(Authority {
                reply: Mutex::new(reply),
                unavailable: Mutex::new(false),
                attach_error: Mutex::new(None),
                attachments: Mutex::new(Vec::new()),
                binding_status_override: Mutex::new(None),
                containment: Mutex::new(None),
                revoke_after: Mutex::new(None),
                foreign_root: Mutex::new(None),
                reads: std::sync::atomic::AtomicUsize::new(0),
            });
            Self {
                dir,
                home: home.to_string_lossy().into_owned(),
                second: second.to_string_lossy().into_owned(),
                consumer: SharedProjectsConsumer::new(authority.clone()),
                authority,
            }
        }
        pub fn approve_second(&self) {
            self.authority.reply.lock().unwrap()["result"]["rootRecords"][0]["approval"] =
                json!({"state":"approved", "journalSeq":8});
        }
        pub async fn launch(&self, root: &str) -> Result<Option<Admission>, String> {
            admit(&self.consumer, root, None, true, false, None, false).await
        }
    }

    #[cfg(test)]
    async fn single_root_parent_binding(f: &Fixture) -> ExecutionBinding {
        {
            let mut reply = f.authority.reply.lock().unwrap();
            reply["result"]["rootRecords"]
                .as_array_mut()
                .unwrap()
                .remove(0);
        }
        let admission = f.launch(&f.home).await.unwrap().unwrap();
        assert!(!admission.gated);
        admission.binding.unwrap()
    }

    #[cfg(test)]
    async fn assert_admitted_layout(f: &Fixture, root: &str, common: &Path) {
        let admission = f.launch(root).await.unwrap().unwrap();
        assert_eq!(admission.source, root);
        assert_eq!(admission.registered_root, root);
        let binding = admission.binding.unwrap();
        // The binding keeps Windows' canonical spelling, so compare the folders themselves.
        assert_eq!(
            Path::new(&binding.common_dir).canonicalize().unwrap(),
            common.canonicalize().unwrap()
        );
        verify_git_identity(root, &binding).unwrap();
    }

    #[cfg(test)]
    #[tokio::test]
    async fn git_layout_admits_separate_git_dir() {
        let f = Fixture::new();
        let admin = f.dir.join("separate-admin");
        git(
            Path::new(&f.home),
            &[
                "init",
                "-q",
                "--separate-git-dir",
                &prefrontal_process::git_path_str(admin.to_str().unwrap()),
            ],
        );
        assert!(Path::new(&f.home).join(".git").is_file());
        assert!(!admin.join("commondir").exists());
        assert_admitted_layout(&f, &f.home, &admin).await;
    }

    #[cfg(test)]
    #[tokio::test]
    async fn git_layout_admits_submodule() {
        let f = Fixture::new();
        let superproject = f.dir.join("superproject");
        std::fs::create_dir(&superproject).unwrap();
        git(&superproject, &["init", "-q"]);
        git(
            &superproject,
            &[
                "-c",
                "protocol.file.allow=always",
                "submodule",
                "add",
                "--name",
                "admitted",
                &prefrontal_process::git_path_str(&f.home),
                "module",
            ],
        );
        let root = superproject.join("module");
        let admin = superproject.join(".git/modules/admitted");
        assert!(root.join(".git").is_file());
        assert!(!admin.join("commondir").exists());
        std::fs::copy(
            Path::new(&f.home).join(".git/cortexkit-root-incarnation"),
            admin.join("cortexkit-root-incarnation"),
        )
        .unwrap();
        f.authority.reply.lock().unwrap()["result"]["rootRecords"][1]["root"] = json!(root);
        assert_admitted_layout(&f, root.to_str().unwrap(), &admin).await;
    }

    #[cfg(test)]
    #[tokio::test]
    async fn git_layout_admits_plain_checkout() {
        let f = Fixture::new();
        single_root_parent_binding(&f).await;
        assert_admitted_layout(&f, &f.home, &Path::new(&f.home).join(".git")).await;
    }

    #[cfg(test)]
    #[tokio::test]
    async fn git_layout_admits_linked_worktree() {
        let f = Fixture::new();
        let root = f.dir.join("linked");
        git(
            Path::new(&f.home),
            &[
                "worktree",
                "add",
                "--detach",
                &prefrontal_process::git_path_str(root.to_str().unwrap()),
            ],
        );
        f.authority.reply.lock().unwrap()["result"]["rootRecords"][1]["root"] = json!(root);
        assert_admitted_layout(&f, root.to_str().unwrap(), &Path::new(&f.home).join(".git")).await;
    }

    #[cfg(test)]
    #[tokio::test]
    async fn git_layout_admits_worker_pool_worktree() {
        let f = Fixture::new();
        let binding = f.launch(&f.home).await.unwrap().unwrap().binding.unwrap();
        let pool = f.dir.join("pool");
        std::fs::create_dir(&pool).unwrap();
        let root = pool.join("slot-layout");
        crate::worktree::materialize_pool_worktree(
            &f.home,
            root.to_str().unwrap(),
            "ck-pool/layout",
            "HEAD",
        )
        .unwrap();
        *f.authority.containment.lock().unwrap() =
            Some((root.to_string_lossy().into_owned(), f.home.clone()));
        let admission = admit(
            &f.consumer,
            root.to_str().unwrap(),
            None,
            true,
            true,
            Some(&binding),
            true,
        )
        .await
        .unwrap()
        .unwrap();
        assert!(root.join(".git").is_file());
        assert_eq!(admission.source, root.to_str().unwrap());
        assert_eq!(admission.registered_root, f.home);
        assert_eq!(admission.binding.as_ref(), Some(&binding));
        verify_git_identity(root.to_str().unwrap(), &binding).unwrap();
    }

    #[cfg(test)]
    #[tokio::test]
    async fn git_layout_admits_multi_root_project() {
        let f = Fixture::new();
        f.approve_second();
        for root in [&f.home, &f.second] {
            assert!(f.launch(root).await.unwrap().unwrap().gated);
            assert_admitted_layout(&f, root, &Path::new(root).join(".git")).await;
        }
    }

    #[cfg(test)]
    #[tokio::test]
    async fn single_root_inherited_stale_epoch_refuses_admission() {
        let f = Fixture::new();
        let parent = single_root_parent_binding(&f).await;
        assert!(admit(
            &f.consumer,
            &f.home,
            None,
            true,
            false,
            Some(&parent),
            false
        )
        .await
        .is_ok());
        f.authority.reply.lock().unwrap()["result"]["rootRecords"][0]["registrationEpoch"] =
            json!("new-single-root-epoch");
        let error = admit(
            &f.consumer,
            &f.home,
            None,
            true,
            false,
            Some(&parent),
            false,
        )
        .await
        .unwrap_err();
        assert!(error.contains("execution_binding_unverifiable"), "{error}");
    }

    #[cfg(test)]
    #[tokio::test]
    async fn single_root_inherited_retired_binding_refuses_admission() {
        let f = Fixture::new();
        let parent = single_root_parent_binding(&f).await;
        assert!(admit(
            &f.consumer,
            &f.home,
            None,
            true,
            false,
            Some(&parent),
            false
        )
        .await
        .is_ok());
        *f.authority.binding_status_override.lock().unwrap() = Some(BindingStatus::Retired);
        let error = admit(
            &f.consumer,
            &f.home,
            None,
            true,
            false,
            Some(&parent),
            false,
        )
        .await
        .unwrap_err();
        assert!(error.contains("execution_binding_unverifiable"), "{error}");
    }

    #[cfg(test)]
    #[tokio::test]
    async fn single_root_inherited_missing_worktree_admin_refuses_admission() {
        let f = Fixture::new();
        let parent = single_root_parent_binding(&f).await;
        let nested = f.dir.join("nested-parent");
        git(
            Path::new(&f.home),
            &[
                "worktree",
                "add",
                "--detach",
                &prefrontal_process::git_path_str(nested.to_str().unwrap()),
            ],
        );
        *f.authority.containment.lock().unwrap() =
            Some((nested.to_string_lossy().into_owned(), f.home.clone()));
        assert!(admit(
            &f.consumer,
            nested.to_str().unwrap(),
            None,
            true,
            true,
            Some(&parent),
            false
        )
        .await
        .is_ok());
        let pointer = std::fs::read_to_string(nested.join(".git")).unwrap();
        let admin = Path::new(pointer.trim().strip_prefix("gitdir: ").unwrap());
        std::fs::remove_file(admin.join("commondir")).unwrap();
        let error = admit(
            &f.consumer,
            nested.to_str().unwrap(),
            None,
            true,
            true,
            Some(&parent),
            false,
        )
        .await
        .unwrap_err();
        assert!(
            error.contains("root_identity_unverifiable")
                && error.contains("linked worktree admin is missing commondir"),
            "{error}"
        );
    }

    #[cfg(test)]
    #[tokio::test]
    async fn single_root_inherited_changed_common_dir_refuses_admission() {
        let f = Fixture::new();
        let parent = single_root_parent_binding(&f).await;
        let nested = f.dir.join("nested-parent");
        git(
            Path::new(&f.home),
            &[
                "worktree",
                "add",
                "--detach",
                &prefrontal_process::git_path_str(nested.to_str().unwrap()),
            ],
        );
        *f.authority.containment.lock().unwrap() =
            Some((nested.to_string_lossy().into_owned(), f.home.clone()));
        assert!(admit(
            &f.consumer,
            nested.to_str().unwrap(),
            None,
            true,
            true,
            Some(&parent),
            false
        )
        .await
        .is_ok());
        let pointer = std::fs::read_to_string(nested.join(".git")).unwrap();
        let admin = Path::new(pointer.trim().strip_prefix("gitdir: ").unwrap());
        std::fs::write(
            admin.join("commondir"),
            Path::new(&f.second)
                .join(".git")
                .to_string_lossy()
                .as_bytes(),
        )
        .unwrap();
        let error = admit(
            &f.consumer,
            nested.to_str().unwrap(),
            None,
            true,
            true,
            Some(&parent),
            false,
        )
        .await
        .unwrap_err();
        assert!(error.contains("root_replaced"), "{error}");
    }

    #[cfg(test)]
    #[tokio::test]
    async fn single_root_project_launch_requires_current_approval() {
        let f = Fixture::new();
        {
            let mut reply = f.authority.reply.lock().unwrap();
            reply["result"]["rootRecords"]
                .as_array_mut()
                .unwrap()
                .remove(0);
            reply["result"]["rootRecords"][0]["approval"] =
                json!({"state":"unapproved", "journalSeq":null});
        }
        let error = f.launch(&f.home).await.unwrap_err();
        assert!(error.contains("root_not_approved"), "{error}");

        f.authority.reply.lock().unwrap()["result"]["rootRecords"][0]["approval"] =
            json!({"state":"approved", "journalSeq":1});
        let a = f.launch(&f.home).await.unwrap().unwrap();
        assert!(!a.gated);
        assert!(a.binding.is_some());
        assert_eq!(a.source, f.home);
    }

    #[tokio::test]
    async fn missing_single_root_approval_returns_retryable_unavailable() {
        let dir = prefrontal_test_support::ScratchDir::new("missing-approval");
        let root = dir.path().to_str().unwrap();
        let consumer = SharedProjectsConsumer::new(Arc::new(FixtureRootAuthority(
            "pj-single-fixture".into(),
            None,
        )));
        let error = admit(&consumer, root, None, true, false, None, false)
            .await
            .unwrap_err();
        assert_eq!(manager_error(error).code, "project_identity_unavailable");
    }

    #[cfg(test)]
    #[tokio::test]
    async fn adding_a_second_root_gates_the_home_root_too() {
        let f = Fixture::new();
        f.authority.reply.lock().unwrap()["result"]["rootRecords"][1]["approval"] =
            json!({"state":"unapproved","journalSeq":null});
        assert!(f
            .launch(&f.home)
            .await
            .unwrap_err()
            .contains("root_not_approved"));
    }
    #[cfg(test)]
    #[tokio::test]
    async fn default_launch_in_unapproved_second_root_is_refused() {
        let f = Fixture::new();
        let error = f.launch(&f.second).await.unwrap_err();
        assert!(
            error.contains("root_not_approved")
                && error.contains("binding=bound")
                && error.contains("approval=unapproved")
                && error.contains(&format!("ck projects approve \"{}\"", f.second))
        );
    }
    #[cfg(test)]
    #[tokio::test]
    async fn default_launch_refuses_removed_root_and_authority_outage() {
        let f = Fixture::new();
        f.authority.reply.lock().unwrap()["result"]["rootRecords"]
            .as_array_mut()
            .unwrap()
            .remove(0);
        assert!(f
            .launch(&f.second)
            .await
            .unwrap_err()
            .contains("root_not_in_project"));
        *f.authority.unavailable.lock().unwrap() = true;
        assert!(f
            .launch(&f.home)
            .await
            .unwrap_err()
            .contains("project_identity_unavailable"));
    }
    #[cfg(test)]
    #[tokio::test]
    async fn target_root_on_non_worktree_agent_is_refused() {
        let f = Fixture::new();
        assert!(admit(
            &f.consumer,
            &f.home,
            Some(&f.home),
            false,
            false,
            None,
            false
        )
        .await
        .unwrap_err()
        .contains("target_root_on_non_worktree_agent"));
    }
    #[cfg(test)]
    #[tokio::test]
    async fn nested_launch_refuses_explicit_repo_root() {
        let f = Fixture::new();
        assert!(
            admit(&f.consumer, &f.home, Some(&f.home), true, true, None, false)
                .await
                .unwrap_err()
                .contains("nested_launch_explicit_root")
        );
    }
    #[cfg(test)]
    #[tokio::test]
    async fn registered_subfolder_cannot_authorize_repository_ancestor() {
        let f = Fixture::new();
        let sub = Path::new(&f.home).join("sub");
        std::fs::create_dir(&sub).unwrap();
        f.authority.reply.lock().unwrap()["result"]["rootRecords"][1]["root"] = json!(sub);
        assert!(f
            .launch(sub.to_str().unwrap())
            .await
            .unwrap_err()
            .contains("root_not_in_project"));
    }
    #[cfg(test)]
    #[tokio::test]
    async fn nested_launch_reverifies_parent_epoch_and_approval() {
        let f = Fixture::new();
        let binding = f.launch(&f.home).await.unwrap().unwrap().binding.unwrap();
        let worktree = f.dir.join("worker").to_string_lossy().into_owned();
        git(
            Path::new(&f.home),
            &[
                "worktree",
                "add",
                "--detach",
                &prefrontal_process::git_path_str(&worktree),
            ],
        );
        *f.authority.containment.lock().unwrap() = Some((worktree.clone(), f.home.clone()));
        let child = admit(
            &f.consumer,
            &worktree,
            None,
            true,
            true,
            Some(&binding),
            true,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(child.source, worktree);
        assert_eq!(child.binding.as_ref(), Some(&binding));
        f.authority.reply.lock().unwrap()["result"]["rootRecords"][1]["registrationEpoch"] =
            json!("new-epoch");
        assert!(admit(
            &f.consumer,
            &worktree,
            None,
            true,
            true,
            Some(&binding),
            true
        )
        .await
        .unwrap_err()
        .contains("execution_binding_unverifiable"));
        f.authority.reply.lock().unwrap()["result"]["rootRecords"][1]["approval"] =
            json!({"state":"unapproved","journalSeq":null});
        assert!(admit(
            &f.consumer,
            &worktree,
            None,
            true,
            true,
            Some(&binding),
            true
        )
        .await
        .unwrap_err()
        .contains("root_not_approved"));
    }
    #[cfg(test)]
    #[tokio::test]
    async fn explicit_target_in_another_registered_project_is_refused() {
        let f = Fixture::new();
        f.approve_second();
        *f.authority.foreign_root.lock().unwrap() = Some(f.second.clone());
        let refusal = admit(
            &f.consumer,
            &f.home,
            Some(&f.second),
            true,
            false,
            None,
            false,
        )
        .await
        .unwrap_err();
        assert!(refusal.starts_with("root_not_in_project: "), "{refusal}");
        // Another project's root: approving it can't help, so the refusal names
        // both projects and the real options instead of the approve remedy.
        assert!(refusal.contains("belongs to project "), "{refusal}");
        assert!(
            refusal.contains("not to this session's project "),
            "{refusal}"
        );
        assert!(refusal.contains("allow_paths"), "{refusal}");
        assert!(!refusal.contains("ck projects approve"), "{refusal}");
    }

    #[cfg(test)]
    #[tokio::test]
    async fn a_folder_of_another_project_is_not_sent_to_approval() {
        let f = Fixture::new();
        f.approve_second();
        let owner = require_folder_approval(&f.consumer, &f.second, None, false)
            .await
            .unwrap();
        let refusal =
            require_folder_approval(&f.consumer, &f.second, Some("pj-someone-else"), false)
                .await
                .unwrap_err();
        assert_eq!(
            manager_error(refusal.clone()).code,
            "root_not_in_project",
            "{refusal}"
        );
        assert!(refusal.contains("binding=foreign"), "{refusal}");
        assert!(refusal.contains(&format!("owner={owner}")), "{refusal}");
        assert!(refusal.contains("expected=pj-someone-else"), "{refusal}");
        assert!(!refusal.contains("ck projects approve"), "{refusal}");
    }

    #[cfg(test)]
    #[tokio::test]
    async fn explicit_target_records_identity_without_moving_home() {
        let f = Fixture::new();
        f.approve_second();
        let a = admit(
            &f.consumer,
            &f.home,
            Some(&f.second),
            true,
            false,
            None,
            false,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(a.source, f.second);
        assert_eq!(a.binding.unwrap().root, f.second);
    }
    #[cfg(test)]
    #[tokio::test]
    async fn replaced_token_refuses_admission() {
        let f = Fixture::new();
        std::fs::write(
            Path::new(&f.home).join(".git/cortexkit-root-incarnation"),
            format!("{}\n", "a".repeat(64)),
        )
        .unwrap();
        assert!(f
            .launch(&f.home)
            .await
            .unwrap_err()
            .contains("root_replaced"));
    }
    #[cfg(unix)]
    #[cfg(test)]
    #[tokio::test]
    async fn attachment_container_cannot_escape_configured_pool_root() {
        let f = Fixture::new();
        let binding = f.launch(&f.home).await.unwrap().unwrap().binding.unwrap();
        let pool = f.dir.join("pool");
        std::fs::create_dir(&pool).unwrap();
        let outside = f.dir.join("outside");
        std::fs::create_dir(&outside).unwrap();
        std::os::unix::fs::symlink(
            &outside,
            pool.join(crate::worktree::sha256_hex16(&binding.root)),
        )
        .unwrap();
        let config = crate::worktree::WorktreesConfig {
            root: Some(pool.to_string_lossy().into_owned()),
            ..Default::default()
        };
        assert!(prepare_binding_container(&config, &binding)
            .unwrap_err()
            .contains("container_outside_pool_root"));
        assert_eq!(std::fs::read_dir(outside).unwrap().count(), 0);
    }

    // Windows' own canonical form starts with `\\?\`, which the project registry refuses.
    #[cfg(test)]
    #[tokio::test]
    async fn a_checkout_folder_is_attached_in_the_registrys_spelling() {
        let f = Fixture::new();
        let admission = f.launch(&f.home).await.unwrap().unwrap();
        let binding = admission.binding.unwrap();
        let config = crate::worktree::WorktreesConfig {
            root: Some(f.dir.join("worktrees").to_string_lossy().into_owned()),
            ..Default::default()
        };
        let container = prepare_binding_container(&config, &binding).unwrap();
        for path in [&container, Path::new(&admission.source)] {
            assert!(!path.to_string_lossy().starts_with(r"\\?\"), "{path:?}");
        }
    }

    #[cfg(test)]
    #[tokio::test]
    async fn epoch_container_changes_on_unchanged_checkout_reregistration() {
        let f = Fixture::new();
        let mut binding = f.launch(&f.home).await.unwrap().unwrap().binding.unwrap();
        let config = crate::worktree::WorktreesConfig {
            root: Some(f.dir.join("worktrees").to_string_lossy().into_owned()),
            ..Default::default()
        };
        let old = binding_container(&config, &binding);
        binding.registration_epoch = "new-epoch".into();
        assert_ne!(old, binding_container(&config, &binding));
    }
}
