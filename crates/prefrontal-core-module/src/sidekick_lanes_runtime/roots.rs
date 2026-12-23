use super::*;
use crate::manager_runtime::sidekick_tool::{
    review_inputs::{ReviewInput, ReviewInputs},
    SidekickCallerKind, SidekickToolCaller, WORKER_REQUEST_PREFIX,
};
use crate::sidekick::lanes::{group_refusals, refusal_task_prefix, review, Task};
use prefrontal_core::manager::ManagerTaskStore;

struct SidekickRoster {
    entries: Vec<RosterEntry>,
    projects: Vec<crate::projects_consumer::EnumeratedProject>,
}

fn same_root(left: &Path, right: &Path) -> bool {
    left == right || matches!((left.canonicalize(), right.canonicalize()), (Ok(l), Ok(r)) if l == r)
}

struct WorkerRootDecision {
    binding: Option<PathBuf>,
    directories: Vec<PathBuf>,
}

impl WorkerRootDecision {
    fn refusal_hint(&self) -> String {
        if self.directories.is_empty() {
            return "\n\nNone of the folders this worker's launch approved exists now. Use a registered checkout of the caller's workspace or a linked worktree of one.".into();
        }
        let roots = self
            .directories
            .iter()
            .map(|path| format!("{path:?}"))
            .collect::<Vec<_>>()
            .join(", ");
        format!("\n\nBesides registered checkouts of the caller's workspace and their linked worktrees, this call may use the folders approved at this worker's launch, or folders inside them: {roots}. A review needs the top of a Git checkout.")
    }
}

impl ManagerRuntime {
    /// Admit explicit roots and pin commit reviews before the call can be queued.
    pub(crate) async fn prepare_sidekick_tasks(
        &self,
        caller: &SidekickToolCaller,
        tasks: &[Task],
    ) -> Result<ReviewInputs, String> {
        let checkouts = Arc::default();
        let agent = AgentRootAdmission {
            runtime: self,
            checkouts: &checkouts,
            worker_session: matches!(caller.kind, SidekickCallerKind::Worker)
                .then_some(caller.session.as_str()),
        };
        let checks = tasks.iter().map(|task| {
            let checkouts = &checkouts;
            let agent = &agent;
            async move {
                let Some(root) = task.root() else {
                    return Ok(None);
                };
                match &caller.kind {
                    SidekickCallerKind::Module {
                        project_id: Some(project_id),
                        ..
                    } => {
                        self.admit_module_sidekick_root(root, project_id, true, checkouts)
                            .await
                    }
                    _ => agent
                        .admit(&caller.directory, root, task.lane())
                        .await
                        .map(|(binding, _)| binding),
                }
                .map(Some)
            }
        });
        let admitted = futures_util::future::join_all(checks).await;
        let refusals: Vec<_> = admitted
            .iter()
            .enumerate()
            .filter_map(|(index, result)| result.as_ref().err().map(|refusal| (index + 1, refusal)))
            .collect();
        if let Some((_, first)) = refusals.first() {
            let code = first
                .refusal_code()
                .expect("root admission returns a refusal");
            let text = group_refusals(
                refusals
                    .iter()
                    .map(|(position, refusal)| (*position, refusal.text.as_str())),
            )
            .into_iter()
            .map(|(positions, text)| format!("{}{text}", refusal_task_prefix(&positions)))
            .collect::<Vec<_>>()
            .join("\n\n");
            return Err(format!("{code}: {text}"));
        }
        let pins = tasks
            .iter()
            .zip(admitted)
            .enumerate()
            .filter_map(|(index, (task, root))| {
                let Task::Review { review, .. } = task else {
                    return None;
                };
                if !review::is_revision(review) {
                    return None;
                }
                let checkouts = &checkouts;
                Some(async move {
                    let input = match root.expect("explicit roots were admitted") {
                        Some(root) => pin_review(root, review).await,
                        None => match self.sidekick_review_caller_root(caller, checkouts).await {
                            Ok(root) => pin_review(root, review).await,
                            Err(input) => input,
                        },
                    };
                    (index + 1, input)
                })
            });
        Ok(futures_util::future::join_all(pins)
            .await
            .into_iter()
            .collect())
    }

    async fn sidekick_review_caller_root(
        &self,
        caller: &SidekickToolCaller,
        checkouts: &Arc<Mutex<CheckoutResolver>>,
    ) -> Result<PathBuf, ReviewInput> {
        if let SidekickCallerKind::Module {
            project_id: Some(project_id),
            default_root,
            ..
        } = &caller.kind
        {
            let binding = match default_root {
                Some(root) => root.clone(),
                None => review_caller_binding(&caller.directory, checkouts).await?,
            };
            return self
                .admit_module_task_root(
                    &binding,
                    None,
                    default_root.as_deref(),
                    project_id,
                    checkouts,
                )
                .await
                .map_err(|refusal| ReviewInput::RootRefusal(refusal.text));
        }
        review_caller_binding(&caller.directory, checkouts).await
    }

    async fn admit_module_task_root(
        &self,
        caller_root: &Path,
        explicit: Option<&Path>,
        configured: Option<&Path>,
        project_id: &str,
        checkouts: &Arc<Mutex<CheckoutResolver>>,
    ) -> Result<PathBuf, TaskResult> {
        let root = explicit.or(configured);
        self.admit_module_sidekick_root(
            root.unwrap_or(caller_root),
            project_id,
            root.is_some(),
            checkouts,
        )
        .await
        .map_err(|mut refusal| {
            if explicit.is_none() && configured.is_some() {
                refusal
                    .text
                    .push_str(" This checkout came from the session's params.default_root.");
            }
            refusal
        })
    }

    pub async fn validate_module_sidekick_default_root(
        &self,
        project_id: &str,
        root: &Path,
    ) -> Result<(), subc_protocol::ErrorBody> {
        self.admit_module_sidekick_root(root, project_id, true, &Default::default())
            .await
            .map(|_| ())
            .map_err(|refusal| {
                crate::tool_provider_errors::invalid_request(
                    crate::forwarding_provider::SIDEKICK_DEFAULT_ROOT_FIELD,
                    format!("params.default_root can't be used: {}", refusal.text),
                )
            })
    }

    async fn admit_module_sidekick_root(
        &self,
        candidate: &Path,
        project_id: &str,
        explicit: bool,
        checkouts: &Arc<Mutex<CheckoutResolver>>,
    ) -> Result<PathBuf, TaskResult> {
        let roster = self
            .sidekick_roster(candidate, Some(project_id))
            .await
            .map_err(|_| {
                TaskResult::refused(
                "root_lookup_unavailable",
                "Prefrontal couldn't read this project's registered checkouts. Try again shortly.",
            )
            })?;
        let binding = check_checkout(
            checkouts,
            candidate,
            &roster,
            candidate,
        ).await?.map_err(|reason| {
            let message = if explicit {
                "This root isn't a registered checkout of the session's project, or a linked worktree of one."
            } else {
                "The session's folder isn't inside a registered checkout of its project or a linked worktree of one. Name a `root` for this task."
            };
            TaskResult::refused(reason.code(), message)
        })?;
        BrocaLanesBackend::require_sidekick_approval(
            checkouts,
            &binding,
            &roster,
            Some(project_id),
        )
        .await?;
        Ok(binding)
    }

    /// The registered project checkouts in the caller's workspace (every
    /// project's when the caller's is unknown), each at a root that exists on
    /// this machine.
    async fn sidekick_roster(
        &self,
        caller_repository: &Path,
        project_id: Option<&str>,
    ) -> Result<SidekickRoster, String> {
        let enumeration = match tokio::time::timeout(
            ROSTER_TIMEOUT,
            self.projects_consumer().enumerate(),
        )
        .await
        {
            Ok(Ok(enumeration)) => enumeration,
            Ok(Err(cause)) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] sidekick: project registry unavailable ({cause:?}); explicit task roots cannot be admitted"
                );
                return Err(format!("{cause:?}"));
            }
            Err(cause) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] sidekick roster_timeout: project registry did not answer in {}s; explicit task roots cannot be admitted",
                    ROSTER_TIMEOUT.as_secs()
                );
                return Err(format!("project registry timeout: {cause}"));
            }
        };
        let workspace = project_id
            .is_none()
            .then(|| {
                enumeration
                    .projects
                    .iter()
                    .find(|project| {
                        project
                            .roots
                            .iter()
                            .any(|root| same_root(Path::new(root), caller_repository))
                    })
                    .and_then(|project| project.workspace_id.clone())
            })
            .flatten();
        let mut roster: Vec<RosterEntry> = Vec::new();
        for project in &enumeration.projects {
            if project_id.map_or_else(
                || workspace.is_some() && project.workspace_id != workspace,
                |id| project.project_id != id,
            ) {
                continue;
            }
            for root in &project.roots {
                let root = PathBuf::from(root);
                if root.is_dir() && !roster.iter().any(|entry| entry.root == root) {
                    roster.push(RosterEntry {
                        name: project.name.clone(),
                        root,
                    });
                }
            }
        }
        Ok(SidekickRoster {
            entries: roster,
            projects: enumeration.projects,
        })
    }
}

pub(super) fn registry_root_refusal(cause: String) -> TaskResult {
    TaskResult::refused(
        "root_lookup_unavailable",
        format!("Core couldn't reach the project registry just now ({cause}). Nothing was read; try again in a moment."),
    )
}

struct AgentRootAdmission<'a> {
    runtime: &'a ManagerRuntime,
    checkouts: &'a Arc<Mutex<CheckoutResolver>>,
    worker_session: Option<&'a str>,
}

impl AgentRootAdmission<'_> {
    async fn admit(
        &self,
        binding: &Path,
        root: &Path,
        lane: Lane,
    ) -> Result<(PathBuf, bool), TaskResult> {
        let worker = self.worker_root(root, lane).await;
        match worker {
            Some(WorkerRootDecision {
                binding: Some(binding),
                ..
            }) => Ok((binding, true)),
            _ => self
                .admit_registered_root(binding, root)
                .await
                .map(|binding| (binding, false))
                .map_err(|mut refusal| {
                    if let Some(worker) = worker {
                        refusal.text.push_str(&worker.refusal_hint());
                    }
                    refusal
                }),
        }
    }

    async fn worker_root(&self, root: &Path, lane: Lane) -> Option<WorkerRootDecision> {
        let session = self.worker_session?.to_owned();
        let store = self.runtime.store.clone();
        let checkouts = self.checkouts.clone();
        let root = root.to_path_buf();
        let deadline = CheckoutResolver::checkout_deadline();
        tokio::task::spawn_blocking(move || {
            let task = store.get_task_by_session(&session).ok()??;
            let recorded = prefrontal_base::work_allow_paths::recorded_list(&task)?;
            let grants = recorded.as_array().filter(|entries| !entries.is_empty())?;
            let mut directories = Vec::new();
            for grant in grants {
                if let Some(path) = grant["path"].as_str().and_then(canonical_directory) {
                    if !directories.contains(&path) {
                        directories.push(path);
                    }
                }
            }
            let binding = root
                .to_str()
                .and_then(canonical_directory)
                .filter(|candidate| {
                    directories.iter().any(|grant| candidate.starts_with(grant))
                    // Review capture can read the entire Git checkout even if
                    // invoked in a subfolder, so the checkout itself must be the root.
                    && (lane != Lane::Review || {
                        let checkout = checkouts.lock().unwrap_or_else(|e| e.into_inner()).checkout(
                            candidate,
                            deadline,
                        );
                        matches!(checkout, Ok(Some(top)) if &top == candidate)
                    })
                });
            Some(WorkerRootDecision {
                binding,
                directories,
            })
        })
        .await
        .ok()?
    }

    async fn admit_registered_root(
        &self,
        binding: &Path,
        root: &Path,
    ) -> Result<PathBuf, TaskResult> {
        let resolver = self.checkouts.clone();
        let caller = binding.to_path_buf();
        let deadline = CheckoutResolver::checkout_deadline();
        let primary = tokio::task::spawn_blocking(move || {
            resolver
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .primary(&caller, deadline)
        })
        .await
        .map_err(|cause| cause.to_string())
        .and_then(|result| result)
        .map_err(|cause| TaskResult::refused(
            "root_lookup_unavailable",
            format!("Core couldn't work out the calling agent's workspace just now ({cause}). Nothing was read; try again in a moment."),
        ))?;
        let roster = self
            .runtime
            .sidekick_roster(&primary, None)
            .await
            .map_err(registry_root_refusal)?;
        match check_checkout(self.checkouts, binding, &roster, root).await? {
            Ok(binding) => {
                BrocaLanesBackend::require_sidekick_approval(
                    self.checkouts,
                    &binding,
                    &roster,
                    None,
                )
                .await?;
                Ok(binding)
            }
            Err(reason) => Err(self
                .runtime
                .sidekick_root_refusal(&primary, root, reason)
                .await),
        }
    }
}

impl BrocaLanesBackend {
    /// Name the registered checkouts of the caller's workspace that hold any
    /// of `refused`, with how to resend the task there. `None` when no refused
    /// path lies in another registered checkout.
    pub(crate) async fn root_hint(&self, binding: &Path, refused: &[PathBuf]) -> Option<String> {
        if refused.is_empty() || self.shared.module.is_some() {
            return None;
        }
        let resolver = self.shared.checkouts.clone();
        let caller = binding.to_path_buf();
        let deadline = CheckoutResolver::checkout_deadline();
        let primary = tokio::task::spawn_blocking(move || {
            resolver
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .primary(&caller, deadline)
        })
        .await
        .ok()?
        .ok()?;
        let roster = self
            .shared
            .manager
            .sidekick_roster(&primary, None)
            .await
            .ok()?;
        crate::sidekick::lanes::sibling_root_note(binding, refused, &roster.entries)
    }

    pub(super) async fn admit_task(&self, context: &mut TaskContext) -> Result<(), TaskResult> {
        if let Some(module) = &self.shared.module {
            context.binding = self
                .shared
                .manager
                .admit_module_task_root(
                    &context.binding,
                    context.task.root(),
                    module.default_root.as_deref(),
                    &module.project_id,
                    &self.shared.checkouts,
                )
                .await?;
            return Ok(());
        }
        if let Some(root) = context.task.root() {
            let admission = AgentRootAdmission {
                runtime: &self.shared.manager,
                checkouts: &self.shared.checkouts,
                // This prefix identifies worker calls even when recovered after restart.
                worker_session: self
                    .shared
                    .request_id
                    .starts_with(WORKER_REQUEST_PREFIX)
                    .then_some(&self.shared.caller_session),
            };
            let (binding, launch_grant) = admission
                .admit(&context.binding, root, context.task.lane())
                .await?;
            if launch_grant {
                self.shared
                    .tool_bindings
                    .record_launch_grant(context.position);
            }
            context.binding = binding;
        }
        Ok(())
    }

    async fn require_sidekick_approval(
        checkouts: &Arc<Mutex<CheckoutResolver>>,
        binding: &Path,
        roster: &SidekickRoster,
        expected_project: Option<&str>,
    ) -> Result<(), TaskResult> {
        use crate::task_lifecycle::launch_admission::{
            manager_error, require_root_record_approval,
        };
        let owner = |path: &Path| {
            roster.projects.iter().find(|project| {
                !project.implicit
                    && project
                        .roots
                        .iter()
                        .any(|root| same_root(Path::new(root), path))
            })
        };
        // A checkout registered in its own right must use its own approval,
        // even if it also happens to be linked to another registered checkout.
        let source = if owner(binding).is_some() {
            binding.to_owned()
        } else {
            let checkouts = checkouts.clone();
            let binding = binding.to_owned();
            tokio::task::spawn_blocking(move || {
                checkouts
                    .lock()
                    .unwrap_or_else(|err| err.into_inner())
                    .primary(&binding, CheckoutResolver::checkout_deadline())
            })
            .await
            .map_err(|err| registry_root_refusal(err.to_string()))?
            .map_err(registry_root_refusal)?
        };
        let project = owner(&source)
            .filter(|project| expected_project.is_none_or(|id| id == project.project_id))
            .filter(|_| {
                roster
                    .entries
                    .iter()
                    .any(|entry| same_root(&entry.root, &source))
            })
            .ok_or_else(|| {
                TaskResult::refused(
                    "root_not_admitted",
                    "This checkout belongs to another project or workspace, so this reader can't use it as a root. Name a root of your own project.",
                )
            })?;
        let record = project
            .root_records
            .iter()
            .flatten()
            .find(|record| same_root(Path::new(&record.root), &source));
        require_root_record_approval(&source.to_string_lossy(), record).map_err(|err| {
            let err = manager_error(err);
            TaskResult::refused(err.code, err.message)
        })?;
        Ok(())
    }
}

async fn pin_review(root: PathBuf, target: &str) -> ReviewInput {
    use prefrontal_base::call_keepalive::blocking::{run, Failure};

    let target = target.to_owned();
    match run(SETUP_TIMEOUT, None, move || {
        review::pin_revision(&root, &target).map(|revision| ReviewInput::Pinned { root, revision })
    })
    .await
    {
        Ok(Ok(input)) => input,
        Ok(Err(error)) => ReviewInput::Unresolved(error),
        Err(Failure::Join(error)) => ReviewInput::Failed(error.to_string()),
        Err(Failure::Deadline) => {
            ReviewInput::Failed("Git did not resolve the review revisions in time.".into())
        }
    }
}

async fn review_caller_binding(
    directory: &Path,
    checkouts: &Arc<Mutex<CheckoutResolver>>,
) -> Result<PathBuf, ReviewInput> {
    let checkouts = checkouts.clone();
    let directory = directory.to_owned();
    let deadline = CheckoutResolver::checkout_deadline();
    tokio::task::spawn_blocking(move || {
        checkouts
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .binding(&directory, deadline)
    })
    .await
    .map_err(|error| ReviewInput::Failed(error.to_string()))?
    .map_err(ReviewInput::Failed)
}

async fn check_checkout(
    checkouts: &Arc<Mutex<CheckoutResolver>>,
    binding: &Path,
    roster: &SidekickRoster,
    root: &Path,
) -> Result<Result<PathBuf, AdmissionRefusal>, TaskResult> {
    let root = root
        .to_str()
        .ok_or_else(|| {
            TaskResult::refused(
                "root_not_admitted",
                "This checkout's path isn't valid text, so it can't be read.",
            )
        })?
        .to_owned();
    let binding = binding.to_owned();
    let entries = roster.entries.clone();
    let checkouts = Arc::clone(checkouts);
    tokio::task::spawn_blocking(move || {
        Admission::with_resolver(
            &binding,
            &entries,
            prefrontal_base::user_home(),
            checkouts,
            CheckoutResolver::checkout_deadline(),
        )
        .admit(Some(&root))
    })
    .await
    .map_err(|cause| registry_root_refusal(cause.to_string()))
}

fn canonical_directory(path: &str) -> Option<PathBuf> {
    let path = Path::new(path);
    if !path.is_absolute() {
        return None;
    }
    path.canonicalize().ok().filter(|path| path.is_dir())
}
