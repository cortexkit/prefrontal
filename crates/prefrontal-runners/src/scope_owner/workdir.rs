//! Descriptive scope location metadata, never an admission or ownership input.
use super::*;
use crate::projects_consumer::{ProjectsConsumer, ProjectsResolveResult};
use futures_util::{stream, StreamExt, TryStreamExt};
use prefrontal_core::manager::store::ManagerTaskStore;

/// How many scopes are located at once. A lookup can wait for the daemon and for the
/// projects provider, and a start waits for all lookups before it's ready.
const LOOKUPS_AT_ONCE: usize = 8;

#[derive(Default)]
pub(super) struct ScopeMetadataCache {
    daemon_incarnation: Option<String>,
    scopes: HashMap<(String, String), subc_protocol::scope::ScopeStamp>,
}

fn owner_key(owner: &Principal) -> String {
    match owner {
        Principal::Reserved { module_id } => format!("reserved:{module_id}"),
        Principal::Direct => "direct".into(),
        Principal::Unverified => "unverified".into(),
    }
}

impl ScopeMetadataCache {
    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.scopes.len()
    }

    pub(super) fn remove(&mut self, owner: &Principal, scope_ref: &str) {
        self.scopes
            .remove(&(owner_key(owner), scope_ref.to_owned()));
    }

    fn retain(&mut self, owner: &Principal, set: &[ScopeRecord]) {
        let live: HashSet<_> = set
            .iter()
            .map(|record| (record.scope_ref.as_str(), record.scope_epoch))
            .collect();
        let owner = owner_key(owner);
        self.scopes.retain(|(cached_owner, scope_ref), stamp| {
            cached_owner == &owner && live.contains(&(scope_ref.as_str(), stamp.scope_epoch))
        });
    }
}

fn read_error(error: impl std::fmt::Display) -> ScopeCallError {
    ScopeCallError::Protocol(format!("read scope workdir: {error}"))
}

fn scope_project_id(id: String) -> Option<String> {
    subc_protocol::scope::validate_project_id(&id)
        .is_ok()
        .then_some(id)
}

async fn canonical_workdir(workdir: &str) -> String {
    let path = std::path::PathBuf::from(workdir);
    if !path.is_absolute() {
        return workdir.to_owned();
    }
    // Send the spelling the daemon will return so a different spelling of the
    // same workdir doesn't trigger another sync. Leave invalid paths for the daemon to refuse.
    tokio::task::spawn_blocking(move || {
        cortexkit_paths::ProjectRootId::from_path_allowing_missing(path)
            .ok()
            .and_then(|root| root.as_path().to_str().map(str::to_owned))
    })
    .await
    .ok()
    .flatten()
    .unwrap_or_else(|| workdir.to_owned())
}

/// The registered project that work in `folder` counts for; the outer `None` means
/// that the registry didn't answer. A linked Git checkout (a worker's, a review's
/// evidence folder, or one that a Fonso made) isn't registered itself, so it counts
/// for its repository's project. Without that, a project's spending limit and its
/// list of allowed providers would miss all work done in such a folder.
pub(super) async fn folder_project(
    projects: &dyn ProjectsConsumer,
    folder: &str,
) -> Option<Option<String>> {
    let registered = |reply: ProjectsResolveResult| {
        (reply.via.as_deref() != Some("implicit"))
            .then_some(reply.project_id)
            .and_then(scope_project_id)
    };
    let own = registered(projects.resolve(folder).await?);
    if own.is_some() {
        return Some(own);
    }
    let checkout = std::path::PathBuf::from(folder);
    // Reads two small files, but the folder can lie on a slow volume.
    let repository = tokio::task::spawn_blocking(move || {
        let main = prefrontal_ground::knowhow::main_checkout_root(&checkout)?;
        main.to_str().map(str::to_owned)
    })
    .await
    .ok()
    .flatten();
    match repository {
        Some(repository) => projects
            .resolve(&canonical_workdir(&repository).await)
            .await
            .map(registered),
        None => Some(None),
    }
}

/// A codemode run and a flow read act in their head's folder, so they take its
/// location instead of one of their own.
fn inherits_head_folder(record: &ScopeRecord) -> bool {
    record.attributes.run_id.is_some()
        || crate::flow_read_scope::is_flow_read_ref(&record.scope_ref)
}

impl<P: ScopeSyncPort> ScopeOwner<P> {
    async fn scope_location_metadata(
        &self,
        owner: Principal,
        scope_ref: String,
        scope_epoch: u64,
    ) -> Result<Option<subc_protocol::scope::ScopeStamp>, ScopeCallError> {
        // The owner belongs to one daemon connection. Reconnecting starts empty;
        // serializing misses also keeps concurrent applies from refilling an old
        // incarnation after a newer reply cleared it.
        let mut cache = self.scope_metadata_cache.lock().await;
        let key = (owner_key(&owner), scope_ref.clone());
        if let Some(live) = cache
            .scopes
            .get(&key)
            .filter(|live| live.scope_epoch == scope_epoch)
        {
            return Ok(Some(live.clone()));
        }
        cache.scopes.remove(&key);
        let (incarnation, live) = self
            .port
            .scope_metadata_with_incarnation(owner, scope_ref)
            .await?;
        if let Some(incarnation) = incarnation {
            if cache.daemon_incarnation.as_ref() != Some(&incarnation) {
                cache.scopes.clear();
                cache.daemon_incarnation = Some(incarnation);
            }
        }
        let live = live.filter(|live| live.scope_epoch == scope_epoch);
        if let Some(live) = &live {
            cache.scopes.insert(key, live.clone());
        }
        Ok(live)
    }

    fn session_workdir(
        &self,
        row: &SessionScopeRow,
    ) -> Result<(Option<String>, bool, Option<String>), ScopeCallError> {
        if let Some(agent) = row
            .agent_id
            .as_deref()
            .filter(|_| row.kind == SessionScopeKind::Head)
        {
            if self
                .store
                .restored_head_waits_for_folder(agent)
                .map_err(read_error)?
            {
                return Ok((None, false, None));
            }
        }
        let residence_names_folder = matches!(
            row.harness,
            ScopeHarness::Pi
                | ScopeHarness::OpenCode2
                | ScopeHarness::ClaudeCode
                | ScopeHarness::Broca
        );
        let head = if row.kind == SessionScopeKind::Head {
            let result = row
                .agent_id
                .as_deref()
                .map(|id| self.store.get_agent_row(id))
                .transpose();
            if residence_names_folder {
                result.map_err(read_error)?.flatten()
            } else {
                // Legacy plugin scopes use the runner binding, not the residence.
                // A failed lookup for private workspace metadata must not block them.
                result.ok().flatten().flatten()
            }
        } else {
            None
        };
        if let Some(head) = &head {
            if let Some(workspace) =
                crate::head_workspace::for_rootless_fonso(&self.store, head).map_err(read_error)?
            {
                return Ok((Some(workspace.path), false, Some(workspace.project_id)));
            }
        }
        let mut workspace_root = false;
        // A task worker runs in the checkout its task row names now. The
        // folder stored on the scope row is written at launch with the
        // predicted checkout path; a pool slot adopted at start replaces that
        // checkout, so the stored value can name a folder the worker never
        // ran in. Use it only when the task has no checkout of its own.
        let task_path = match row.task_id.as_deref() {
            Some(task_id) => self
                .store
                .get_task(task_id)
                .map_err(read_error)?
                .and_then(|task| {
                    task.worktree_json
                        .as_deref()
                        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
                        .and_then(|meta| meta["path"].as_str().map(str::to_owned))
                }),
            None => None,
        };
        let path = if task_path.is_some() {
            task_path
        } else if row.kind == SessionScopeKind::Worker {
            // A task worker without a checkout keeps its admitted launch
            // folder. Taskless model sessions also record their directory on
            // the scope row.
            self.store
                .session_scope_workdir(&row.scope_ref)
                .map_err(read_error)?
        } else if row.kind == SessionScopeKind::Head && residence_names_folder {
            // A Pi head, and an OpenCode 2, Claude Code or Broca head that a
            // runner starts, name their folder on the residence itself. The scope's first epoch is
            // published when that residence is written, before any runner
            // binding exists, and a live epoch's folder can't change later.
            // So read it from the residence, falling back to the binding for a
            // residence that names none.
            workspace_root = head.as_ref().is_some_and(|agent| {
                agent.role == prefrontal_core_store::agent_registry::AgentRole::WorkspaceHead
                    && agent.project_id.is_none()
            });
            let residence_root = head
                .and_then(|agent| agent.residence)
                .and_then(|residence| serde_json::from_str::<Value>(&residence.address_json).ok())
                .and_then(|address| address["project_root"].as_str().map(str::to_owned));
            match (residence_root, row.agent_id.as_deref()) {
                (Some(root), _) => Some(root),
                (None, Some(agent_id))
                    if matches!(
                        row.harness,
                        ScopeHarness::OpenCode2
                            | ScopeHarness::ClaudeCode
                            | ScopeHarness::Antigravity
                            | ScopeHarness::Broca
                    ) =>
                {
                    self.store
                        .runner_head_binding(agent_id)
                        .map_err(read_error)?
                        .map(|binding| binding.project_root)
                }
                _ => None,
            }
        } else if row.kind == SessionScopeKind::Head {
            // A head moved onto a runner runs in the folder its binding names:
            // the runner starts the head's host there. Otherwise the frozen
            // OpenCode host does not report its working folder to core, so the
            // head's location stays unset.
            match row.agent_id.as_deref() {
                Some(agent_id) => self
                    .store
                    .runner_head_binding(agent_id)
                    .map_err(read_error)?
                    .map(|binding| binding.project_root),
                None => None,
            }
        } else {
            None
        };
        Ok((
            path.filter(|path| std::path::Path::new(path).is_absolute()),
            workspace_root,
            None,
        ))
    }

    /// Keep a live record's location unchanged. Return whether the full-set
    /// publisher should start a new head epoch to add a newly known workdir.
    pub(super) async fn decorate_scope(
        &self,
        record: &mut ScopeRecord,
        inherited: Option<&ScopeRecord>,
    ) -> Result<bool, ScopeCallError> {
        if let Some(operation) = self
            .coordinator
            .routing_operations
            .lock()
            .expect("routing operation scopes poisoned")
            .get(&record.scope_ref)
            .filter(|operation| operation.scope_epoch == record.scope_epoch)
        {
            record.workdir = operation.workdir.clone();
            record.project_id = operation.project_id.clone();
            return Ok(false);
        }
        record.workdir = None;
        record.project_id = None;
        if !self.scope_workdir_supported {
            return Ok(false);
        }
        if let Some(live) = self
            .scope_location_metadata(
                reserved(&self.core_module_id),
                record.scope_ref.clone(),
                record.scope_epoch,
            )
            .await?
        {
            // Even None -> Some requires a higher daemon epoch. Don't replace
            // an existing folder or bump an epoch just to add a project ID.
            record.workdir = live.workdir;
            record.project_id = live.project_id;
            if record.kind == ScopeKind::Head && record.workdir.is_none() {
                if let Some(row) = self
                    .store
                    .session_scope_for_ref(&record.scope_ref)
                    .map_err(read_error)?
                    .filter(|row| {
                        row.kind == SessionScopeKind::Head
                            && row.removed_at.is_none()
                            && row.scope_epoch == record.scope_epoch
                            && !replaces_only_if_idle(row)
                    })
                {
                    return Ok(self.session_workdir(&row)?.0.is_some());
                }
            }
            return Ok(false);
        }
        if let Some((workdir, project_id)) = self
            .store
            .consult_follow_up_scope_location(&record.scope_ref)
            .map_err(read_error)?
        {
            record.workdir = Some(canonical_workdir(&workdir).await);
            record.project_id = project_id;
            return Ok(false);
        }
        if inherits_head_folder(record) {
            // Codemode executes in its parent's folder, and a flow read reads the
            // head's files, so inherit that scope's workdir and resolved project ID
            // rather than the agent's project ID.
            if let Some(parent) = inherited {
                record.workdir = parent.workdir.clone();
                record.project_id = parent.project_id.clone();
            } else if let Some(parent) = &record.parent {
                if let Some(live) = self
                    .scope_location_metadata(
                        parent.owner.clone(),
                        parent.scope_ref.clone(),
                        parent.scope_epoch,
                    )
                    .await?
                {
                    record.workdir = live.workdir;
                    record.project_id = live.project_id;
                }
            }
            if record.workdir.is_none() {
                let Some((folder, rootless_project)) = self.head_project_folder(record)? else {
                    return Ok(false);
                };
                record.workdir = Some(canonical_workdir(&folder).await);
                if let Some(project_id) = rootless_project {
                    record.project_id = scope_project_id(project_id);
                    return Ok(false);
                }
                if let Some(projects) = &self.projects_consumer {
                    record.project_id = folder_project(&*projects.load(), &folder).await.flatten();
                }
            }
            return Ok(false);
        }
        let Some(row) = self
            .store
            .session_scope_for_ref(&record.scope_ref)
            .map_err(read_error)?
        else {
            return Ok(false);
        };
        let (workdir, workspace_root, rootless_project) = self.session_workdir(&row)?;
        let Some(workdir) = workdir else {
            return Ok(false);
        };
        record.workdir = Some(canonical_workdir(&workdir).await);
        if let Some(project_id) = rootless_project {
            record.project_id = scope_project_id(project_id);
            return Ok(false);
        }
        // A workspace head's root is a working folder, not project authority,
        // even if Entorhinal also recognizes the folder as a project root.
        if workspace_root {
            return Ok(false);
        }
        if let Some(projects) = &self.projects_consumer {
            // A folder on a slow volume must not hold up the other lookups.
            let folder = std::path::PathBuf::from(&workdir);
            let exists = tokio::task::spawn_blocking(move || folder.exists());
            let source = if !exists.await.unwrap_or(false) {
                row.task_id
                    .map(|task| self.store.get_task(&task))
                    .transpose()
                    .map_err(read_error)?
                    .flatten()
                    .and_then(|task| task.worktree_json)
                    .and_then(|raw| serde_json::from_str::<Value>(&raw).ok())
                    .and_then(|worktree| worktree["repoRoot"].as_str().map(str::to_owned))
            } else {
                None
            };
            // A planned worktree is not on disk yet. Its source repository is
            // the same project; keep the future workdir but resolve its id at
            // that source, rather than stamping a new implicit project.
            record.project_id =
                folder_project(&*projects.load(), source.as_deref().unwrap_or(&workdir))
                    .await
                    .flatten();
        }
        Ok(false)
    }

    /// The folder of the head that opened a codemode run or a flow read, for a scope
    /// whose parent has no folder: an OpenCode plugin head's scope carries none, because
    /// its host never reports one. Without it a provider that reads the folder from the
    /// scope sees no project at all: core when Basal binds a run's routes without project
    /// fields, and AFT when Basal reads a flow's files. The head's project folder is the
    /// one codemode already keys the run on.
    fn head_project_folder(
        &self,
        record: &ScopeRecord,
    ) -> Result<Option<(String, Option<String>)>, ScopeCallError> {
        let Some(parent) = &record.parent else {
            return Ok(None);
        };
        let Some(row) = self
            .store
            .session_scope_for_ref(&parent.scope_ref)
            .map_err(read_error)?
            .filter(|row| {
                row.kind == SessionScopeKind::Head && row.scope_epoch == parent.scope_epoch
            })
        else {
            return Ok(None);
        };
        // The folder is descriptive metadata: an agent row that can't be read leaves the
        // run without one rather than failing the whole scope publication.
        let Some(agent) = row
            .agent_id
            .as_deref()
            .and_then(|id| self.store.get_agent_row(id).ok().flatten())
        else {
            return Ok(None);
        };
        if self
            .store
            .restored_head_waits_for_folder(&agent.agent_id)
            .map_err(read_error)?
        {
            return Ok(None);
        }
        Ok(
            crate::agent_project::project_location(&self.store, &agent, &row)
                .filter(|(path, _)| std::path::Path::new(path).is_absolute()),
        )
    }

    /// A head moved onto a runner is driven by that runner module: it fetches
    /// the head's plan items and runs its tool calls under the head's scope.
    /// During a move to another chat program that is the destination's runner as
    /// well, which fetches the new session's tools before the move commits.
    /// The runner becomes a bare carrier, the standing Broca has on the
    /// sessions it hosts. Every head already lists the harness module as a
    /// carrier limited to Magic Context, so that entry is widened in place
    /// rather than added twice.
    fn widen_runner_carrier(&self, record: &mut ScopeRecord) -> Result<(), ScopeCallError> {
        // A flow scope is also published with kind Head and its owner's
        // agent_id, but only Basal may carry it. Widening it to the owner's
        // runner would make every scope publication refuse the set.
        if !matches!(record.kind, ScopeKind::Head) || record.attributes.flow_id.is_some() {
            return Ok(());
        }
        let Some(agent_id) = record.attributes.agent_id.clone() else {
            return Ok(());
        };
        let runners = self
            .store
            .runner_head_carrier_modules(&agent_id)
            .map_err(read_error)?;
        for runner_module in runners {
            let principal = reserved(&runner_module);
            match record
                .carriers
                .iter_mut()
                .find(|carrier| carrier.principal == principal)
            {
                // No target list means any module.
                Some(carrier) => carrier.targets = None,
                None => record.carriers.push(bare(principal)),
            }
        }
        Ok(())
    }

    pub(super) async fn decorate_set(
        &self,
        set: &mut [ScopeRecord],
    ) -> Result<Vec<(String, u64)>, ScopeCallError> {
        let owner = reserved(&self.core_module_id);
        self.scope_metadata_cache.lock().await.retain(&owner, set);
        let result = self.decorate_live_set(set).await;
        // Parent lookups can mention scopes outside the publication. Keep only
        // the live derived set, including on a failed decoration pass.
        self.scope_metadata_cache.lock().await.retain(&owner, set);
        result
    }

    async fn decorate_live_set(
        &self,
        set: &mut [ScopeRecord],
    ) -> Result<Vec<(String, u64)>, ScopeCallError> {
        // A quick chat's record comes with its folder and project. Neither the
        // session rows nor an agent know them, so looking there would lose both.
        let mut quick: HashSet<String> = self
            .store
            .live_quick_session_scopes()
            .map_err(read_error)?
            .into_iter()
            .map(|row| row.scope)
            .collect();
        quick.extend(
            self.store
                .folder_change_quick_scopes()
                .map_err(read_error)?
                .into_iter()
                .map(|row| row.scope),
        );
        let mut sessions = Vec::new();
        for record in set.iter_mut().filter(|record| {
            matches!(record.kind, ScopeKind::Head | ScopeKind::Worker)
                && !quick.contains(&record.scope_ref)
        }) {
            self.widen_runner_carrier(record)?;
            sessions.push((record, None));
        }
        let repairs = self.decorate_each(sessions).await?;
        // These take over what their heads just got, so they come second.
        let parents: Vec<Option<ScopeRecord>> = set
            .iter()
            .map(|record| {
                let parent = record.parent.as_ref()?;
                if !inherits_head_folder(record) {
                    return None;
                }
                set.iter()
                    .find(|candidate| {
                        candidate.scope_ref == parent.scope_ref
                            && candidate.scope_epoch == parent.scope_epoch
                    })
                    .cloned()
            })
            .collect();
        let inheriting = set
            .iter_mut()
            .zip(parents)
            .filter(|(record, _)| inherits_head_folder(record))
            .collect();
        self.decorate_each(inheriting).await?;
        Ok(repairs)
    }

    /// Locate several scopes, each with the parent it may inherit from. The scopes
    /// that need a new epoch come back in the order of `records`.
    async fn decorate_each(
        &self,
        records: Vec<(&mut ScopeRecord, Option<ScopeRecord>)>,
    ) -> Result<Vec<(String, u64)>, ScopeCallError> {
        let mut lookups = Vec::with_capacity(records.len());
        for (record, parent) in records {
            lookups.push(async move {
                let repair = self.decorate_scope(record, parent.as_ref()).await?;
                Ok::<_, ScopeCallError>(
                    repair.then(|| (record.scope_ref.clone(), record.scope_epoch)),
                )
            });
        }
        let repairs: Vec<Option<(String, u64)>> = stream::iter(lookups)
            .buffered(LOOKUPS_AT_ONCE)
            .try_collect()
            .await?;
        Ok(repairs.into_iter().flatten().collect())
    }
}
