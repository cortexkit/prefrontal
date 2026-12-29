use std::{path::Path, sync::Arc, time::Duration};

use prefrontal_base::{
    projects_consumer::{EnumeratedProject, ProjectRootRecord},
    scope_owner,
};
use prefrontal_core_store::{
    folder_change::{FolderChange, FolderChangeBinding},
    user_notice::{
        own::{OwnNotice, ProjectFolderGone, WorkerFolderNotJoined},
        UserNoticeSender,
    },
    AlfonsoCoreStore,
};

use super::HOLD_PROOF;
use crate::ManagerRuntime;

mod checkout;

const RETRY: Duration = Duration::from_secs(5);
/// With nothing open, a hold wakes the driver. This only covers a lost wake-up
/// and the next look at a checkout that couldn't be repaired.
const IDLE: Duration = Duration::from_secs(60);
const REWRITE_PAUSE: Duration = Duration::from_millis(25);

pub(crate) fn spawn(
    manager: Arc<ManagerRuntime>,
    store: Arc<AlfonsoCoreStore>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let projects = manager.shared_projects_consumer();
        loop {
            let changed = projects.placement_changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let delay = match pass(&manager, &store).await {
                Ok(delay) => delay,
                Err(error) => {
                    tracing::warn!(%error, "project folder change pass failed");
                    RETRY
                }
            };
            tokio::select! { _ = changed => {}, _ = super::HOLD_CHANGED.notified() => {}, _ = tokio::time::sleep(delay) => {} }
        }
    })
}

async fn pass(manager: &ManagerRuntime, store: &AlfonsoCoreStore) -> Result<Duration, String> {
    let rows = store
        .pending_folder_changes()
        .map_err(|error| error.to_string())?;
    let now = crate::now_ms() as i64;
    // One authoritative read serves every undecided confirmed hold. A failed
    // read is never evidence that a root was removed.
    let census = if rows.iter().any(|row| {
        row.confirmed_at_ms.is_some()
            && row.to_root.is_none()
            && row.ended_at_ms.is_none()
            && !row.releasing
    }) {
        manager.projects_consumer().enumerate().await.ok()
    } else {
        None
    };
    let mut delay = if rows.is_empty() { IDLE } else { RETRY };
    for row in rows {
        let project = census.as_ref().and_then(|census| {
            census
                .projects
                .iter()
                .find(|p| p.project_id == row.project_id && p.ref_kind == "local" && !p.implicit)
        });
        match advance(manager, store, row, census.is_some(), project, now).await {
            Ok(wait) => delay = delay.min(wait),
            Err(error) => tracing::warn!(%error, "a project folder change could not advance"),
        }
    }
    checkout::repair_due(manager, store, now).await?;
    Ok(delay)
}

async fn advance(
    manager: &ManagerRuntime,
    store: &AlfonsoCoreStore,
    mut row: FolderChange,
    answered: bool,
    project: Option<&EnumeratedProject>,
    now: i64,
) -> Result<Duration, String> {
    if row.ended_at_ms.is_none() {
        let _proof = HOLD_PROOF.lock().await;
        let Some(current) = store
            .folder_change(row.id)
            .map_err(|error| error.to_string())?
        else {
            return Ok(RETRY);
        };
        // A replay may have proved the hold while the registry read was in flight.
        if current != row {
            return Ok(REWRITE_PAUSE);
        }
        row = if let Some(target) = &row.to_root {
            store.follow_project_folder(row.id, target, now)
        } else if row.releasing {
            store.release_project_folder(row.id, now)
        } else if row.confirmed_at_ms.is_none() {
            if now < row.held_until_ms {
                return Ok(until(row.held_until_ms, now));
            }
            store.expire_project_folder(row.id, now)
        } else if !answered {
            return Ok(RETRY);
        } else {
            match placement(project, &row.from_root) {
                Placement::Old if now >= row.held_until_ms => {
                    store.expire_project_folder(row.id, now)
                }
                Placement::Old => return Ok(until(row.held_until_ms, now)),
                Placement::Ambiguous => {
                    tell(store, &row, Trouble::FolderGone)?;
                    return Ok(RETRY);
                }
                Placement::New(target) => {
                    let root = target.root.clone();
                    let target = target.clone();
                    let binding = tokio::task::spawn_blocking(move || git_binding(&target))
                        .await
                        .map_err(|error| error.to_string())?;
                    store
                        .begin_project_folder_follow(row.id, &root, binding.as_ref())
                        .map_err(|error| error.to_string())?;
                    store.follow_project_folder(row.id, &root, now)
                }
            }
        }
        .map_err(|error| error.to_string())?;
    }
    if !row.publication_done {
        over(store, row.id, Trouble::FolderGone)?;
        scope_owner::wait_next_sync_pass(scope_owner::SCOPE_SYNC_WAIT)
            .await
            .map_err(|error| error.to_string())?;
        store
            .inbox_project_placement_changed(crate::now_ms() as i64)
            .map_err(|error| error.to_string())?;
        for agent in store
            .folder_change_plans_due(row.id)
            .map_err(|error| error.to_string())?
        {
            manager.request_runner_head_recompose(&agent);
        }
        store
            .folder_change_published(row.id)
            .map_err(|error| error.to_string())?;
    }
    if row.rewriting {
        let binding = store
            .project_folder_rewrite_binding(row.id)
            .map_err(|error| error.to_string())?;
        store
            .rewrite_project_folder_step(row.id, binding.as_ref(), crate::now_ms() as i64)
            .map_err(|error| error.to_string())?;
        return Ok(REWRITE_PAUSE);
    }
    Ok(RETRY)
}

fn until(deadline: i64, now: i64) -> Duration {
    Duration::from_millis(deadline.saturating_sub(now).max(0) as u64)
}

#[derive(Debug, PartialEq, Eq)]
enum Placement<'a> {
    Old,
    New(&'a ProjectRootRecord),
    Ambiguous,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn wire(roots: &[&str], records: &[(&str, &[&str])]) -> EnumeratedProject {
        let response = serde_json::json!({"result":{"workspaces":[],"generation":1,"incarnation":"fixture",
            "projects":[{"projectId":"pj-0123456789abcdef","name":"Orchard","refKind":"local","implicit":false,
                "roots":roots,"sharedRepositories":[],"rootRecords":records.iter().map(|(root, old)| serde_json::json!({
                    "root":root,"remotes":[],"identity":"bound","approval":{"journalSeq":3,"state":"approved"},
                    "incarnation":{"kind":"token","value":"0000000000000000000000000000000000000000000000000000000000000002"},
                    "registrationEpoch":"00000000000000000000000000000003","replacedRoots":old
                })).collect::<Vec<_>>()}]}});
        prefrontal_base::projects_consumer::decode_enumerate_envelope(response)
            .unwrap()
            .projects
            .remove(0)
    }

    #[test]
    fn driver_requires_one_registered_replacement_in_the_same_project() {
        let registered = wire(
            &["/orchard/a", "/orchard/b"],
            &[("/orchard/b", &["/orchard/a"])],
        );
        assert_eq!(placement(Some(&registered), "/orchard/a"), Placement::Old);
        let removed = wire(&["/orchard/b"], &[("/orchard/b", &["/orchard/a"])]);
        assert!(
            matches!(placement(Some(&removed), "/orchard/a"), Placement::New(record) if record.root == "/orchard/b")
        );
        let ambiguous = wire(
            &["/orchard/b", "/orchard/c"],
            &[
                ("/orchard/b", &["/orchard/a"]),
                ("/orchard/c", &["/orchard/a"]),
            ],
        );
        assert_eq!(
            placement(Some(&ambiguous), "/orchard/a"),
            Placement::Ambiguous
        );
        assert_eq!(placement(None, "/orchard/a"), Placement::Ambiguous);
    }
}

fn placement<'a>(project: Option<&'a EnumeratedProject>, root: &str) -> Placement<'a> {
    let Some(project) = project else {
        return Placement::Ambiguous;
    };
    if project.roots.iter().any(|registered| registered == root) {
        return Placement::Old;
    }
    let mut targets = project.root_records.iter().flatten().filter(|record| {
        project.roots.contains(&record.root) && record.replaced_roots.iter().any(|old| old == root)
    });
    match (targets.next(), targets.next()) {
        (Some(target), None) => Placement::New(target),
        _ => Placement::Ambiguous,
    }
}

fn git_binding(target: &ProjectRootRecord) -> Option<FolderChangeBinding> {
    if !target.has_bound_identity() {
        return None;
    }
    let common = Path::new(&target.root).join(".git");
    if !std::fs::symlink_metadata(&common).ok()?.is_dir() {
        return None;
    }
    let token = std::fs::read_to_string(common.join("cortexkit-root-incarnation")).ok()?;
    if token.trim() != target.incarnation.as_ref()?.value {
        return None;
    }
    Some(FolderChangeBinding {
        incarnation_token: token.trim().to_owned(),
        common_dir: common.to_str()?.into(),
        registration_epoch: target.registration_epoch.clone()?,
    })
}

/// What the person has to know while a change can't go on by itself.
#[derive(Clone, Copy)]
enum Trouble<'a> {
    FolderGone,
    Checkout { task: &'a str, path: &'a str },
}

impl Trouble<'_> {
    fn key(self, change: i64) -> String {
        match self {
            Self::FolderGone => format!("folder-change-{change}-gone"),
            Self::Checkout { task, .. } => format!("folder-change-{change}-checkout-{task}"),
        }
    }
}

const SENDER: UserNoticeSender<'static> = UserNoticeSender {
    kind: "module",
    id: prefrontal_core::MODULE_ID,
    subject_agent_id: None,
};

fn tell(store: &AlfonsoCoreStore, row: &FolderChange, trouble: Trouble<'_>) -> Result<(), String> {
    let key = trouble.key(row.id);
    let mut content = match trouble {
        Trouble::FolderGone => ProjectFolderGone {
            folder: row.from_root.clone(),
        }
        .content(),
        Trouble::Checkout { path, .. } => WorkerFolderNotJoined {
            folder: path.to_owned(),
        }
        .content(),
    };
    content.key = Some(key.clone());
    store
        .send_user_notice(
            &SENDER,
            Some(&key),
            || Ok(content),
            || crate::now_ms() as i64,
        )
        .map_err(|error| error.to_string())?
        .map_err(str::to_owned)?;
    Ok(())
}

fn over(store: &AlfonsoCoreStore, change: i64, trouble: Trouble<'_>) -> Result<(), String> {
    store
        .resolve_user_notice(&SENDER, Some(&trouble.key(change)), None, None, || {
            crate::now_ms() as i64
        })
        .map(|_| ())
        .map_err(|error| error.to_string())
}
