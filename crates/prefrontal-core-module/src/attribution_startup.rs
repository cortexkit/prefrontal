use std::{collections::BTreeMap, ops::ControlFlow, sync::Arc, time::Duration};

use prefrontal_core_module::projects_consumer::{
    ProjectAdmission, ProjectResolveVia, SharedProjectsConsumer,
};

use super::{now_ms, ManagerRuntime, SharedStore};

pub(super) fn spawn(manager: &ManagerRuntime, store: SharedStore) -> tokio::task::JoinHandle<()> {
    let projects = manager.shared_projects_consumer();
    let heads_repaired = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let created = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let repaired = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let campaign_repaired = Arc::new(std::sync::atomic::AtomicBool::new(false));
    use std::sync::atomic::Ordering::Relaxed;
    manager.spawn_startup_cadence("attribution_backfill", move || {
        let heads_repaired = heads_repaired.clone();
        let (store, projects, created, repaired) = (store.clone(), projects.clone(), created.clone(), repaired.clone());
        let campaign_repaired = campaign_repaired.clone();
        async move {
            if !heads_repaired.load(Relaxed) {
                let store = store.clone();
                match blocking(move || store.repair_live_head_attribution(now_ms() as i64)).await {
                    Ok(_) => heads_repaired.store(true, Relaxed),
                    Err(error) => tracing::warn!(%error, "head session attribution repair failed; the next pass retries missing sessions"),
                }
            }
            // Finish recording legacy subjects before fixing their project ids.
            if !created.load(Relaxed) {
                let store = store.clone();
                match tokio::task::spawn_blocking(move || store.attribution_backfill_batch(now_ms() as i64)).await {
                    Ok(Ok(batch)) => created.store(batch.completed, Relaxed),
                    Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
                    error => tracing::warn!(?error, "attribution backfill pass failed; the next pass resumes from the saved cursor"),
                }
                return ControlFlow::Continue(());
            }
            if !campaign_repaired.load(Relaxed) {
                let store = store.clone();
                match blocking(move || store.repair_campaign_oneshot_projects_batch(now_ms() as i64)).await {
                    Ok(done) => campaign_repaired.store(done, Relaxed),
                    Err(error) => tracing::warn!(%error, "campaign one-shot project repair failed; the next pass resumes from the saved cursor"),
                }
            }
            for _ in 0..4 {
                if repaired.load(Relaxed) {
                    break;
                }
                match repair_page(store.clone(), &projects).await {
                    Ok(true) => {
                        repaired.store(true, Relaxed);
                        break;
                    }
                    Ok(false) => {}
                    Err(error) => {
                        tracing::warn!(%error, "the one-time repair that adds projects to older cost records failed; it retries at the next start");
                        break;
                    }
                }
            }
            if heads_repaired.load(Relaxed) && repaired.load(Relaxed) && campaign_repaired.load(Relaxed) {
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            }
        }
    })
}

async fn repair_page(
    store: SharedStore,
    projects: &SharedProjectsConsumer,
) -> Result<bool, String> {
    let reader = store.clone();
    let Some(batch) =
        blocking(move || reader.prepare_attribution_project_repair(now_ms() as i64)).await?
    else {
        return Ok(true);
    };
    let mut answers = BTreeMap::new();
    for root in batch.roots() {
        if let Some(project) = confirmed_root_project(projects, &root).await? {
            answers.insert(root, project);
        }
    }
    let progress =
        blocking(move || store.apply_attribution_project_repair(batch, &answers, now_ms() as i64))
            .await?;
    if let Some(unresolved) = progress.completed_summary {
        // Info-level tracing lines are filtered out of prefrontal's log, so this
        // one-time summary is written straight to it.
        eprintln!(
            "[{}] cost records repair finished: older mason, one-shot and module sidekick records now name their project and parent where proven; {unresolved} mason and one-shot records had no confirmed project and keep none",
            crate::PREFRONTAL_MODULE_ID
        );
        return Ok(true);
    }
    Ok(false)
}

async fn confirmed_root_project(
    projects: &SharedProjectsConsumer,
    path: &str,
) -> Result<Option<String>, String> {
    let Ok(root) = tokio::fs::canonicalize(path).await else {
        return Ok(None);
    };
    let Some(root) = root.to_str() else {
        return Ok(None);
    };
    match tokio::time::timeout(
        Duration::from_secs(3),
        projects.resolve_admission(root, None),
    )
    .await
    {
        Ok(ProjectAdmission::Resolved {
            project_id,
            gone: Some(false),
            via: ProjectResolveVia::Registered | ProjectResolveVia::Walk,
            ..
        }) => Ok(Some(project_id)),
        // A managed checkout is evidence only if the registry also confirms its source root.
        Ok(ProjectAdmission::Resolved {
            project_id,
            gone: Some(false),
            via: ProjectResolveVia::Containment,
            scope,
            ..
        }) => {
            let Some(source) = scope.source_root else {
                return Ok(None);
            };
            match tokio::time::timeout(
                Duration::from_secs(3),
                projects.resolve_admission(&source, None),
            )
            .await
            {
                Ok(ProjectAdmission::Resolved {
                    project_id: owner,
                    gone: Some(false),
                    via: ProjectResolveVia::Registered | ProjectResolveVia::Walk,
                    ..
                }) if owner == project_id => Ok(Some(owner)),
                Ok(ProjectAdmission::Unavailable { .. }) | Err(_) => {
                    Err("project registry unavailable".into())
                }
                _ => Ok(None),
            }
        }
        Ok(ProjectAdmission::Unavailable { .. }) | Err(_) => {
            Err("project registry unavailable".into())
        }
        _ => Ok(None),
    }
}

async fn blocking<T: Send + 'static>(
    run: impl FnOnce() -> Result<T, prefrontal_core_store::CoreStoreError> + Send + 'static,
) -> Result<T, String> {
    match tokio::task::spawn_blocking(run).await {
        Ok(result) => result.map_err(|err| err.to_string()),
        Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
        Err(error) => Err(error.to_string()),
    }
}
