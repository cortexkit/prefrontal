//! Resume the pieces of a restore that need this computer or another module.

use std::{path::Path, sync::Arc, time::Duration};

use cortexkit_restore::run::{HereReply, HereSinceRequest};
use prefrontal_base::{head_workspace, projects_consumer::SharedProjectsConsumer};
use prefrontal_core_module::restore::{fonso_refusal_values, plan_here_rows, HereNow};
use prefrontal_core_store::{
    agent_identity_replica::Placement, restored::RestoreStep, AlfonsoCoreStore,
};
use serde_json::{json, Value};
use subc_client_rs::HandlerOutcome;
use subc_protocol::{ErrorBody, Principal};

use crate::{
    app_operation::quick_sessions::{own_folder, Service},
    error_body_outcome, result_outcome, RouteContext,
};

pub(crate) mod chats;
pub(crate) mod kept_sessions;
pub(super) use chats::spawn as spawn_chats;

pub(super) const HERE: &str = HereReply::METHOD;
pub(super) const HERE_SINCE: &str = HereSinceRequest::METHOD;

#[cfg(test)]
mod here_since_tests;
#[cfg(test)]
mod tests;

pub(super) fn machine_done(
    store: &AlfonsoCoreStore,
    now: i64,
) -> Result<(), prefrontal_core_store::CoreStoreError> {
    if let Some(marker) = store
        .restored_marker()?
        .filter(|marker| !marker.is_done(RestoreStep::Machine))
    {
        store.mark_restore_step_done(&marker.run, RestoreStep::Machine, now)?;
    }
    Ok(())
}

pub(super) fn here(
    store: &AlfonsoCoreStore,
    route: Option<&RouteContext>,
    params: Value,
    since: bool,
) -> HandlerOutcome {
    if !route.is_some_and(|route| {
        route.surface == crate::RouteSurface::Management
            && route.scope.is_none()
            && !route.fed_operator
            && !route.harness.starts_with("fed-")
            && matches!(route.carrier, Some(Principal::Direct))
    }) {
        return error_body_outcome(ErrorBody::new(
            "direct_required",
            "Only a local program without a scope can make this request.",
        ));
    }
    let invalid = || {
        error_body_outcome(ErrorBody::new(
            "invalid_params",
            "The request has missing or invalid fields.",
        ))
    };
    let rows = if since {
        let Ok(since) = serde_json::from_value::<HereSinceRequest>(params) else {
            return invalid();
        };
        store.restore_here_since(since.since_ms)
    } else if params == json!({}) {
        store.restore_here().map(|fonsos| (fonsos, Vec::new()))
    } else {
        return invalid();
    };
    let here = match rows {
        Ok((here, sessions)) => match plan_here_rows(here, sessions) {
            Ok(here) => here,
            Err(arrived) => {
                return result_outcome(json!(HereReply::refused(
                    prefrontal_core::causes::restore::FONSO_NOT_MADE_HERE.code,
                    fonso_refusal_values(&arrived),
                )))
            }
        },
        Err(error) => {
            tracing::warn!(%error, "restore could not read the Fonsos living here");
            HereNow::Unreadable
        }
    };
    result_outcome(json!(HereReply::rows(here.rows())))
}

pub(super) fn spawn(
    store: Arc<AlfonsoCoreStore>,
    projects: SharedProjectsConsumer,
    quick: Arc<Service>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut retry = tokio::time::interval(Duration::from_secs(5));
        retry.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            let changed = projects.placement_changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            match refresh(&store, &projects, &quick).await {
                Ok(false) => break,
                Ok(true) => {}
                Err(error) => tracing::warn!(%error, "restore could not finish finding folders"),
            }
            tokio::select! { _ = changed => {}, _ = retry.tick() => {} }
        }
    })
}

pub(super) fn spawn_moves(
    store: Arc<AlfonsoCoreStore>,
    receiver: Arc<impl prefrontal_core_module::agent_move::MoveReceiver + 'static>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        // Each try composes a plan and asks the runner, and a chat that the runner
        // no longer has may never come back.
        let mut pause = Duration::from_secs(5);
        loop {
            match prefrontal_core_module::agent_move::resume_restored_moves(
                &store,
                receiver.as_ref(),
                crate::now_ms() as i64,
            )
            .await
            {
                Ok(false) => break,
                Ok(true) => (),
                Err(error) => tracing::warn!(%error, "restore could not resume installed moves"),
            }
            tokio::time::sleep(pause).await;
            pause = (pause * 2).min(Duration::from_secs(300));
        }
    })
}

async fn refresh(
    store: &AlfonsoCoreStore,
    projects: &SharedProjectsConsumer,
    quick: &Service,
) -> Result<bool, String> {
    let Some(marker) = store.restored_marker().map_err(|e| e.to_string())? else {
        return Ok(false);
    };
    if !marker.is_done(RestoreStep::Residence) || !marker.is_done(RestoreStep::Machine) {
        return Ok(true);
    }
    let placements = if projects.placement_last_success_ms().is_some() {
        store
            .agent_placement_snapshot()
            .map_err(|e| e.to_string())?
            .map(|snapshot| snapshot.projects)
            .unwrap_or_default()
    } else {
        Vec::new()
    };
    let heads = store.restored_head_folders().map_err(|e| e.to_string())?;
    let sessions = store.restored_quick_folders().map_err(|e| e.to_string())?;
    let mut pending = false;
    let mut own_error = None;
    let now = crate::now_ms() as i64;
    for head in heads {
        match store
            .restored_fonso_home_wait(&head.agent)
            .map_err(|e| e.to_string())?
        {
            Some(prefrontal_core_store::fonso_admission::FonsoWait::NotHere) => continue,
            Some(_) => {
                pending = true;
                continue;
            }
            None => (),
        }
        let path = match &head.project {
            None => match head_workspace::create_private_workspace(store, &head.agent) {
                Ok(path) => Some(path),
                Err(error) => {
                    own_error = Some(error.to_string());
                    None
                }
            },
            Some(project) if store.entorhinal_residence_is_current() => {
                project_folder(
                    projects,
                    &placements,
                    project,
                    head.old_path.as_deref(),
                    head.last_name.as_deref(),
                )
                .await
            }
            Some(_) => None,
        };
        if let Some(path) = path {
            if store
                .bind_restored_head_folder(&head, &path, now)
                .map_err(|e| e.to_string())?
            {
                prefrontal_core_module::scope_owner::scope_set_changed();
                store
                    .inbox_project_placement_changed(now)
                    .map_err(|e| e.to_string())?;
            } else {
                pending = true;
            }
        } else {
            pending = true;
        }
    }
    for session in sessions {
        let _owned_folder_lock = if session.own {
            Some(quick.lock("session", &session.id).await)
        } else {
            None
        };
        let path = if session.own {
            match own_folder::create_restored(store, &session) {
                Ok(Some(path)) => Some(path),
                Ok(None) => continue,
                Err(error) => {
                    own_error = Some(error.to_string());
                    None
                }
            }
        } else if let Some(project) = &session.project {
            project_folder(
                projects,
                &placements,
                project,
                Some(&session.folder),
                Path::new(&session.folder)
                    .file_name()
                    .and_then(|name| name.to_str()),
            )
            .await
        } else {
            None
        };
        if let Some(path) = path {
            quick
                .changed(&session.id, false, || {
                    store.bind_restored_quick_folder(&session, &path)
                })
                .map_err(|e| e.message)?;
            prefrontal_core_module::scope_owner::scope_set_changed();
        } else {
            pending = true;
        }
    }
    if let Some(error) = own_error {
        return Err(error);
    }
    if !marker.is_done(RestoreStep::Folders) {
        store
            .mark_restore_step_done(&marker.run, RestoreStep::Folders, now)
            .map_err(|e| e.to_string())?;
    }
    Ok(pending
        || store
            .has_restored_head_folders()
            .map_err(|e| e.to_string())?)
}

async fn project_folder(
    projects: &SharedProjectsConsumer,
    placements: &[Placement],
    project: &str,
    old: Option<&str>,
    last_name: Option<&str>,
) -> Option<String> {
    let placement = placements
        .iter()
        .find(|placement| placement.project_id == project)?;
    let mut candidates: Vec<_> = placement.roots.iter().map(String::as_str).collect();
    candidates.sort_unstable_by_key(|path| {
        (
            Some(*path) != old,
            Path::new(path).file_name().and_then(|name| name.to_str()) != last_name,
            *path,
        )
    });
    for candidate in candidates {
        if Path::new(candidate).is_dir()
            && prefrontal_base::task_lifecycle::launch_admission::require_folder_approval(
                projects,
                candidate,
                Some(project),
                true,
            )
            .await
            .is_ok()
        {
            return Some(candidate.to_owned());
        }
    }
    None
}
