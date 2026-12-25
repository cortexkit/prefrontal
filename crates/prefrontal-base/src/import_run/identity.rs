use prefrontal_core_store::import_run::{ImportRole, HEAD_SLOT_TAKEN};
use prefrontal_core_store::{
    hire_request::{hire_create_relay_key, HirePlacement},
    AlfonsoCoreStore, CoreStoreError,
};
use serde_json::json;

use crate::agent_hire::{build_create_body, catalog, CreateIdentity};
use crate::agent_identity_relay::{
    dispatch_completing_create_as, dispatch_hire_create, IdentityRelay,
};
use crate::agent_registry_ops::{RegistryCaller, RegistryOpError, OP_CREATE, OP_SET_AVATAR};

use super::{FrozenPick, FrozenProject, ImportRow, OwnerOutcome, Value};

pub(super) const CREATE: &str = OP_CREATE;
pub(super) const AVATAR: &str = OP_SET_AVATAR;
pub(super) const SUPERVISOR_GONE: &str = "import_supervisor_gone";
pub(super) const PERSONA_INSTALL_FAILED: &str = "persona_install_failed";

/// Rows run side by side, and on a new computer each would install the same
/// persona. The first one does; the others wait and find it installed.
static INSTALL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

pub(super) fn launch_harness(pick: &FrozenPick) -> &str {
    match pick.chat.harness.as_str() {
        "oh-my-pi" => "broca",
        harness => harness,
    }
}

pub(super) async fn create(
    store: &AlfonsoCoreStore,
    relay: &dyn IdentityRelay,
    row: &ImportRow,
    project: &FrozenProject,
    pick: &FrozenPick,
    request_key: &str,
) -> Result<OwnerOutcome, CoreStoreError> {
    let relay_key = hire_create_relay_key(request_key);
    let is_recorded = store.agent_identity_relay_intent(&relay_key)?.is_some();
    let is_head = row.role == Some(ImportRole::Head);
    let supervisor = if is_head {
        None
    } else {
        let supervisor = row
            .supervisor_agent_id
            .as_deref()
            .ok_or_else(|| CoreStoreError::new("import hire needs a frozen supervisor".into()))?;
        // An existing intent may already have created the hire. Recover that
        // result under the same key before treating the supervisor as gone.
        if !is_recorded
            && store
                .import_live_project_head(&project.project_id)?
                .as_deref()
                != Some(supervisor)
        {
            return Ok(supervisor_gone(supervisor, None));
        }
        Some(supervisor)
    };
    let machine = store.ensure_local_machine_binding().map_err(|error| {
        CoreStoreError::new(format!("bind import to the local machine: {error}"))
    })?;
    let mut body = build_create_body(CreateIdentity {
        relay_key: &relay_key,
        role: if is_head { "head" } else { "hiree" },
        name: row.name_override.as_deref().unwrap_or(&pick.name),
        tag: row.tag_override.as_deref().unwrap_or(&pick.tag),
        persona_ref: &pick.persona,
        harness: launch_harness(pick),
        bound_folder: &pick.project_root,
        machine: &machine.machine_id,
        project: Some(&project.project_id),
        // An imported head or hire names its project only; a workspace
        // is named only by a workspace head, which an import never makes.
        workspace: None,
        supervisor,
    });
    // A recorded creation is sent again as it was written, with its install.
    let mut installing = None;
    if !is_recorded && pick.persona.starts_with('@') {
        installing = Some(INSTALL.lock().await);
        let project = project.project_id.clone();
        let placement = if is_head {
            HirePlacement::Head(project)
        } else {
            HirePlacement::Hiree(project)
        };
        if let Err(error) = catalog::bind_import_create(
            relay,
            &pick.persona,
            &placement,
            &format!("{request_key}:prepare"),
            &mut body,
        )
        .await
        {
            return Ok(install_failed(&pick.persona, &error.code, &error.message));
        }
    }
    let outcome = dispatch_hire_create(
        store,
        relay,
        body,
        &RegistryCaller::Operator,
        None,
        None,
        false,
    )
    .await;
    drop(installing);
    Ok(match outcome {
        Err(error)
            if error
                .upstream_code
                .as_deref()
                .is_some_and(catalog::is_install_refusal) =>
        {
            tracing::warn!(detail = ?error.detail, "the catalog refused an import's install");
            install_failed(
                &pick.persona,
                error.upstream_code.as_deref().unwrap_or(error.code),
                &error.message,
            )
        }
        Err(error) if is_head && error.upstream_code.as_deref() == Some(HEAD_SLOT_TAKEN) => {
            uncertain(HEAD_SLOT_TAKEN)
        }
        Err(error)
            if error.upstream_code.as_deref() == Some("invalid_supervisor")
                && supervisor.is_some() =>
        {
            supervisor_gone(
                supervisor.expect("import hire supervisor"),
                Some(&error.message),
            )
        }
        Ok(reply)
            if reply
                .pointer("/agent/agent_id")
                .and_then(Value::as_str)
                .is_none() =>
        {
            uncertain("identity_reply_missing_agent")
        }
        outcome => relay_outcome(outcome),
    })
}

/// The app opens the package's own review from these two members, where the
/// person can answer what the import can't ask.
fn install_failed(package: &str, reason: &str, owner_message: &str) -> OwnerOutcome {
    tracing::warn!(
        package,
        reason,
        "an import could not install its Fonso's persona"
    );
    OwnerOutcome::Stop {
        code: PERSONA_INSTALL_FAILED.into(),
        detail: super::detail_with_owner_message(
            json!({"reason": reason, "package": package}),
            Some(owner_message),
        ),
    }
}

/// Whether the same install can succeed a moment later without the person.
pub(super) fn install_may_pass(code: &str, detail: &Value) -> bool {
    code == PERSONA_INSTALL_FAILED
        && matches!(
            detail["reason"].as_str(),
            Some("consumer_refused" | "review_changed" | "review_replaced")
        )
}

fn supervisor_gone(supervisor: &str, owner_message: Option<&str>) -> OwnerOutcome {
    OwnerOutcome::Stop {
        code: SUPERVISOR_GONE.into(),
        detail: super::detail_with_owner_message(json!({"agentId": supervisor}), owner_message),
    }
}

pub(super) async fn avatar(
    store: &AlfonsoCoreStore,
    relay: &dyn IdentityRelay,
    row: &ImportRow,
    pick: &FrozenPick,
    key: &str,
) -> Result<OwnerOutcome, CoreStoreError> {
    let (avatar, version) = pick
        .avatar
        .as_ref()
        .and_then(|avatar| avatar.version.map(|version| (avatar, version)))
        .ok_or_else(|| CoreStoreError::new("missing versioned frozen avatar".into()))?;
    let id = row
        .agent_id
        .as_deref()
        .ok_or_else(|| CoreStoreError::new("avatar needs a created agent".into()))?;
    let outcome = dispatch_completing_create_as(
        store,
        relay,
        OP_SET_AVATAR,
        json!({"request_key": key, "agentId": id, "genome": avatar.genome, "type": avatar.avatar_type, "version": version}),
        &Ok,
        None,
        &RegistryCaller::Operator,
    ).await;
    // The Alfonso already exists. Keep its seeded avatar and record the
    // refusal as the result of this step instead of offering a futile retry.
    Ok(match outcome {
        Err(error) if error.upstream_code.as_deref() == Some("invalid_request") => {
            tracing::warn!(agent_id = id, message = %error.message, "Entorhinal refused the picked import avatar; keeping the seeded avatar");
            OwnerOutcome::Done {
                reply: json!({"code": "invalid_request", "message": error.message, "detail": error.detail}),
                binding: None,
            }
        }
        outcome => relay_outcome(outcome),
    })
}

fn uncertain(code: &str) -> OwnerOutcome {
    OwnerOutcome::Retry {
        code: code.into(),
        retry_after: None,
        progress: None,
    }
}

fn relay_outcome(outcome: Result<Value, RegistryOpError>) -> OwnerOutcome {
    match outcome {
        Ok(reply) => OwnerOutcome::Done {
            reply,
            binding: None,
        },
        Err(error) => {
            if let Some(code) = error.upstream_code {
                return if code == "busy" {
                    uncertain(&code)
                } else {
                    OwnerOutcome::Stop {
                        code,
                        detail: super::detail_with_owner_message(
                            error.detail.unwrap_or(Value::Null),
                            Some(&error.message),
                        ),
                    }
                };
            }
            match error.code {
                "relay_not_sent"
                | "relay_outcome_unknown"
                | "relay_committed_local_pending"
                | "transient_storage_failure"
                | "agent_claim_unavailable" => uncertain(error.code),
                // A local continuation refusal is not an authoritative refusal
                // of agent.create. A different key could create another identity.
                "residence_changed"
                | "agent_held_elsewhere"
                | "agent_archived"
                | "project_root_too_broad"
                | "unknown_agent"
                | "gone" => OwnerOutcome::Stop {
                    code: "owner_unavailable".into(),
                    detail: error.detail.unwrap_or(Value::Null),
                },
                code => OwnerOutcome::Stop {
                    code: code.into(),
                    detail: error.detail.unwrap_or(Value::Null),
                },
            }
        }
    }
}
