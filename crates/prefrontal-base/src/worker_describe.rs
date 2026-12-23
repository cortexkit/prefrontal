//! Names Prefrontal's scoped work for Cingulate's approval cards.

use prefrontal_core_store::{worker_describe::ScopeSubject, AlfonsoCoreStore};
use serde::Serialize;
use serde_json::{json, Value};
use subc_protocol::Principal;

use crate::{agent_details, op_error::ManagerOpError, work_graph_read};

pub const OP: &str = "worker.describe";

pub fn unauthorized() -> ManagerOpError {
    ManagerOpError {
        code: "unauthorized_caller",
        message: "worker.describe answers only Cingulate.".into(),
    }
}

fn unknown() -> ManagerOpError {
    ManagerOpError {
        code: "scope_unknown",
        message: "Prefrontal didn't issue this scope, or it ended more than 30 days ago.".into(),
    }
}

#[derive(Serialize)]
struct Description<'a> {
    scope_ref: &'a str,
    kind: &'static str,
    title: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    work_item_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    head_agent_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    head_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    module_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    ended: Option<bool>,
}

pub fn describe(
    store: &AlfonsoCoreStore,
    principal: Option<&Principal>,
    params: Value,
    cutoff: i64,
) -> Result<Value, ManagerOpError> {
    if !matches!(principal, Some(Principal::Reserved { module_id }) if module_id == "cingulate") {
        return Err(unauthorized());
    }
    let scope_ref = params["scope_ref"]
        .as_str()
        .filter(|reference| !reference.trim().is_empty())
        .ok_or_else(|| {
            ManagerOpError::invalid(
                "worker.describe needs scope_ref, the scope ref from the daemon's stamp.",
            )
        })?;
    let scoped_work = store
        .scoped_work(scope_ref, cutoff)
        .map_err(store_error)?
        .ok_or_else(unknown)?;
    let (kind, title, work_item_id, module_id) = match scoped_work.subject {
        ScopeSubject::Head => (
            "head",
            scoped_work.head.as_ref().ok_or_else(unknown)?.name.clone(),
            None,
            None,
        ),
        ScopeSubject::Mason {
            task_id,
            work_item_id,
        } => {
            let title = title_for(store, Some(&task_id), "Mason work")?;
            ("mason", title, work_item_id, None)
        }
        ScopeSubject::Sidekick {
            request_id,
            module_id,
        } => {
            let title = title_for(
                store,
                request_id.as_deref(),
                crate::sidekick::SIDEKICK_KIND_NAME,
            )?;
            ("sidekick", title, None, module_id)
        }
        ScopeSubject::Seat {
            consult_id,
            kind,
            attempt,
        } => {
            let (wire_kind, fallback) = match kind.as_str() {
                "spec" => ("campaign_seat", "Spec campaign"),
                "campaign" => ("campaign_seat", "Athena campaign"),
                _ => ("consult_seat", "Athena consult"),
            };
            let title = title_for(store, consult_id.as_deref(), fallback)?;
            let role = attempt.map_or_else(
                || {
                    if consult_id.is_some() {
                        "Follow-up reader".into()
                    } else {
                        "Seat".into()
                    }
                },
                |(phase, subject)| work_graph_read::attempt_role(&kind, &phase, &subject),
            );
            (wire_kind, format!("{title} · {role}"), None, None)
        }
    };
    let (head_agent_id, head_name) = scoped_work
        .head
        .map_or((None, None), |head| (Some(head.agent_id), Some(head.name)));
    Ok(json!(Description {
        scope_ref,
        kind,
        title,
        work_item_id,
        head_agent_id,
        head_name,
        module_id,
        ended: scoped_work.ended.then_some(true),
    }))
}

fn title_for(
    store: &AlfonsoCoreStore,
    id: Option<&str>,
    fallback: &str,
) -> Result<String, ManagerOpError> {
    if let Some(id) = id {
        if let Some((row, _)) = store.agent_details_work_row(id).map_err(store_error)? {
            return agent_details::work_title(store, &row)
                .map_err(|error| store_error(error.message));
        }
    }
    Ok(fallback.to_owned())
}

fn store_error(error: impl std::fmt::Display) -> ManagerOpError {
    tracing::warn!(%error, "worker.describe could not read scoped work");
    ManagerOpError::store("Prefrontal couldn't read its scope records. Try again in a minute.")
}
