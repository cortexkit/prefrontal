use super::*;

use cortexkit_role_tool_provider::catalog::{composition_digest, CatalogAnswer, CatalogRequest};
use prefrontal_base::{
    forwarding_provider::system_text::{answer_body, ResolvedText},
    persona::{revision::StoredTemplateBundle, template::TemplateBundle},
    scope_owner::{quick_sessions::quick_session_scope, reserved, same_principal},
};
use subc_protocol::scope::ScopeKind;

/// The runner of a quick chat reads the plan's items from core under the chat's
/// scope, and core serves it no tool, so these two reads are all it may do.
/// `None` leaves every other caller and scope to the general carrier table,
/// which knows only sessions with a session row.
pub(crate) fn check_runner_grant(
    state: &CoreState,
    route: &RouteContext,
    operation: &str,
) -> Option<Result<(), ErrorBody>> {
    let stamp = route.scope.as_ref().filter(|stamp| {
        stamp.kind == ScopeKind::Head
            && stamp.attributes.agent_id.is_none()
            && same_principal(&stamp.owner, &reserved(prefrontal_core::MODULE_ID))
    })?;
    let row = match state.store.quick_session_for_scope(&stamp.scope_ref) {
        Ok(row) => row?,
        Err(error) => return Some(Err(store_error(error))),
    };
    let carrier = route.carrier.as_ref()?;
    if !same_principal(carrier, &reserved(&row.runner)) {
        return None;
    }
    Some(match operation {
        "role.describe" | "tool.catalog" => Ok(()),
        _ => Err(ErrorBody::new(
            prefrontal_base::carrier_ops::NOT_PERMITTED,
            format!("carrier {carrier:?} may not call {operation:?} under a quick session's scope"),
        )),
    })
}

pub(crate) fn serve_catalog(
    state: &CoreState,
    route: &RouteContext,
    arguments: &Value,
) -> Option<HandlerOutcome> {
    let stamp = route.scope.as_ref()?;
    if stamp.kind != ScopeKind::Head || stamp.attributes.agent_id.is_some() {
        return None;
    }
    let row = match state.store.quick_session_for_scope(&stamp.scope_ref) {
        Ok(Some(row)) => row,
        Ok(None) => return None,
        Err(error) => return Some(error_body_outcome(store_error(error))),
    };
    let stamp_expected = quick_session_scope(&row);
    let owner = reserved(prefrontal_core::MODULE_ID);
    let runner = reserved(&row.runner);
    let reply = if !same_principal(&stamp.owner, &owner)
        || stamp.scope_epoch != stamp_expected.scope_epoch
        || stamp.attributes != stamp_expected.attributes
        || stamp.project_id != stamp_expected.project_id
        || stamp.workdir != stamp_expected.workdir
        || !route.carrier.as_ref().is_some_and(|carrier| {
            same_principal(carrier, &owner) || same_principal(carrier, &runner)
        }) {
        Err(refusal("scope_not_owned"))
    } else {
        render(&row, arguments, state.manager.persona.catalog_consumer())
    };
    Some(match reply {
        Ok(value) => HandlerOutcome::Response(value.to_string().into_bytes()),
        Err(error) => error_body_outcome(error),
    })
}

pub(super) fn render(
    row: &StoredSession,
    arguments: &Value,
    catalog: Option<&CatalogConsumer>,
) -> Reply {
    let request: CatalogRequest =
        serde_json::from_value(arguments.clone()).map_err(|_| refusal("invalid_params"))?;
    let item = request
        .system_text
        .as_ref()
        .filter(|item| item.preset.as_deref() == Some(plan::PRESET) && item.params.is_empty())
        .ok_or_else(|| refusal("invalid_params"))?;
    if request.preset.is_some() || !request.params.is_empty() || request.notice_templates.is_some()
    {
        return Err(refusal("invalid_params"));
    }
    let revision = personas::check_archive(row, catalog)?;
    let templates: StoredTemplateBundle = serde_json::from_str(&row.persona_templates_json)
        .map_err(|_| refusal("session_store_unavailable"))?;
    let options = prefrontal_base::persona::manifest::revision_options(&revision.manifest)
        .map_err(|_| refusal("session_store_unavailable"))?;
    let options: serde_json::Map<String, Value> = options
        .into_iter()
        .map(|option| (option.id, json!(option.default)))
        .collect();
    let text = TemplateBundle::from(templates)
        .render(&json!({"model":{"id":row.model_id}, "options":options}))
        .map_err(|error| {
            tracing::debug!(code = %error.code, "could not render frozen quick-session persona");
            refusal("persona_unavailable")
        })?;
    let digest = request
        .composition
        .as_ref()
        .map(|value| composition_digest(&json!(value)))
        .transpose()
        .map_err(|_| refusal("invalid_params"))?;
    let body = answer_body(
        item,
        ResolvedText {
            source: json!({"persona":row.persona,"version":row.persona_version,"incarnation":row.persona_incarnation,"text":text}),
            text,
        },
        digest.clone(),
        &[],
    );
    let digest_value = json!({"tools":[],"system_text":body,"composition_digest":digest});
    let catalog_digest = prefrontal_base::fetch_plan::plan::jcs_digest(&digest_value)
        .map_err(|_| refusal("invalid_params"))?;
    if request.digest_only == Some(true) {
        return Ok(json!({"generation":"1","catalog_digest":catalog_digest}));
    }
    let mut answer = CatalogAnswer::new("1", catalog_digest).with_system_text(body);
    if let Some(digest) = digest {
        answer = answer.with_composition_digest(digest);
    }
    serde_json::to_value(answer).map_err(|_| refusal("invalid_params"))
}
