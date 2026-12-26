//! `system_text` on core's `tool.catalog`: a head's persona text and a
//! worker's role text, served as the system-prompt item of a fetch plan.
//!
//! Core's persona text is the one fetched item chosen by who is asking
//! rather than only by preset, params and composition, so it is served only
//! when every one of these holds, each refused by its own code otherwise:
//! - the route is under a scope core itself owns ([`codes::SCOPE_REQUIRED`],
//!   [`codes::SCOPE_NOT_OWNED`]), opened with that scope's current epoch
//!   ([`codes::SCOPE_EPOCH_MISMATCH`]);
//! - on a head scope, the stamp carries an `agent_id` and the text is that
//!   agent's ([`codes::AGENT_REQUIRED`]); params naming any other agent are
//!   refused ([`codes::AGENT_MISMATCH`]);
//! - the route was opened by the scope's owner or by a carrier core lists as
//!   a rendering carrier for that scope ([`codes::CARRIER_NOT_PERMITTED`]).
//!
//! A worker scope carries no agent. It gets role text (the `persona.material`
//! `kind=role` resolution), gated on the worker scope core launched.
//!
//! Nothing here caches: every fetch, `digest_only` included, re-reads the
//! scope row and re-resolves the text, so a fetch under one scope can never
//! be answered from another's.

use prefrontal_core_store::{
    agent_configuration::PersonaOptionValues,
    session_scope::{SessionScopeKind, SessionScopeRow},
};
use serde::Serialize;
use serde_json::{json, Map, Value};
use subc_protocol::scope::{ScopeKind, ScopeStamp};
use subc_protocol::{ErrorBody, Principal};

use crate::fetch_plan::head_selection::{HeadSelection, PARAM as HEAD_SELECTION_PARAM};
pub use crate::mason_text::CatalogMasonText;
use crate::mason_text::TEXT_PARAM as CATALOG_MASON_TEXT_PARAM;
use crate::tool_provider_errors as errors;
use cortexkit_role_tool_provider::catalog::{SystemTextAnswer, SystemTextItem};

use super::{PRESET_HEAD, PRESET_READER, PRESET_WORKER};

pub const OPTIONS_PARAM: &str = "options";
pub const MESSAGE_TOOL_PARAM: &str = "message_tool";
pub const OPTIONS_REVISION_PARAM: &str = "options_revision";

/// Refusal codes for a `system_text` request, one per failed condition.
pub mod codes {
    /// The route carries no scope stamp.
    pub const SCOPE_REQUIRED: &str = "system_text_scope_required";
    /// The stamped scope is not a live scope core owns.
    pub const SCOPE_NOT_OWNED: &str = "system_text_scope_not_owned";
    /// The route was opened with an epoch other than the scope's current one.
    pub const SCOPE_EPOCH_MISMATCH: &str = "system_text_scope_epoch_mismatch";
    /// A head scope's stamp carries no `agent_id`.
    pub const AGENT_REQUIRED: &str = "system_text_agent_required";
    /// The request (or the stamp) names an agent other than the scope's own.
    pub const AGENT_MISMATCH: &str = "system_text_agent_mismatch";
    /// The route's carrier is neither the scope's owner nor a rendering carrier.
    pub const CARRIER_NOT_PERMITTED: &str = "system_text_carrier_not_permitted";
    /// A head persona request carries no `params.model`. Persona text varies
    /// with the model, and core never guesses one.
    pub const MODEL_REQUIRED: &str = "system_text_model_required";
}

/// What the daemon proved about the route a fetch arrived on.
#[derive(Debug, Clone, Copy, Default)]
pub struct TextRoute<'a> {
    /// The principal that opened the route: the scope's owner or a carrier.
    pub carrier: Option<&'a Principal>,
    /// The scope stamp the daemon put on the route, if it was opened scoped.
    pub stamp: Option<&'a ScopeStamp>,
}

/// The model a head's persona text is rendered for, from `params.model`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct TextModel {
    pub provider: String,
    pub id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub variant: Option<String>,
}

/// Whose text a fetch may be answered with, after every gate passed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TextSubject {
    /// A head scope: the stamped agent's persona text for `model`.
    Head {
        agent_id: String,
        row: SessionScopeRow,
        model: TextModel,
        selection: Option<HeadSelection>,
        options: Option<PersonaOptionValues>,
        /// The persona revision that the plan's item names, as echoed by the runner.
        revision: Option<String>,
    },
    /// A core-launched worker scope: `role`'s text for the worker's task.
    Worker {
        task_id: String,
        row: SessionScopeRow,
        role: String,
        catalog_mason: Option<CatalogMasonText>,
    },
}

/// Text resolved for one fetch, and what it was resolved from.
#[derive(Debug, Clone, PartialEq)]
pub struct ResolvedText {
    pub text: String,
    /// The resolution's own inputs (for persona material, its source revision
    /// and context hashes). They enter `preflight_digest`, so a change to the
    /// persona sources or the rendered context moves it.
    pub source: Value,
}

/// Where the text comes from: the persona resolution in production, a fixed
/// table in tests.
pub trait SystemTextSource {
    /// Resolve the text for `subject`. `composed_tools` is the session's final
    /// tool-name set from the request's composition, sorted, every provider's
    /// tools included: persona text is written against the whole session.
    fn resolve(
        &self,
        subject: &TextSubject,
        composed_tools: &[String],
    ) -> Result<ResolvedText, ErrorBody>;
}

/// Everything a catalog answer needs to serve `system_text`.
pub struct TextFetch<'a> {
    pub route: TextRoute<'a>,
    /// Core's own module id: the owner every core scope names.
    pub core_module_id: &'a str,
    /// Core's scope row for a ref, live or removed; `None` for a ref core
    /// never registered.
    pub scope: &'a dyn Fn(&str) -> Result<Option<SessionScopeRow>, String>,
    /// Who core renders text for on a scope besides itself.
    pub rendering_carriers: &'a dyn Fn(&SessionScopeRow) -> Vec<Principal>,
    pub source: &'a dyn SystemTextSource,
}

fn refusal(code: &str, message: impl Into<String>) -> ErrorBody {
    ErrorBody::new(code, message)
}

fn params_field(key: &str) -> String {
    format!("system_text.params.{key}")
}

/// Keys that name an agent. Persona text is selected by the stamp alone, so
/// any of these naming another agent is refused.
const AGENT_KEYS: &[&str] = &["agent_id", "agent"];

/// Refuse params that name an agent other than `allowed` (no agent at all on
/// a worker scope). Naming the stamped agent itself changes nothing.
fn check_named_agent(params: &Map<String, Value>, allowed: Option<&str>) -> Result<(), ErrorBody> {
    for key in AGENT_KEYS {
        let Some(named) = params.get(*key) else {
            continue;
        };
        if named.as_str().is_some() && named.as_str() == allowed {
            continue;
        }
        return Err(refusal(
            codes::AGENT_MISMATCH,
            match allowed {
                Some(agent) => format!(
                    "system_text params name agent {named}; this scope serves only its stamped agent {agent:?}"
                ),
                None => format!(
                    "system_text params name agent {named}; a worker scope has no agent"
                ),
            },
        )
        .with_detail(json!({ "field": params_field(key) })));
    }
    Ok(())
}

fn nonempty_string(value: &Value, field: &str) -> Result<String, ErrorBody> {
    value
        .as_str()
        .filter(|text| !text.trim().is_empty())
        .map(str::to_owned)
        .ok_or_else(|| {
            errors::invalid_request(field, format!("{field} must be a non-empty string"))
        })
}

/// `params.model`: `{provider, id, variant?}` and nothing else.
fn parse_model(params: &Map<String, Value>) -> Result<TextModel, ErrorBody> {
    let field = params_field("model");
    let Some(value) = params.get("model") else {
        return Err(refusal(
            codes::MODEL_REQUIRED,
            "a head persona request must name the session's model as params.model {provider, id, variant?}",
        )
        .with_detail(json!({ "field": field })));
    };
    let Some(object) = value.as_object() else {
        return Err(errors::invalid_request(
            &field,
            "params.model must be an object {provider, id, variant?}",
        ));
    };
    if let Some(key) = object
        .keys()
        .find(|key| !matches!(key.as_str(), "provider" | "id" | "variant"))
    {
        return Err(errors::invalid_request(
            &format!("{field}.{key}"),
            format!("params.model has no member {key}"),
        ));
    }
    let member = |key: &str| {
        object
            .get(key)
            .ok_or_else(|| {
                errors::invalid_request(
                    &format!("{field}.{key}"),
                    format!("params.model is missing {key}"),
                )
            })
            .and_then(|value| nonempty_string(value, &format!("{field}.{key}")))
    };
    Ok(TextModel {
        provider: member("provider")?,
        id: member("id")?,
        variant: object
            .get("variant")
            .map(|value| nonempty_string(value, &format!("{field}.variant")))
            .transpose()?,
    })
}

fn refuse_unknown_params(params: &Map<String, Value>, known: &[&str]) -> Result<(), ErrorBody> {
    match params
        .keys()
        .find(|key| !known.contains(&key.as_str()) && !AGENT_KEYS.contains(&key.as_str()))
    {
        Some(key) => Err(errors::invalid_request(
            &params_field(key),
            format!("prefrontal's system_text has no param {key}"),
        )),
        None => Ok(()),
    }
}

/// The refusal codes one op uses for the shared scope gate, so each op names
/// its own refusals while the checks stay one implementation.
#[derive(Debug, Clone, Copy)]
pub struct GateCodes {
    pub scope_required: &'static str,
    pub scope_not_owned: &'static str,
    pub scope_epoch_mismatch: &'static str,
    pub agent_required: &'static str,
    pub agent_mismatch: &'static str,
    pub carrier_not_permitted: &'static str,
}

/// The `system_text` refusal codes.
pub const SYSTEM_TEXT_GATE: GateCodes = GateCodes {
    scope_required: codes::SCOPE_REQUIRED,
    scope_not_owned: codes::SCOPE_NOT_OWNED,
    scope_epoch_mismatch: codes::SCOPE_EPOCH_MISMATCH,
    agent_required: codes::AGENT_REQUIRED,
    agent_mismatch: codes::AGENT_MISMATCH,
    carrier_not_permitted: codes::CARRIER_NOT_PERMITTED,
};

/// What the scope gate reads: the route's proof, core's id and scope rows,
/// and core's rendering-carrier list.
pub struct ScopeGate<'a> {
    pub route: TextRoute<'a>,
    pub core_module_id: &'a str,
    pub scope: &'a dyn Fn(&str) -> Result<Option<SessionScopeRow>, String>,
    pub rendering_carriers: &'a dyn Fn(&SessionScopeRow) -> Vec<Principal>,
}

impl TextFetch<'_> {
    fn gate(&self) -> ScopeGate<'_> {
        ScopeGate {
            route: self.route,
            core_module_id: self.core_module_id,
            scope: self.scope,
            rendering_carriers: self.rendering_carriers,
        }
    }
}

/// The shared scope gate: the route
/// is under a live scope core owns, opened with its current epoch, by the
/// scope's owner or a carrier core lists as a rendering carrier for it.
/// Returns the scope's row and the route's stamp.
pub fn check_scope<'a>(
    gate: &ScopeGate<'a>,
    codes: &GateCodes,
) -> Result<(SessionScopeRow, &'a ScopeStamp), ErrorBody> {
    let Some(stamp) = gate.route.stamp else {
        return Err(refusal(
            codes.scope_required,
            "prefrontal serves this only on a route opened under a scope it owns",
        ));
    };
    let owner = Principal::Reserved {
        module_id: gate.core_module_id.to_owned(),
    };
    if !crate::scope_owner::same_principal(&stamp.owner, &owner) {
        return Err(refusal(
            codes.scope_not_owned,
            format!(
                "the route's scope belongs to {:?}, not {}",
                stamp.owner, gate.core_module_id
            ),
        ));
    }
    let row = (gate.scope)(&stamp.scope_ref)
        .map_err(|error| ErrorBody::new("store_error", format!("read scope: {error}")))?
        .filter(|row| row.removed_at.is_none())
        .ok_or_else(|| {
            refusal(
                codes.scope_not_owned,
                format!(
                    "{} holds no live scope {}",
                    gate.core_module_id, stamp.scope_ref
                ),
            )
        })?;
    let kinds_agree = matches!(
        (&row.kind, &stamp.kind),
        (SessionScopeKind::Head, ScopeKind::Head) | (SessionScopeKind::Worker, ScopeKind::Worker)
    );
    if !kinds_agree {
        return Err(refusal(
            codes.scope_not_owned,
            format!(
                "scope {} is not the kind of scope {} registered",
                stamp.scope_ref, gate.core_module_id
            ),
        ));
    }
    if stamp.scope_epoch != row.scope_epoch {
        return Err(refusal(
            codes.scope_epoch_mismatch,
            format!(
                "the route was opened at epoch {} of scope {}; its epoch is {}",
                stamp.scope_epoch, stamp.scope_ref, row.scope_epoch
            ),
        ));
    }
    // Checked before anything the request names, so a carrier that may not
    // fetch learns nothing about the scope's agent or params.
    let permitted = gate.route.carrier.is_some_and(|carrier| {
        crate::scope_owner::same_principal(carrier, &owner)
            || (gate.rendering_carriers)(&row)
                .iter()
                .any(|allowed| crate::scope_owner::same_principal(allowed, carrier))
    });
    if !permitted {
        return Err(refusal(
            codes.carrier_not_permitted,
            format!(
                "{:?} is neither the owner of scope {} nor a rendering carrier for it",
                gate.route.carrier, stamp.scope_ref
            ),
        ));
    }
    Ok((row, stamp))
}

/// On a head scope: the stamp's `agent_id`, which must be the agent the scope
/// belongs to.
pub fn check_head_agent(
    row: &SessionScopeRow,
    stamp: &ScopeStamp,
    codes: &GateCodes,
) -> Result<String, ErrorBody> {
    let Some(agent_id) = stamp.attributes.agent_id.clone() else {
        return Err(refusal(
            codes.agent_required,
            "this is served only for the stamp's agent_id, and this stamp carries none",
        ));
    };
    if row.agent_id.as_deref() != Some(agent_id.as_str()) {
        return Err(refusal(
            codes.agent_mismatch,
            format!(
                "the stamp names agent {agent_id:?}; scope {} belongs to another agent",
                stamp.scope_ref
            ),
        ));
    }
    Ok(agent_id)
}

/// Check every gate for one `system_text` request and say whose text it gets.
pub fn authorize(fetch: &TextFetch<'_>, item: &SystemTextItem) -> Result<TextSubject, ErrorBody> {
    let (row, stamp) = check_scope(&fetch.gate(), &SYSTEM_TEXT_GATE)?;
    let preset = item.preset.as_deref();
    let subject = match row.kind {
        SessionScopeKind::Head => {
            let agent_id = check_head_agent(&row, stamp, &SYSTEM_TEXT_GATE)?;
            check_named_agent(&item.params, Some(&agent_id))?;
            if let Some(preset) = preset.filter(|preset| *preset != PRESET_HEAD) {
                return Err(errors::invalid_request(
                    "system_text.preset",
                    format!("a head scope serves the {PRESET_HEAD:?} preset, not {preset:?}"),
                ));
            }
            refuse_unknown_params(
                &item.params,
                &[
                    "model",
                    HEAD_SELECTION_PARAM,
                    OPTIONS_PARAM,
                    MESSAGE_TOOL_PARAM,
                    OPTIONS_REVISION_PARAM,
                ],
            )?;
            let model = parse_model(&item.params)?;
            let options = item
                .params
                .get(OPTIONS_PARAM)
                .map(|param| {
                    serde_json::from_value(param.clone()).map_err(|error| {
                        errors::invalid_request(&params_field(OPTIONS_PARAM), error.to_string())
                    })
                })
                .transpose()?;
            TextSubject::Head {
                agent_id,
                row: row.clone(),
                model,
                selection: HeadSelection::parse(item.params.get(HEAD_SELECTION_PARAM))?,
                options,
                revision: item
                    .params
                    .get(OPTIONS_REVISION_PARAM)
                    .and_then(serde_json::Value::as_str)
                    .map(str::to_owned),
            }
        }
        SessionScopeKind::Worker => {
            // A worker never carries an agent, its head's included.
            if let Some(agent_id) = &stamp.attributes.agent_id {
                return Err(refusal(
                    codes::AGENT_MISMATCH,
                    format!("a worker scope carries no agent, and this stamp names {agent_id:?}"),
                ));
            }
            check_named_agent(&item.params, None)?;
            if let Some(preset) =
                preset.filter(|preset| !matches!(*preset, PRESET_WORKER | PRESET_READER))
            {
                return Err(errors::invalid_request(
                    "system_text.preset",
                    format!(
                        "a worker scope serves the {PRESET_WORKER:?} or {PRESET_READER:?} preset, not {preset:?}"
                    ),
                ));
            }
            refuse_unknown_params(&item.params, &["role", CATALOG_MASON_TEXT_PARAM])?;
            let role_field = params_field("role");
            let role = item
                .params
                .get("role")
                .ok_or_else(|| {
                    errors::invalid_request(&role_field, "a role request must name params.role")
                })
                .and_then(|value| nonempty_string(value, &role_field))?;
            if !crate::persona::role::is_valid_role_id(&role) {
                return Err(errors::invalid_request(
                    &role_field,
                    format!("{role:?} is not a role identifier"),
                ));
            }
            let catalog_mason = item
                .params
                .get(CATALOG_MASON_TEXT_PARAM)
                .map(|param| {
                    let field = params_field(CATALOG_MASON_TEXT_PARAM);
                    if role != "mason" {
                        return Err(errors::invalid_request(
                            &field,
                            format!("{field} is accepted only with role \"mason\""),
                        ));
                    }
                    serde_json::from_value(param.clone()).map_err(|_| {
                        errors::invalid_request(
                            &field,
                            format!("{field} isn't a valid catalog mason text request"),
                        )
                    })
                })
                .transpose()?;
            let Some(task_id) = row.task_id.clone() else {
                return Err(refusal(
                    codes::SCOPE_NOT_OWNED,
                    format!("scope {} is not a worker core launched", stamp.scope_ref),
                ));
            };
            TextSubject::Worker {
                task_id,
                row: row.clone(),
                role,
                catalog_mason,
            }
        }
    };

    Ok(subject)
}

/// Every tool name in a composition, sorted and without repeats. The
/// composition is opaque to providers beyond resolving their own text, so a
/// member that is not the expected shape contributes nothing.
pub fn composed_tool_names(composition: Option<&Map<String, Value>>) -> Vec<String> {
    let mut names: Vec<String> = composition
        .and_then(|composition| composition.get("providers"))
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|provider| provider.get("tools").and_then(Value::as_array))
        .flatten()
        .filter_map(|tool| tool.get("name").and_then(Value::as_str))
        .map(str::to_owned)
        .collect();
    names.sort();
    names.dedup();
    names
}

/// Build the answer for resolved text.
///
/// - `item_digest`: SHA-256 of the text's UTF-8 bytes, the bytes the item
///   puts on the model's wire.
/// - `preflight_digest`: the RFC 8785 digest of core's inputs for the item:
///   its preset, its params and the resolution's source. It does not depend
///   on the composition.
/// - `composition_digest`: the request's composition digest, absent when the
///   request carried none.
/// - `tool_names`: the reply's own tools, sorted and without repeats. The
///   contract requires it whenever `text` is present: the runner compares it
///   with the tools fetched from core in the same reply and refuses the plan
///   when they differ.
pub fn answer_body(
    item: &SystemTextItem,
    resolved: ResolvedText,
    composition_digest: Option<String>,
    reply_tools: &[&str],
) -> SystemTextAnswer {
    let mut preflight = json!({
        "params": item.params,
        "source": resolved.source,
    });
    if let Some(preset) = &item.preset {
        preflight["preset"] = json!(preset);
    }
    let answer = SystemTextAnswer::new(
        crate::persona::revision::sha256_hex_bytes(resolved.text.as_bytes()),
        prefrontal_core::rfc8785::canonical_digest(&preflight)
            .expect("system_text inputs built from decoded JSON canonicalize"),
    )
    .with_text(resolved.text)
    .with_tool_names(reply_tools.iter().copied());
    match composition_digest {
        Some(digest) => answer.with_composition_digest(digest),
        None => answer,
    }
}

/// A plan item whose `params.model` disagrees with the send's model.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlanModelMismatch {
    /// The plan list and provider of the item, e.g. `system_text_items` /
    /// `prefrontal-core`.
    pub list: String,
    pub provider: String,
    pub planned: Value,
    pub sent: Value,
}

/// The rule every core path that sends a Broca plan must check before each
/// send of the episode: every plan item that names a model must match the
/// send's `{provider, model, variant?}`. A tool catalog selector uses
/// `{provider, model}`; a persona item uses `{provider, id, variant?}`.
/// The send's variant only matters when the plan item states one.
///
/// A plan is frozen for its episode, so a head whose model changes must start
/// a new episode with a new plan; it may never send the new model under the
/// old plan. A plan item without a model (such as worker role text) always passes.
pub fn check_plan_model(plan: &Value, send_model: &Value) -> Result<(), PlanModelMismatch> {
    const LISTS: &[&str] = &["tool_items", "system_text_items", "step_transform_items"];
    let items = LISTS
        .iter()
        .flat_map(|list| {
            plan.get(*list)
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .map(move |item| (*list, item))
        })
        .chain(
            plan.get("compaction_item")
                .filter(|item| item.is_object())
                .map(|item| ("compaction_item", item)),
        );
    for (list, item) in items {
        let Some(planned) = item.pointer("/params/model") else {
            continue;
        };
        let planned_id = if list == "tool_items" {
            planned.get("model").or_else(|| planned.get("id"))
        } else {
            planned.get("id")
        };
        let matches = planned.get("provider").is_some()
            && planned.get("provider") == send_model.get("provider")
            && planned_id.is_some()
            && planned_id == send_model.get("model")
            && planned
                .get("variant")
                .is_none_or(|variant| Some(variant) == send_model.get("variant"));
        if !matches {
            return Err(PlanModelMismatch {
                list: list.to_owned(),
                provider: item
                    .get("provider")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_owned(),
                planned: planned.clone(),
                sent: send_model.clone(),
            });
        }
    }
    Ok(())
}
