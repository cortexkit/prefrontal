use serde_json::{json, Value};

use super::{options::LayerRefusal, package::RoleRefusal};
use crate::catalog_generation::CatalogPin;

const PROMPT_INVALID: &str =
    "The persona's prompt, joined from all its layers, is not a valid template.";
const PROMPT_EXTENDS: &str = "A persona layer's prompt can't use an extends tag: each layer's text is added after its base's text.";
const MANIFEST_INVALID: &str =
    "The persona's lists can't be combined with its base's at the field named in detail.field.";
const LOWERS_MANDATORY: &str =
    "This persona layer lowers an item its base makes mandatory. A layer may only raise an item's need.";
const BASE_UNKNOWN: &str = "The persona this layer extends is not part of the install.";
const CHAIN_TOO_DEEP: &str =
    "This persona builds on too many others. A persona chain holds at most four layers.";
const EXTENDS_CYCLE: &str =
    "The persona chain loops: a persona extends one that already appears earlier in the chain.";
const HEAD_AMBIGUOUS: &str = "More than one persona in the plan is extended by no other (`detail.personas`); a plan must have exactly one persona to run the agent.";
const REFERENCE_UNBOUND: &str = "A package this persona names is not part of the install.";
const REFERENCE_KIND: &str =
    "A package this persona names is the wrong kind: memory_profile must name an agent memory profile, and delegates_to must name roles.";
const ROLE_INVALID: &str = "The package name doesn't make a valid persona id (`detail.reference`): it must start with a lowercase letter or digit and use only lowercase letters, digits, '.', '_' and '-'.";
pub(crate) const CAPABILITY_UNSERVED: &str =
    "The agent's persona requires a capability (`detail.capability`) that no tool provider on this computer serves, so its session can't start. Install a module that serves it, or give the agent a persona that doesn't require it.";

#[derive(Debug)]
pub(super) enum Reason<'a> {
    PromptInvalid(&'a str),
    PromptExtends(&'a str),
    ManifestInvalid(&'a str),
    LowersMandatory(&'a str, &'a str),
    Options(LayerRefusal<'a>),
    BaseUnknown(&'a str),
    ChainTooDeep(usize),
    ExtendsCycle,
    HeadAmbiguous(Vec<&'a str>),
    ReferenceUnbound(&'a str, &'a str),
    ReferenceKind(&'a str, &'a str),
    RoleInvalid(&'a str),
}

#[derive(Debug, serde::Serialize)]
pub(crate) struct Refusal {
    pub(crate) code: &'static str,
    pub(crate) message: &'static str,
    pub(crate) package: String,
    pub(crate) version: String,
    pub(crate) detail: Value,
}

impl Refusal {
    pub(super) fn new(package: &str, version: &str, reason: Reason<'_>) -> Self {
        let (code, message, detail) = match reason {
            Reason::PromptExtends(file) => (
                "persona_prompt_extends",
                PROMPT_EXTENDS,
                json!({"file": file, "field": "body.prompt"}),
            ),
            Reason::PromptInvalid(file) => (
                "persona_prompt_invalid",
                PROMPT_INVALID,
                json!({"file": file, "field": "body.prompt"}),
            ),
            Reason::ManifestInvalid(field) => (
                "persona_manifest_invalid",
                MANIFEST_INVALID,
                json!({"persona": package, "field": field}),
            ),
            Reason::LowersMandatory(field, reference) => (
                "persona_layer_lowers_mandatory",
                LOWERS_MANDATORY,
                json!({"field": field, "reference": reference}),
            ),
            Reason::Options(error) => {
                let (code, message, option) = error.parts();
                (code, message, json!({"option": option}))
            }
            Reason::BaseUnknown(base) => (
                "persona_base_unknown",
                BASE_UNKNOWN,
                json!({"base": base, "field": "body.extends"}),
            ),
            Reason::ChainTooDeep(depth) => (
                "persona_chain_too_deep",
                CHAIN_TOO_DEEP,
                json!({"depth": depth, "field": "body.extends"}),
            ),
            Reason::ExtendsCycle => (
                "persona_extends_cycle",
                EXTENDS_CYCLE,
                json!({"base": package}),
            ),
            Reason::HeadAmbiguous(personas) => (
                "persona_head_ambiguous",
                HEAD_AMBIGUOUS,
                json!({"personas": personas}),
            ),
            Reason::ReferenceKind(field, reference) => (
                "persona_reference_kind",
                REFERENCE_KIND,
                json!({"field": field, "reference": reference}),
            ),
            Reason::ReferenceUnbound(field, reference) => (
                "persona_reference_unbound",
                REFERENCE_UNBOUND,
                json!({"field": field, "reference": reference}),
            ),
            Reason::RoleInvalid(reference) => (
                "persona_role_invalid",
                ROLE_INVALID,
                json!({"reference": reference}),
            ),
        };
        Self {
            code,
            message,
            package: package.to_owned(),
            version: version.to_owned(),
            detail,
        }
    }

    pub(super) fn delegate(
        persona: &CatalogPin,
        role: &CatalogPin,
        contract: &str,
        failure: RoleRefusal,
    ) -> Self {
        let mut detail = failure.detail();
        let pin = if matches!(failure, RoleRefusal::DelegateMismatch) {
            detail["contract"] = json!(contract);
            detail["reference"] = json!(role.name);
            persona
        } else {
            role
        };
        Self {
            code: failure.code(),
            message: failure.message(),
            package: pin.name.clone(),
            version: pin.version.clone(),
            detail,
        }
    }
}
