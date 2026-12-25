//! Closed request and response schemas for persona catalog management,
//! authenticated dispatch context, and stable error codes.
//!
//! Failures return `{ "error": { "code", "message", "retryable", "details" } }`
//! as the op RESULT value (not a transport error frame), so the envelope's
//! `retryable` and `details` fields survive the wire intact. Messages and
//! details never disclose bundle-external paths or another session's state.

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};

use super::context::{ContextTargetKind, PersonaContext, PERSONA_CONTEXT_V1};

/// Internal material resolution selector; not a direct wire operation.
pub const OP_MATERIAL: &str = "persona.material";
pub const OP_RENDER: &str = "persona.render";
pub const OP_CHECK: &str = "persona.check";
pub const OP_ACTIVE_REVISION: &str = "persona.active_revision";
pub const OP_FLUSH: &str = "persona.flush";
pub const OP_ROLLBACK: &str = "persona.rollback";

/// True for a persona wire op this module serves.
pub fn handles(method: &str) -> bool {
    matches!(
        method,
        OP_RENDER | OP_CHECK | OP_ACTIVE_REVISION | OP_FLUSH | OP_ROLLBACK
    )
}

/// The persona ops as advertised on the management surface. The bin's
/// manifest builder consumes this list verbatim, so the advertisement and
/// the dispatcher share one source and the registration test can assert the
/// advertised set from the lib.
pub fn advertised_operations() -> Vec<subc_protocol::manifest::ManagementOperation> {
    use subc_protocol::manifest::{ManagementOperation, ManagementOperationKind};
    let op = |name: &str, kind| ManagementOperation {
        name: name.to_string(),
        kind,
        description: None,
    };
    vec![
        op(OP_RENDER, ManagementOperationKind::Query),
        op(OP_CHECK, ManagementOperationKind::Query),
        op(OP_ACTIVE_REVISION, ManagementOperationKind::Query),
        op(OP_FLUSH, ManagementOperationKind::Mutate),
        op(OP_ROLLBACK, ManagementOperationKind::Mutate),
    ]
}

/// Stable v1 wire error codes (spec `interfaces / Common wire errors`).
/// `code` is machine vocabulary and never changes meaning; `message` is
/// diagnostic prose. Input and authorization errors are non-retryable.
pub mod codes {
    pub const UNAUTHENTICATED: &str = "unauthenticated";
    pub const PERSONA_UNAUTHORIZED: &str = "persona_unauthorized";
    pub const PERSONA_UNSUPPORTED_CONTEXT_VERSION: &str = "persona_unsupported_context_version";
    pub const PERSONA_CONTEXT_NOT_ADMISSIBLE: &str = "persona_context_not_admissible";
    pub const PERSONA_NO_ACTIVE_REVISION: &str = "persona_no_active_revision";
    pub const PERSONA_REQUIREMENT_FAILURE: &str = "persona_requirement_failure";
    pub const PERSONA_LEGACY_OVERRIDE_PRESENT: &str = "persona_legacy_override_present";
    pub const PERSONA_PARSE_FAILURE: &str = "persona_parse_failure";
    pub const PERSONA_RENDER_UNDEFINED: &str = "persona_render_undefined";
    pub const PERSONA_RENDER_FAILURE: &str = "persona_render_failure";
    pub const PERSONA_UNKNOWN_REFERENCE: &str = "persona_unknown_reference";
    pub const PERSONA_UNKNOWN_ROLE: &str = "persona_unknown_role";
    pub const PERSONA_TEXT_FORBIDDEN_CHAR: &str = "persona_text_forbidden_char";
    pub const PERSONA_TEMPLATE_LIMIT: &str = "persona_template_limit";
    pub const PERSONA_UNKNOWN_REVISION: &str = "persona_unknown_revision";
    pub const PERSONA_REQUIRES_UNSUPPORTED: &str = "persona_requires_unsupported";
    pub const PERSONA_FLUSH_EMPTY_SCOPE: &str = "persona_flush_empty_scope";
    pub const PERSONA_STORE_FAILURE: &str = "persona_store_failure";
    pub const PERSONA_ROLE_UNRESOLVED: &str = "persona_role_unresolved";
    pub const PERSONA_ROLE_DISPATCH_RESOLVED: &str = "persona_role_dispatch_resolved";
    pub const PERSONA_ROLE_PIN_CONTRACT_STALE: &str = "persona_role_pin_contract_stale";
    pub const PERSONA_ROLE_PIN_INACTIVE: &str = "persona_role_pin_inactive";
    pub const PERSONA_ROLE_PIN_CONTEXT_REQUIRED: &str = "persona_role_pin_context_required";
    pub const PERSONA_ROLE_PIN_FORBIDDEN: &str = "persona_role_pin_forbidden";

    pub const ROLE_DYNAMIC_MATERIAL: &str = "role_dynamic_material";
    pub const ROLE_BARE_TOOL_LITERAL: &str = "role_bare_tool_literal";
    pub const ROLE_GRANT_PRESENCE_TEST: &str = "role_grant_presence_test";
    pub const PERSONA_INVALID: &str = "persona_invalid";
    pub const TOOL_CATALOG_UNAVAILABLE: &str = "tool_catalog_unavailable";

    /// Malformed request shape (missing/mistyped/unknown params). An addition
    /// beyond the spec's listed codes: the listed set is a minimum ("codes
    /// include ..."), and a closed request grammar needs a rejection code.
    pub const INVALID_REQUEST: &str = "invalid_request";
    /// A store read/write failed (transient infrastructure, retryable):
    /// the same code the module's data-plane dispatch uses for store
    /// failures. Never an input or authorization outcome.
    pub const STORE_ERROR: &str = "store_error";
}

/// One persona wire failure: stable code, diagnostic prose, retryability,
/// and a details object that never carries privileged state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WireError {
    pub code: &'static str,
    pub message: String,
    pub retryable: bool,
    pub details: Value,
}

impl WireError {
    pub fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            retryable: false,
            details: json!({}),
        }
    }

    pub fn with_details(mut self, details: Value) -> Self {
        self.details = details;
        self
    }

    pub fn retryable(mut self) -> Self {
        self.retryable = true;
        self
    }

    /// The common failure envelope: `{"error": {code, message, retryable,
    /// details}}`, returned as the op's result value.
    pub fn envelope(&self) -> Value {
        json!({
            "error": {
                "code": self.code,
                "message": self.message,
                "retryable": self.retryable,
                "details": self.details,
            }
        })
    }
}

/// The transport-derived authenticated actor of one module dispatch: the
/// calling session id from the route BIND identity. It can never be supplied
/// or overridden through operation parameters: persona requests use a closed
/// grammar, so any identity-looking param is rejected as an unknown field.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthenticatedActor {
    pub session_id: String,
    /// Whether the person is asking: through their own app, or with a request
    /// the daemon had them confirm. Their access isn't tied to any Fonso.
    pub person: bool,
}

impl AuthenticatedActor {
    /// Build the actor context from the route bind identity's session, or
    /// `None` when the transport supplied no session identity (direct
    /// unauthenticated dispatch: the caller must reject with
    /// [`codes::UNAUTHENTICATED`]).
    pub fn from_route_session(session: Option<&str>) -> Option<Self> {
        let session = session?.trim();
        if session.is_empty() {
            return None;
        }
        Some(Self {
            session_id: session.to_string(),
            person: false,
        })
    }

    /// The person. The route's session is kept for the ledger only; a terminal
    /// may have none.
    pub fn person(session: &str) -> Self {
        let session = session.trim();
        Self {
            session_id: if session.is_empty() {
                "person".to_string()
            } else {
                session.to_string()
            },
            person: true,
        }
    }
}

fn invalid(message: impl Into<String>) -> WireError {
    WireError::new(codes::INVALID_REQUEST, message)
}

/// Decode helpers for the CLOSED request grammar: every persona request is an
/// object with exactly its declared fields; unknown keys are rejected so
/// identity or authorization can never ride the params.
struct ClosedObject<'v> {
    op: &'static str,
    object: &'v Map<String, Value>,
    allowed: &'static [&'static str],
}

impl<'v> ClosedObject<'v> {
    fn new(
        op: &'static str,
        params: &'v Value,
        allowed: &'static [&'static str],
    ) -> Result<Self, WireError> {
        let object = params
            .as_object()
            .ok_or_else(|| invalid(format!("{op} params must be an object")))?;
        for key in object.keys() {
            if !allowed.contains(&key.as_str()) {
                return Err(invalid(format!("{op} has unknown param `{key}`")));
            }
        }
        Ok(Self {
            op,
            object,
            allowed,
        })
    }

    fn required_str(&self, key: &'static str) -> Result<String, WireError> {
        debug_assert!(self.allowed.contains(&key));
        match self.object.get(key) {
            Some(Value::String(value)) if !value.trim().is_empty() => Ok(value.clone()),
            Some(Value::String(_)) => Err(invalid(format!(
                "{} param `{key}` must be non-empty",
                self.op
            ))),
            Some(_) => Err(invalid(format!(
                "{} param `{key}` must be a string",
                self.op
            ))),
            None => Err(invalid(format!("{} is missing param `{key}`", self.op))),
        }
    }

    fn optional_str(&self, key: &'static str) -> Result<Option<String>, WireError> {
        debug_assert!(self.allowed.contains(&key));
        match self.object.get(key) {
            None | Some(Value::Null) => Ok(None),
            Some(Value::String(value)) if !value.trim().is_empty() => Ok(Some(value.clone())),
            Some(Value::String(_)) => Err(invalid(format!(
                "{} param `{key}` must be non-empty when supplied",
                self.op
            ))),
            Some(_) => Err(invalid(format!(
                "{} param `{key}` must be a string",
                self.op
            ))),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PersonaKind {
    Agent,
    Role,
}

impl PersonaKind {
    pub fn parse(value: &str) -> Result<Self, WireError> {
        match value {
            "agent" => Ok(Self::Agent),
            "role" => Ok(Self::Role),
            _ => Err(invalid("kind must be `agent` or `role`")),
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Agent => "agent",
            Self::Role => "role",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PersonaTarget {
    Agent { role: String, agent_id: String },
    UnregisteredAgent { role: String },
    Role { role: String },
}

impl PersonaTarget {
    pub fn parse(value: &Value) -> Result<Self, WireError> {
        Self::parse_with_kind(value, None)
    }

    pub fn parse_with_kind(
        value: &Value,
        top_level_kind: Option<PersonaKind>,
    ) -> Result<Self, WireError> {
        if let Some(target_str) = value.as_str() {
            if target_str.is_empty() {
                return Err(invalid("target cannot be empty"));
            }
            match top_level_kind {
                Some(PersonaKind::Role) => {
                    let id = target_str.strip_prefix("role:").unwrap_or(target_str);
                    if !super::role::is_valid_role_id(id) {
                        return Err(invalid("target.role must be a valid role identifier"));
                    }
                    return Ok(Self::Role {
                        role: id.to_string(),
                    });
                }
                Some(PersonaKind::Agent) => {
                    let id = target_str.strip_prefix("agent:").unwrap_or(target_str);
                    if !super::manifest::is_valid_persona_id(id) {
                        return Err(invalid("target.role must be a lowercase identifier"));
                    }
                    return Ok(Self::Agent {
                        role: id.to_string(),
                        agent_id: id.to_string(),
                    });
                }
                None => {
                    if let Some(agent_id) = target_str.strip_prefix("agent:") {
                        if !super::manifest::is_valid_persona_id(agent_id) {
                            return Err(invalid("target.role must be a lowercase identifier"));
                        }
                        return Ok(Self::Agent {
                            role: agent_id.to_string(),
                            agent_id: agent_id.to_string(),
                        });
                    }
                    if let Some(role_id) = target_str.strip_prefix("role:") {
                        if !super::role::is_valid_role_id(role_id) {
                            return Err(invalid("target.role must be a valid role identifier"));
                        }
                        return Ok(Self::Role {
                            role: role_id.to_string(),
                        });
                    }
                    // A bare unprefixed string with no `kind` is the ambiguous form and
                    // resolves as an agent; roles are
                    // expressed with a top-level `kind`, the `role:` prefix, or an
                    // object target carrying `kind`. The role path keys on the parsed
                    // target, so promoting a bare string here would silently route it.
                    if !super::manifest::is_valid_persona_id(target_str) {
                        return Err(invalid("target.role must be a lowercase identifier"));
                    }
                    return Ok(Self::Agent {
                        role: target_str.to_string(),
                        agent_id: target_str.to_string(),
                    });
                }
            }
        }

        let object = value
            .as_object()
            .ok_or_else(|| invalid("persona target must be an object or string"))?;
        let kind_val = object.get("kind");
        let target_kind = match (kind_val, top_level_kind) {
            (Some(k), _) => nonempty_string(k, "target.kind")?,
            (None, Some(PersonaKind::Role)) => "role".to_string(),
            (None, Some(PersonaKind::Agent)) | (None, None) => "agent".to_string(),
        };

        if let Some(top_k) = top_level_kind {
            if top_k.as_str() != target_kind {
                return Err(invalid(
                    "kind mismatch between request kind and target.kind",
                ));
            }
        }

        let role = nonempty_string(
            object
                .get("role")
                .ok_or_else(|| invalid("persona target is missing `role`"))?,
            "target.role",
        )?;

        match target_kind.as_str() {
            "agent" => {
                if !super::manifest::is_valid_persona_id(&role) {
                    return Err(invalid("target.role must be a lowercase identifier"));
                }
                let agent_id = object
                    .get("agent_id")
                    .map(|aid| {
                        let aid_str = nonempty_string(aid, "target.agent_id")?;
                        if !super::manifest::is_valid_persona_id(&aid_str) {
                            return Err(invalid("target.agent_id must be a lowercase identifier"));
                        }
                        Ok(aid_str)
                    })
                    .transpose()?;
                if object
                    .keys()
                    .any(|key| !["kind", "role", "agent_id"].contains(&key.as_str()))
                {
                    return Err(invalid("agent target contains extra fields"));
                }
                match agent_id {
                    Some(agent_id) => Ok(Self::Agent { role, agent_id }),
                    None if role == "swe-head" => Ok(Self::UnregisteredAgent { role }),
                    None => Err(invalid(
                        "agent targets without agent_id support only the swe-head role",
                    )),
                }
            }
            "role" => {
                if !super::role::is_valid_role_id(&role) {
                    return Err(invalid("target.role must be a valid role identifier"));
                }
                if object
                    .keys()
                    .any(|key| !["kind", "role"].contains(&key.as_str()))
                {
                    return Err(invalid("role target contains extra fields"));
                }
                Ok(Self::Role { role })
            }
            _ => Err(invalid("target.kind must be `agent` or `role`")),
        }
    }

    pub fn role(&self) -> &str {
        match self {
            Self::Agent { role, .. } | Self::UnregisteredAgent { role } | Self::Role { role } => {
                role
            }
        }
    }

    pub fn agent_id(&self) -> Option<&str> {
        match self {
            Self::Agent { agent_id, .. } => Some(agent_id),
            Self::UnregisteredAgent { .. } | Self::Role { .. } => None,
        }
    }

    pub fn canonical_id(&self) -> Option<String> {
        match self {
            Self::Agent { agent_id, .. } => Some(format!("agent:{agent_id}")),
            Self::UnregisteredAgent { .. } => None,
            Self::Role { role } => Some(format!("role:{role}")),
        }
    }

    fn context_kind(&self) -> ContextTargetKind {
        match self {
            Self::Agent { .. } => ContextTargetKind::Agent,
            Self::UnregisteredAgent { .. } => ContextTargetKind::UnregisteredAgent,
            Self::Role { .. } => ContextTargetKind::Role,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PersonaCorrelation {
    Session { session_id: String, turn_id: String },
    Invocation { invocation_id: String },
}

impl PersonaCorrelation {
    fn parse(value: &Value) -> Result<Self, WireError> {
        let object = value
            .as_object()
            .ok_or_else(|| invalid("correlation must be an object"))?;
        match (
            object.get("session_id"),
            object.get("turn_id"),
            object.get("invocation_id"),
        ) {
            (Some(session_id), Some(turn_id), None) if object.len() == 2 => Ok(Self::Session {
                session_id: nonempty_string(session_id, "correlation.session_id")?,
                turn_id: nonempty_string(turn_id, "correlation.turn_id")?,
            }),
            (None, None, Some(invocation_id)) if object.len() == 1 => Ok(Self::Invocation {
                invocation_id: nonempty_string(invocation_id, "correlation.invocation_id")?,
            }),
            _ => Err(invalid(
                "correlation is exactly {session_id, turn_id} or {invocation_id}",
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PersonaMaterialRequest {
    pub kind: Option<PersonaKind>,
    pub target: PersonaTarget,
    pub context: PersonaContext,
    pub correlation: PersonaCorrelation,
    pub context_version: String,
}

impl PersonaMaterialRequest {
    pub fn parse(params: &Value) -> Result<Self, WireError> {
        let object = ClosedObject::new(
            OP_MATERIAL,
            params,
            &[
                "context_version",
                "kind",
                "target",
                "context",
                "correlation",
            ],
        )?;
        let context_version = require_context_version(&object)?;
        let kind = object
            .optional_str("kind")?
            .map(|value| PersonaKind::parse(&value))
            .transpose()?;
        let target = PersonaTarget::parse_with_kind(
            object
                .object
                .get("target")
                .ok_or_else(|| invalid("persona.material is missing param `target`"))?,
            kind,
        )?;
        let context = parse_context(&object, &target)?;
        let correlation = PersonaCorrelation::parse(
            object
                .object
                .get("correlation")
                .ok_or_else(|| invalid("persona.material is missing param `correlation`"))?,
        )?;
        Ok(Self {
            kind,
            target,
            context,
            correlation,
            context_version,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PersonaRenderSelector {
    Staged,
    SourceRevisionHash(String),
    ActivationId(String),
}

impl PersonaRenderSelector {
    fn parse(value: &Value) -> Result<Self, WireError> {
        let object = value
            .as_object()
            .ok_or_else(|| invalid("persona.render selector must be an object"))?;
        if object.len() != 1 {
            return Err(invalid(
                "persona.render selector must contain exactly one revision choice",
            ));
        }
        if matches!(object.get("staged"), Some(Value::Bool(true))) {
            return Ok(Self::Staged);
        }
        if let Some(value) = object.get("source_revision_hash") {
            let hash = nonempty_string(value, "selector.source_revision_hash")?;
            require_hash(&hash, "selector.source_revision_hash")?;
            return Ok(Self::SourceRevisionHash(hash));
        }
        if let Some(value) = object.get("activation_id") {
            return Ok(Self::ActivationId(nonempty_string(
                value,
                "selector.activation_id",
            )?));
        }
        Err(invalid(
            "persona.render selector chooses staged, source_revision_hash, or activation_id",
        ))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PersonaRenderRequest {
    pub target: PersonaTarget,
    pub context: PersonaContext,
    pub selector: PersonaRenderSelector,
    pub context_version: String,
}

impl PersonaRenderRequest {
    pub fn parse(params: &Value) -> Result<Self, WireError> {
        let object = ClosedObject::new(
            OP_RENDER,
            params,
            &["context_version", "target", "context", "selector"],
        )?;
        let context_version = require_context_version(&object)?;
        let target = PersonaTarget::parse(
            object
                .object
                .get("target")
                .ok_or_else(|| invalid("persona.render is missing param `target`"))?,
        )?;
        let context = parse_context(&object, &target)?;
        let selector = PersonaRenderSelector::parse(
            object
                .object
                .get("selector")
                .ok_or_else(|| invalid("persona.render is missing param `selector`"))?,
        )?;
        Ok(Self {
            target,
            context,
            selector,
            context_version,
        })
    }
}

fn require_context_version(object: &ClosedObject<'_>) -> Result<String, WireError> {
    let version = object.required_str("context_version")?;
    if version == PERSONA_CONTEXT_V1 || version == super::context::v2::PERSONA_CONTEXT_V2 {
        Ok(version)
    } else {
        Err(WireError::new(
            codes::PERSONA_UNSUPPORTED_CONTEXT_VERSION,
            format!("unsupported persona context version `{version}`"),
        ))
    }
}

fn parse_context(
    object: &ClosedObject<'_>,
    target: &PersonaTarget,
) -> Result<PersonaContext, WireError> {
    let context = PersonaContext::parse(
        object
            .object
            .get("context")
            .ok_or_else(|| invalid(format!("{} is missing param `context`", object.op)))?,
        target.context_kind(),
    )
    .map_err(|failure| WireError::new(failure.code, failure.message))?;
    if context.agent.role != target.role() {
        return Err(invalid("context.agent.role must agree with target.role"));
    }
    if let Some(target_agent_id) = target.agent_id() {
        if context.agent.agent_id.as_deref() != Some(target_agent_id) {
            return Err(invalid(
                "context.agent.agent_id must agree with target.agent_id",
            ));
        }
    }
    Ok(context)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CatalogSelector {
    Agent(String),
    Project(String),
    Workspace(String),
    Global,
    Role(String),
}

impl CatalogSelector {
    pub fn parse(value: &str) -> Result<Self, WireError> {
        if value == "global" {
            return Ok(Self::Global);
        }
        let (kind, id) = value.split_once(':').ok_or_else(|| {
            invalid("persona.check `selector` must be agent:<id>, project:<id>, workspace:<id>, global, or role:<role>")
        })?;
        if kind != "role" && !super::manifest::is_valid_persona_id(id) {
            return Err(invalid(format!(
                "persona.check selector id `{id}` is not a lowercase identifier"
            )));
        }
        match kind {
            "agent" => Ok(Self::Agent(id.to_string())),
            "project" => Ok(Self::Project(id.to_string())),
            "workspace" => Ok(Self::Workspace(id.to_string())),
            "role" => {
                if !super::role::is_valid_role_id(id) {
                    return Err(invalid(format!(
                        "persona selector role id `{id}` is not a valid role identifier"
                    )));
                }
                Ok(Self::Role(id.to_string()))
            }
            _ => Err(invalid(format!("unknown persona selector `{value}`"))),
        }
    }

    pub fn as_str(&self) -> String {
        match self {
            Self::Agent(id) => format!("agent:{id}"),
            Self::Project(id) => format!("project:{id}"),
            Self::Workspace(id) => format!("workspace:{id}"),
            Self::Global => "global".to_string(),
            Self::Role(role) => format!("role:{role}"),
        }
    }
}

/// Read-only staged catalog validation. An absent selector means every staged
/// role visible through the current catalog roots.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PersonaCheckRequest {
    pub kind: Option<PersonaKind>,
    pub target: Option<String>,
    pub selector: Option<CatalogSelector>,
}

impl PersonaCheckRequest {
    pub fn parse(params: &Value) -> Result<Self, WireError> {
        let object = ClosedObject::new(OP_CHECK, params, &["selector", "kind", "target"])?;
        let (kind, target, selector) = normalize_catalog_selector(&object)?;
        Ok(Self {
            kind,
            target,
            selector,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExpectedActiveRequest {
    pub target: String,
    pub source_revision_hash: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FlushRequest {
    pub kind: Option<PersonaKind>,
    pub target: Option<String>,
    pub selector: CatalogSelector,
    pub expected_active: Option<Vec<ExpectedActiveRequest>>,
    pub reason: String,
}

impl FlushRequest {
    pub fn parse(params: &Value) -> Result<Self, WireError> {
        let object = ClosedObject::new(
            OP_FLUSH,
            params,
            &["selector", "kind", "target", "expected_active", "reason"],
        )?;
        let (kind, target, selector) = normalize_catalog_selector(&object)?;
        let selector = selector
            .ok_or_else(|| invalid("persona.flush is missing param `selector` or `target`"))?;
        if kind == Some(PersonaKind::Role) || matches!(selector, CatalogSelector::Role(_)) {
            return Err(WireError::new(
                codes::PERSONA_ROLE_DISPATCH_RESOLVED,
                format!("role selector `{}` uses dispatch-time resolution and cannot be flushed; persona.flush applies only to durable agents", selector.as_str()),
            ));
        }

        let expected_active = object
            .object
            .get("expected_active")
            .map(parse_expected_active)
            .transpose()?;
        Ok(Self {
            kind,
            target,
            selector,
            expected_active,
            reason: object.required_str("reason")?,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RollbackRevision {
    ActivationId(String),
    SourceRevisionHash(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RollbackRequest {
    pub targets: Vec<String>,
    pub revision: RollbackRevision,
    pub expected_active: Vec<ExpectedActiveRequest>,
    pub reason: String,
}

impl RollbackRequest {
    pub fn parse(params: &Value) -> Result<Self, WireError> {
        let object = ClosedObject::new(
            OP_ROLLBACK,
            params,
            &["targets", "revision", "expected_active", "reason"],
        )?;
        let targets = object
            .object
            .get("targets")
            .and_then(Value::as_array)
            .ok_or_else(|| invalid("persona.rollback `targets` must be a non-empty array"))?
            .iter()
            .map(|target| {
                target
                    .as_str()
                    .filter(|target| !target.is_empty())
                    .map(str::to_string)
                    .ok_or_else(|| invalid("persona.rollback targets must be non-empty strings"))
            })
            .collect::<Result<Vec<_>, _>>()?;
        if targets.is_empty() {
            return Err(invalid("persona.rollback `targets` must be non-empty"));
        }
        let revision_value = object
            .object
            .get("revision")
            .and_then(Value::as_object)
            .ok_or_else(|| invalid("persona.rollback `revision` must be an object"))?;
        if revision_value.len() != 1 {
            return Err(invalid(
                "persona.rollback `revision` must contain exactly one revision selector",
            ));
        }
        let revision = if let Some(id) = revision_value.get("activation_id") {
            RollbackRevision::ActivationId(nonempty_string(id, "revision.activation_id")?)
        } else if let Some(hash) = revision_value.get("source_revision_hash") {
            let hash = nonempty_string(hash, "revision.source_revision_hash")?;
            require_hash(&hash, "revision.source_revision_hash")?;
            RollbackRevision::SourceRevisionHash(hash)
        } else {
            return Err(invalid(
                "persona.rollback revision must select activation_id or source_revision_hash",
            ));
        };
        let expected_active = parse_expected_active(
            object
                .object
                .get("expected_active")
                .ok_or_else(|| invalid("persona.rollback is missing `expected_active`"))?,
        )?;
        Ok(Self {
            targets,
            revision,
            expected_active,
            reason: object.required_str("reason")?,
        })
    }
}

fn parse_expected_active(value: &Value) -> Result<Vec<ExpectedActiveRequest>, WireError> {
    let entries = value
        .as_array()
        .ok_or_else(|| invalid("expected_active must be an array"))?;
    let mut parsed = Vec::with_capacity(entries.len());
    let mut seen = BTreeSet::new();
    for entry in entries {
        let object = entry
            .as_object()
            .ok_or_else(|| invalid("expected_active entries must be objects"))?;
        if object.len() != 2
            || !object.contains_key("target")
            || !object.contains_key("source_revision_hash")
        {
            return Err(invalid(
                "expected_active entries contain exactly target and source_revision_hash",
            ));
        }
        let target = nonempty_string(&object["target"], "expected_active.target")?;
        if !seen.insert(target.clone()) {
            return Err(invalid(format!("expected_active lists `{target}` twice")));
        }
        let source_revision_hash = match &object["source_revision_hash"] {
            Value::Null => None,
            value => {
                let hash = nonempty_string(value, "expected_active.source_revision_hash")?;
                require_hash(&hash, "expected_active.source_revision_hash")?;
                Some(hash)
            }
        };
        parsed.push(ExpectedActiveRequest {
            target,
            source_revision_hash,
        });
    }
    Ok(parsed)
}

fn nonempty_string(value: &Value, field: &str) -> Result<String, WireError> {
    value
        .as_str()
        .filter(|value| !value.is_empty())
        .map(str::to_string)
        .ok_or_else(|| invalid(format!("{field} must be a non-empty string")))
}

fn require_hash(hash: &str, field: &str) -> Result<(), WireError> {
    if hash.len() == 64
        && hash
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        Ok(())
    } else {
        Err(invalid(format!(
            "{field} must be a lowercase hexadecimal SHA-256"
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn handles_exactly_the_persona_ops() {
        assert!(handles(OP_CHECK));
        assert!(!handles("persona.unknown"));
        assert!(!handles("rooms.create"));
    }

    #[test]
    fn persona_check_selector_is_closed() {
        assert_eq!(
            PersonaCheckRequest::parse(&json!({ "selector": "global" }))
                .unwrap()
                .selector,
            Some(CatalogSelector::Global)
        );
        assert!(PersonaCheckRequest::parse(&json!({ "selector": "fleet" })).is_err());
        assert!(PersonaCheckRequest::parse(&json!({ "scope": "global" })).is_err());
    }

    #[test]
    fn the_envelope_carries_all_four_error_fields() {
        let envelope = WireError::new(codes::UNAUTHENTICATED, "no session identity")
            .with_details(json!({ "hint": "bind with a session identity" }))
            .envelope();
        assert_eq!(envelope["error"]["code"], "unauthenticated");
        assert_eq!(envelope["error"]["retryable"], false);
        assert_eq!(envelope["error"]["message"], "no session identity");
        assert_eq!(
            envelope["error"]["details"]["hint"],
            "bind with a session identity"
        );
    }

    #[test]
    fn actor_context_derives_only_from_a_non_empty_route_session() {
        assert!(AuthenticatedActor::from_route_session(None).is_none());
        assert!(AuthenticatedActor::from_route_session(Some("")).is_none());
        assert!(AuthenticatedActor::from_route_session(Some("  ")).is_none());
        assert_eq!(
            AuthenticatedActor::from_route_session(Some("ses_1")).unwrap(),
            AuthenticatedActor {
                session_id: "ses_1".to_string(),
                person: false,
            }
        );
    }
}

/// Check and flush share one selector grammar, so aliases cannot change catalog kind.
fn normalize_catalog_selector(
    object: &ClosedObject<'_>,
) -> Result<(Option<PersonaKind>, Option<String>, Option<CatalogSelector>), WireError> {
    let mut kind = object
        .optional_str("kind")?
        .map(|s| PersonaKind::parse(&s))
        .transpose()?;
    let target = match object.object.get("target") {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) if !s.trim().is_empty() => Some(s.clone()),
        Some(value @ Value::Object(_)) => {
            let target = ClosedObject::new(object.op, value, &["kind", "agent_id", "role"])?;
            let target_kind = PersonaKind::parse(&target.required_str("kind")?)?;
            if kind.is_some_and(|kind| kind != target_kind) {
                return Err(invalid("target.kind conflicts with kind"));
            }
            kind = Some(target_kind);
            Some(match target_kind {
                PersonaKind::Agent => target.required_str("agent_id")?,
                PersonaKind::Role => target.required_str("role")?,
            })
        }
        Some(_) => {
            return Err(invalid(
                "target must be a non-empty string or target object",
            ))
        }
    };
    let raw_selector = object.optional_str("selector")?;
    if target.is_some() && raw_selector.is_some() {
        return Err(invalid("supply only one of target and selector"));
    }
    let Some(raw) = target.as_deref().or(raw_selector.as_deref()) else {
        return Ok((kind, target, None));
    };
    let selector = if raw == "global" || raw.contains(':') {
        CatalogSelector::parse(raw)?
    } else {
        let agent = super::manifest::is_valid_persona_id(raw);
        let role = super::role::is_valid_role_id(raw);
        match (kind, agent, role) {
            (Some(PersonaKind::Agent), true, _) => CatalogSelector::Agent(raw.into()),
            (Some(PersonaKind::Role), _, true) => CatalogSelector::Role(raw.into()),
            (None, true, true) => return Err(WireError::new("ambiguous_selector", format!("selector `{raw}` could mean agent:{raw} or role:{raw}; supply kind or a prefix")).with_details(json!({"readings": [format!("agent:{raw}"), format!("role:{raw}")]}))),
            (None, true, false) => CatalogSelector::Agent(raw.into()),
            (None, false, true) => CatalogSelector::Role(raw.into()),
            _ => return Err(invalid("selector does not match the declared kind's identifier grammar")),
        }
    };
    if matches!(
        (&selector, kind),
        (CatalogSelector::Agent(_), Some(PersonaKind::Role))
            | (CatalogSelector::Role(_), Some(PersonaKind::Agent))
    ) {
        return Err(invalid("selector prefix conflicts with kind"));
    }
    Ok((kind, target, Some(selector)))
}
