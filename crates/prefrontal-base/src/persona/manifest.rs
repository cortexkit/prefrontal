//! Persona manifest (`PERSONA.md` frontmatter) parsing and validation.
//!
//! The manifest grammar is deliberately CLOSED: only the documented keys and
//! shapes are accepted, at every nesting level. A persona that fails any rule
//! is excluded whole: a partial parse must never seat a half-configured
//! persona. The parser is a strict YAML subset written for this closed grammar
//! rather than a general YAML engine, because the contract requires rejecting
//! duplicate mapping keys, aliases/anchors, and implicit scalar coercion:
//! behaviors general parsers silently accept.

use std::collections::{BTreeMap, BTreeSet};

use serde::Serialize;
use serde_json::Value;

mod lists;
mod options;
pub(crate) use lists::merge_need;
use lists::{list_failure, parse_capabilities, parse_need, parse_skill};
pub(crate) use options::is_option_id;
pub use options::{
    effective_message_tool, effective_options, revision_default_message_tool, revision_options,
    OptionMessageTool, PersonaOption, PersonaOptionLayer, PersonaOptionValue,
};
use options::{fold_options, parse_options, validate_options};

/// Named failure classes. Load-report errors carry one of these stable strings
/// so tests and operators can match on the failure kind rather than prose.
pub mod failure_class {
    pub const PERSONA_ID_INVALID: &str = "persona_id_invalid";
    pub const MANIFEST_MISSING: &str = "manifest_missing";
    pub const MANIFEST_UNREADABLE: &str = "manifest_unreadable";
    pub const FRONTMATTER_MALFORMED: &str = "frontmatter_malformed";
    pub const DUPLICATE_KEY: &str = "duplicate_key";
    pub const UNKNOWN_KEY: &str = "unknown_key";
    pub const YAML_ALIAS: &str = "yaml_alias";
    pub const SCALAR_COERCION: &str = "scalar_coercion";
    pub const MISSING_REQUIRED_FIELD: &str = "missing_required_field";
    pub const NAME_MISMATCH: &str = "name_mismatch";
    pub const INVALID_VERSION: &str = "invalid_version";
    pub const INVALID_DISPLAY_NAME: &str = "invalid_display_name";
    pub const INVALID_LIFECYCLE: &str = "invalid_lifecycle";
    pub const INVALID_ROUTING: &str = "invalid_routing";
    pub const INVALID_TOOLS: &str = "invalid_tools";
    pub const DUPLICATE_TOOL: &str = "duplicate_tool";
    pub const UNKNOWN_TOOL: &str = "unknown_tool";
    pub const TOOL_CATALOG_UNAVAILABLE: &str = "tool_catalog_unavailable";
    pub const INVALID_SKILLS: &str = "invalid_skills";
    pub const SKILL_UNRESOLVED: &str = "skill_unresolved";
    pub const DUPLICATE_SKILL: &str = "duplicate_skill";
    pub const INVALID_INJECTION: &str = "invalid_injection";
    pub const INVALID_RECOMMENDATION: &str = "invalid_recommendation";
    pub const DUPLICATE_RECOMMENDATION: &str = "duplicate_recommendation";
    pub const EMPTY_PROMPT: &str = "empty_prompt";
    pub const UNTYPED_PROMPT_SIDECAR: &str = "untyped_prompt_sidecar";
    pub const DUPLICATE_PROMPT_VARIANT: &str = "duplicate_prompt_variant";
    pub const PROMPT_VARIANT_UNREADABLE: &str = "prompt_variant_unreadable";
    pub const PERSONA_MANIFEST_IDENTITY_INVALID: &str = "persona_manifest_identity_invalid";
    pub const PERSONA_MANIFEST_FRAGMENT_INVALID: &str = "persona_manifest_fragment_invalid";
    pub const PERSONA_MANIFEST_EXTENDS_SCOPE: &str = "persona_manifest_extends_scope";
    pub const PERSONA_MANIFEST_REQUIRES_INVALID: &str = "persona_manifest_requires_invalid";
    pub const PERSONA_MANIFEST_RELEASE_INVALID: &str = "persona_manifest_release_invalid";
    pub const PERSONA_MANIFEST_ACTIVATION_INVALID: &str = "persona_manifest_activation_invalid";
    pub const PERSONA_ACTIVATION_TARGET_MISMATCH: &str = "persona_activation_target_mismatch";
    pub const PERSONA_MANIFEST_BASE_INCOMPLETE: &str = "persona_manifest_base_incomplete";
    pub const PERSONA_MANIFEST_SIDECAR_PRESENT: &str = "persona_manifest_sidecar_present";
    pub const PERSONA_MANIFEST_INCLUDE_INVALID: &str = "persona_manifest_include_invalid";
    pub const PERSONA_MANIFEST_INCLUDE_CYCLE: &str = "persona_manifest_include_cycle";
    pub const PERSONA_REGISTRY_ACTIVATION_SCOPE: &str = "persona_registry_activation_scope";
    pub const PERSONA_MANIFEST_FLOWS_INVALID: &str = "persona_manifest_flows_invalid";
    pub const PERSONA_MANIFEST_OPTIONS_INVALID: &str = "persona_manifest_options_invalid";
    pub const PERSONA_LIST_CAPABILITY_INVALID: &str = "persona_list_capability_invalid";
    pub const PERSONA_LIST_NEED_INVALID: &str = "persona_list_need_invalid";
    pub const PERSONA_LIST_DELIVERY_INVALID: &str = "persona_list_delivery_invalid";
    pub const PERSONA_LIST_MANDATORY_DELIVERY: &str = "persona_list_mandatory_delivery";
    pub const PERSONA_LIST_DUPLICATE: &str = "persona_list_duplicate";
    pub const PERSONA_LIST_MANDATORY_DOWNGRADE: &str = "persona_list_mandatory_downgrade";
}

/// One validation failure: a stable machine class plus diagnostic prose.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManifestFailure {
    pub failure_class: &'static str,
    pub message: String,
}

impl ManifestFailure {
    pub fn new(failure_class: &'static str, message: impl Into<String>) -> Self {
        Self {
            failure_class,
            message: message.into(),
        }
    }
}

/// The versioned catalog of permission identifiers accepted by session
/// creation. The host bridge supplies this; persona validation never keeps a
/// second handwritten tool list.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ToolCatalog {
    pub version: String,
    pub tools: BTreeSet<String>,
    pub mcp_tools: BTreeSet<String>,
}

impl ToolCatalog {
    pub fn new(version: impl Into<String>, tools: BTreeSet<String>) -> Self {
        Self {
            version: version.into(),
            tools,
            mcp_tools: BTreeSet::new(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Lifecycle {
    Seat,
    Hire,
    Both,
}

impl Lifecycle {
    pub fn as_str(&self) -> &'static str {
        match self {
            Lifecycle::Seat => "seat",
            Lifecycle::Hire => "hire",
            Lifecycle::Both => "both",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct Routing {
    pub iq: u8,
    pub eq: u8,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct PersonaSkillRef {
    pub id: String,
    pub injection: u8,
}

#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, serde::Deserialize, Serialize,
)]
#[serde(rename_all = "lowercase")]
pub enum PersonaNeed {
    Optional,
    Recommended,
    #[default]
    Mandatory,
}

impl PersonaNeed {
    fn is_mandatory(&self) -> bool {
        *self == Self::Mandatory
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum CapabilityDelivery {
    #[default]
    Direct,
    Pinned,
    Search,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum SkillDelivery {
    Pinned,
    #[default]
    Search,
}

pub(crate) const RECOMMENDED_CAPABILITY_DELIVERY: CapabilityDelivery = CapabilityDelivery::Direct;

#[derive(Debug, Clone, PartialEq, Eq, serde::Deserialize, Serialize)]
pub struct PersonaCapability<D = CapabilityDelivery> {
    pub capability: String,
    pub need: PersonaNeed,
    pub default_delivery: D,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Deserialize, Serialize)]
pub struct PersonaSkill<D = SkillDelivery> {
    pub skill: String,
    pub need: PersonaNeed,
    pub default_delivery: D,
}

/// Composed persona lists, in identifier order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResolvedPersonaLists<'a> {
    pub capabilities: &'a [PersonaCapability],
    pub flows: &'a [CatalogFlowRef],
    pub skills: &'a [PersonaSkill],
}

/// A package version declared by one persona layer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PersonaFlowRef {
    pub package: String,
    pub version: u64,
    pub instance: Option<PersonaFlowInstance>,
    pub need: Option<PersonaNeed>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PersonaFlowInstance {
    pub params: BTreeMap<String, serde_json::Value>,
}

/// A composed package reference retains its source tier for later resolution.
#[derive(Debug, Clone, PartialEq, Eq, serde::Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CatalogFlowRef {
    pub package: String,
    pub version: u64,
    pub winning_tier: CatalogTier,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instance: Option<PersonaFlowInstance>,
    #[serde(default, skip_serializing_if = "PersonaNeed::is_mandatory")]
    pub need: PersonaNeed,
}

/// Ordered model/provider/family preferences. Entries are stored in canonical
/// lowercase form; declared order is preserved because it is a preference
/// order.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct ModelRecommendations {
    pub models: Vec<String>,
    pub providers: Vec<String>,
    pub families: Vec<String>,
}

impl ModelRecommendations {
    pub fn is_empty(&self) -> bool {
        self.models.is_empty() && self.providers.is_empty() && self.families.is_empty()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, serde::Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum CatalogTier {
    Registry,
    Global,
    Workspace,
    Project,
    Agent,
}

impl CatalogTier {
    pub const ORDERED: [Self; 5] = [
        Self::Registry,
        Self::Global,
        Self::Workspace,
        Self::Project,
        Self::Agent,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Registry => "registry",
            Self::Global => "global",
            Self::Workspace => "workspace",
            Self::Project => "project",
            Self::Agent => "agent",
        }
    }

    fn parse(value: &str) -> Option<Self> {
        Self::ORDERED
            .into_iter()
            .find(|tier| tier.as_str() == value)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum PersonaIdentitySource {
    Registry,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct PersonaIdentity {
    pub source: PersonaIdentitySource,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum ActivationTarget {
    Agent,
    Role,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize)]
pub struct ActivationContext {
    pub model_family: String,
    pub harness: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct PersonaActivation {
    pub target: ActivationTarget,
    pub contexts: Vec<ActivationContext>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct PersonaExtends {
    pub role: String,
    pub tier: CatalogTier,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum PersonaRequirement {
    Binary {
        name: String,
        range: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        install: Option<String>,
    },
    Os {
        value: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        install: Option<String>,
    },
    McpServer {
        name: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        install: Option<String>,
    },
    Credential {
        handle: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        install: Option<String>,
    },
    ModelFamily {
        value: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        install: Option<String>,
    },
    HarnessCapability {
        name: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        install: Option<String>,
    },
}

impl PersonaRequirement {
    pub fn sort_key(&self) -> (&'static str, &str) {
        match self {
            Self::Binary { name, .. } => ("binary", name),
            Self::Os { value, .. } => ("os", value),
            Self::McpServer { name, .. } => ("mcp_server", name),
            Self::Credential { handle, .. } => ("credential", handle),
            Self::ModelFamily { value, .. } => ("model_family", value),
            Self::HarnessCapability { name, .. } => ("harness_capability", name),
        }
    }
}

/// Legacy seat manifests and catalog manifests share one closed parser.
/// Optional fields remain permitted because legacy seat bundles retain their
/// original grammar, while [`parse_catalog_manifest_layer`] applies the stricter
/// full-versus-partial catalog rules.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PersonaManifest {
    pub name: String,
    pub version: u64,
    pub display_name: String,
    pub lifecycle: Lifecycle,
    pub routing: Routing,
    /// Declared permission identifiers, in declared order, as written.
    pub tools: Vec<String>,
    pub options: Vec<PersonaOptionLayer>,
    pub model_recommendations: Option<ModelRecommendations>,
    /// Ordered skill references, in declared order.
    pub skills: Vec<PersonaSkillRef>,
    pub skill_settings: Vec<PersonaSkill<Option<SkillDelivery>>>,
    pub capabilities: Vec<PersonaCapability<Option<CapabilityDelivery>>>,
    pub identity: Option<PersonaIdentity>,
    pub fragments: Vec<String>,
    pub activation: Option<PersonaActivation>,
    pub requires: Vec<PersonaRequirement>,
    pub extends: Option<PersonaExtends>,
    pub release: Option<String>,
    pub disabled_blocks: Vec<String>,
    pub flows: Vec<PersonaFlowRef>,
    pub flows_remove: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogManifestLayer {
    pub tier: CatalogTier,
    pub name: Option<String>,
    pub version: Option<u64>,
    pub display_name: Option<String>,
    pub lifecycle: Option<Lifecycle>,
    pub routing: Option<Routing>,
    pub tools: Option<Vec<String>>,
    pub options: Vec<PersonaOptionLayer>,
    pub model_recommendations: Option<ModelRecommendations>,
    pub skills: Option<Vec<PersonaSkillRef>>,
    pub skill_settings: Vec<PersonaSkill<Option<SkillDelivery>>>,
    pub capabilities: Vec<PersonaCapability<Option<CapabilityDelivery>>>,
    pub identity: Option<PersonaIdentity>,
    pub fragments: Option<Vec<String>>,
    pub activation: Option<PersonaActivation>,
    pub requires: Option<Vec<PersonaRequirement>>,
    pub extends: Option<PersonaExtends>,
    pub release: Option<String>,
    pub disabled_blocks: Option<Vec<String>>,
    pub flows: Option<Vec<PersonaFlowRef>>,
    pub flows_remove: Option<Vec<String>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CatalogManifest {
    pub name: String,
    pub version: u64,
    pub display_name: String,
    pub lifecycle: Lifecycle,
    pub routing: Routing,
    pub tools: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub options: Vec<PersonaOption>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model_recommendations: Option<ModelRecommendations>,
    pub skills: Vec<PersonaSkillRef>,
    /// Only explicit configuration entries belong in the canonical manifest.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub(crate) skill_settings: Vec<PersonaSkill>,
    #[serde(skip)]
    pub(crate) resolved_skills: Vec<PersonaSkill>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub capabilities: Vec<PersonaCapability>,
    /// Shipped defaults that no later layer redeclared. An unsaved head's plan
    /// ignores these but still uses declarations the person added to the persona.
    #[serde(skip_serializing_if = "BTreeSet::is_empty")]
    pub embedded_capability_defaults: BTreeSet<String>,
    pub identity: PersonaIdentity,
    pub fragments: Vec<String>,
    pub activation: PersonaActivation,
    pub requires: Vec<PersonaRequirement>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub extends: Option<PersonaExtends>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub release: Option<String>,
    pub disabled_blocks: Vec<String>,
    /// Sorted by package id. Omit an empty set to preserve pre-flow revision bytes.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub flows: Vec<CatalogFlowRef>,
}

impl CatalogManifest {
    pub fn default_message_tool(&self) -> Option<&'static str> {
        options::default_message_tool(&self.options)
    }

    pub fn explicit_skill_settings(&self) -> &[PersonaSkill] {
        &self.skill_settings
    }

    pub fn resolved_lists(&self) -> ResolvedPersonaLists<'_> {
        ResolvedPersonaLists {
            capabilities: &self.capabilities,
            flows: &self.flows,
            skills: &self.resolved_skills,
        }
    }

    pub fn canonical_value(&self) -> Value {
        serde_json::to_value(self).expect("catalog manifest serialization is infallible")
    }

    pub fn canonical_json(&self) -> String {
        prefrontal_core::rfc8785::canonical_json(&self.canonical_value())
            .expect("catalog manifest contains only canonical JSON values")
    }
}

/// A persona id is the bundle directory name: `^[a-z0-9][a-z0-9._-]{0,127}$`.
pub fn is_valid_persona_id(id: &str) -> bool {
    let bytes = id.as_bytes();
    if bytes.is_empty() || bytes.len() > 128 {
        return false;
    }
    let head_ok = bytes[0].is_ascii_lowercase() || bytes[0].is_ascii_digit();
    if !head_ok {
        return false;
    }
    bytes[1..]
        .iter()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'.' | b'_' | b'-'))
}

/// Canonical lowercase id used for providers, grand families, and each side of
/// a `provider/model` pair: `^[a-z0-9][a-z0-9._-]{0,63}$` after normalization.
fn is_valid_canonical_id(id: &str) -> bool {
    let bytes = id.as_bytes();
    if bytes.is_empty() || bytes.len() > 64 {
        return false;
    }
    let head_ok = bytes[0].is_ascii_lowercase() || bytes[0].is_ascii_digit();
    if !head_ok {
        return false;
    }
    bytes[1..]
        .iter()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'.' | b'_' | b'-'))
}

// ---------------------------------------------------------------------------
// Strict YAML-subset parsing
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq)]
enum Node {
    Scalar(Scalar),
    List(Vec<Node>),
    Map(Vec<(String, Node)>),
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Scalar {
    value: String,
    quoted: bool,
}

impl Node {
    fn kind(&self) -> &'static str {
        match self {
            Node::Scalar(_) => "scalar",
            Node::List(_) => "list",
            Node::Map(_) => "mapping",
        }
    }
}

struct Line {
    indent: usize,
    text: String,
}

fn malformed(message: impl Into<String>) -> ManifestFailure {
    ManifestFailure::new(failure_class::FRONTMATTER_MALFORMED, message)
}

/// Split raw `PERSONA.md` content into frontmatter lines and the prompt body.
pub fn split_frontmatter(content: &str) -> Result<(Vec<String>, String), ManifestFailure> {
    let mut lines = content.split_inclusive('\n');
    let first = lines.next().ok_or_else(|| malformed("empty PERSONA.md"))?;
    if first.trim_end_matches(['\r', '\n']).trim() != "---" {
        return Err(malformed("PERSONA.md must start with `---` frontmatter"));
    }
    let mut frontmatter = Vec::new();
    let mut body_offset = first.len();
    let mut closed = false;
    for line in lines {
        body_offset += line.len();
        if line.trim_end_matches(['\r', '\n']).trim() == "---" {
            closed = true;
            break;
        }
        frontmatter.push(line.trim_end_matches(['\r', '\n']).to_string());
    }
    if !closed {
        return Err(malformed("unterminated `---` frontmatter"));
    }
    Ok((frontmatter, content[body_offset..].to_string()))
}

fn prepare_lines(raw: &[String]) -> Result<Vec<Line>, ManifestFailure> {
    let mut lines = Vec::new();
    for raw_line in raw {
        let without_comment = strip_yaml_comment(raw_line);
        let trimmed = without_comment.trim();
        if trimmed.is_empty() {
            continue;
        }
        let indent_len = without_comment.len() - without_comment.trim_start().len();
        if without_comment[..indent_len].contains('\t') {
            return Err(malformed("tab indentation is not allowed"));
        }
        lines.push(Line {
            indent: indent_len,
            text: trimmed.to_string(),
        });
    }
    Ok(lines)
}

fn strip_yaml_comment(line: &str) -> &str {
    let mut quote = None;
    let mut escaped = false;
    for (index, ch) in line.char_indices() {
        match quote {
            Some('"') if escaped => escaped = false,
            Some('"') if ch == '\\' => escaped = true,
            Some(current) if ch == current => quote = None,
            Some(_) => {}
            None if matches!(ch, '\'' | '"') => quote = Some(ch),
            None if ch == '#'
                && (index == 0
                    || line[..index]
                        .chars()
                        .next_back()
                        .is_some_and(char::is_whitespace)) =>
            {
                return &line[..index];
            }
            None => {}
        }
    }
    line
}

struct Parser {
    lines: Vec<Line>,
    pos: usize,
}

impl Parser {
    fn peek(&self) -> Option<&Line> {
        self.lines.get(self.pos)
    }

    fn advance(&mut self) {
        self.pos += 1;
    }

    fn parse_block_map(
        &mut self,
        indent: usize,
        flow_entry: bool,
    ) -> Result<Vec<(String, Node)>, ManifestFailure> {
        let mut entries: Vec<(String, Node)> = Vec::new();
        while let Some(line) = self.peek() {
            if line.indent < indent {
                break;
            }
            if line.indent > indent {
                return Err(malformed(format!(
                    "unexpected indentation at `{}`",
                    line.text
                )));
            }
            if line.text == "-" || line.text.starts_with("- ") {
                break;
            }
            let (key, rest) = split_key(&line.text)?;
            let rest = rest.to_string();
            self.advance();
            let value = if rest.is_empty() {
                match self.peek() {
                    Some(next) if next.indent > indent => {
                        let next_indent = next.indent;
                        if next.text == "-" || next.text.starts_with("- ") {
                            Node::List(self.parse_block_list(
                                next_indent,
                                matches!(key.as_str(), "flows" | "options" | "values"),
                            )?)
                        } else {
                            Node::Map(self.parse_block_map(next_indent, false)?)
                        }
                    }
                    _ => return Err(malformed(format!("key `{key}` has no value"))),
                }
            } else if matches!(
                key.as_str(),
                "capabilities" | "skills" | "flows" | "flows_remove" | "options" | "values"
            ) || (flow_entry && key == "instance")
            {
                // Persona lists can use inline mappings. Keep the narrower
                // YAML grammar for unrelated fields.
                parse_flow_value_inner(&rest, true, 0)?
            } else {
                parse_flow_value(&rest)?
            };
            push_map_entry(&mut entries, key, value)?;
        }
        Ok(entries)
    }

    fn parse_block_list(
        &mut self,
        indent: usize,
        nested_entries: bool,
    ) -> Result<Vec<Node>, ManifestFailure> {
        let mut items = Vec::new();
        while let Some(line) = self.peek() {
            if line.indent < indent {
                break;
            }
            if line.indent > indent {
                return Err(malformed(format!(
                    "unexpected indentation at `{}`",
                    line.text
                )));
            }
            if !(line.text == "-" || line.text.starts_with("- ")) {
                return Err(malformed(format!(
                    "expected list item, found `{}`",
                    line.text
                )));
            }
            let rest = line.text[1..].trim_start().to_string();
            let rest_col = line.indent + (line.text.len() - line.text[1..].trim_start().len());
            if rest.is_empty() {
                return Err(malformed("empty list item"));
            }
            self.advance();
            if is_inline_map_entry(&rest) {
                // A `- key: value` item: parse the first entry from this line and
                // any continuation entries indented to the item's content column.
                let (key, value_text) = split_key(&rest)?;
                if value_text.is_empty() {
                    return Err(malformed(format!(
                        "list item key `{key}` must have an inline value"
                    )));
                }
                let first_value = parse_flow_value_inner(
                    value_text,
                    nested_entries && matches!(key.as_str(), "instance" | "values"),
                    0,
                )?;
                let mut entries = vec![(key, first_value)];
                if let Some(next) = self.peek() {
                    if next.indent == rest_col {
                        let continuation = self.parse_block_map(rest_col, nested_entries)?;
                        for (key, value) in continuation {
                            push_map_entry(&mut entries, key, value)?;
                        }
                    } else if next.indent > indent && next.indent != rest_col {
                        return Err(malformed(format!(
                            "unexpected indentation at `{}`",
                            next.text
                        )));
                    }
                }
                items.push(Node::Map(entries));
            } else {
                items.push(parse_flow_value_inner(&rest, nested_entries, 0)?);
            }
        }
        Ok(items)
    }
}

fn push_map_entry(
    entries: &mut Vec<(String, Node)>,
    key: String,
    value: Node,
) -> Result<(), ManifestFailure> {
    if entries.iter().any(|(existing, _)| existing == &key) {
        return Err(ManifestFailure::new(
            failure_class::DUPLICATE_KEY,
            format!("duplicate mapping key `{key}`"),
        ));
    }
    entries.push((key, value));
    Ok(())
}

/// True when a list-item payload begins a `key: value` mapping entry rather
/// than a plain scalar (quoted scalars containing `:` are not map entries).
fn is_inline_map_entry(text: &str) -> bool {
    if text.starts_with(['"', '\'', '[', '{']) {
        return false;
    }
    match text.find(':') {
        Some(idx) => {
            let after = &text[idx + 1..];
            after.is_empty() || after.starts_with(' ')
        }
        None => false,
    }
}

fn split_key(text: &str) -> Result<(String, &str), ManifestFailure> {
    let idx = text
        .find(':')
        .ok_or_else(|| malformed(format!("expected `key: value`, found `{text}`")))?;
    let key = text[..idx].trim();
    if key.is_empty() {
        return Err(malformed(format!("empty mapping key in `{text}`")));
    }
    if key.starts_with(['"', '\'', '&', '*', '?']) {
        return Err(malformed(format!("unsupported mapping key `{key}`")));
    }
    let rest = &text[idx + 1..];
    if !rest.is_empty() && !rest.starts_with(' ') {
        return Err(malformed(format!("missing space after `:` in `{text}`")));
    }
    Ok((key.to_string(), rest.trim()))
}

fn parse_flow_value(text: &str) -> Result<Node, ManifestFailure> {
    parse_flow_value_inner(text, false, 0)
}

fn parse_flow_value_inner(text: &str, nested: bool, depth: u8) -> Result<Node, ManifestFailure> {
    if depth > 8 {
        return Err(malformed("inline collections exceed the nesting limit"));
    }
    if let Some(inner) = text.strip_prefix('[') {
        let inner = inner
            .strip_suffix(']')
            .ok_or_else(|| malformed(format!("unterminated flow list `{text}`")))?;
        let mut items = Vec::new();
        for part in split_flow_items(inner, nested)? {
            items.push(if nested {
                parse_flow_value_inner(&part, nested, depth + 1)?
            } else {
                parse_scalar(&part)?
            });
        }
        return Ok(Node::List(items));
    }
    if let Some(inner) = text.strip_prefix('{') {
        let inner = inner
            .strip_suffix('}')
            .ok_or_else(|| malformed(format!("unterminated flow mapping `{text}`")))?;
        let mut entries = Vec::new();
        for part in split_flow_items(inner, nested)? {
            let (key, rest) = split_key(&part)?;
            if rest.is_empty() {
                return Err(malformed(format!("empty value for `{key}` in `{text}`")));
            }
            let value = if nested {
                parse_flow_value_inner(rest, nested, depth + 1)?
            } else {
                parse_scalar(rest)?
            };
            push_map_entry(&mut entries, key, value)?;
        }
        return Ok(Node::Map(entries));
    }
    parse_scalar(text)
}

/// Split flow-collection contents on commas, respecting quoted segments and,
/// only for flow references, balanced nested collections.
fn split_flow_items(inner: &str, nested: bool) -> Result<Vec<String>, ManifestFailure> {
    let inner = inner.trim();
    if inner.is_empty() {
        return Ok(Vec::new());
    }
    let mut items = Vec::new();
    let mut current = String::new();
    let mut quote: Option<char> = None;
    let mut closers = Vec::new();
    let mut escaped = false;
    for ch in inner.chars() {
        match quote {
            Some(q) => {
                current.push(ch);
                if nested && q == '"' && escaped {
                    escaped = false;
                } else if nested && q == '"' && ch == '\\' {
                    escaped = true;
                } else if ch == q {
                    quote = None;
                }
            }
            None => match ch {
                '"' | '\'' => {
                    quote = Some(ch);
                    current.push(ch);
                }
                '[' | ']' | '{' | '}' => {
                    if !nested {
                        return Err(malformed("nested flow collections are not allowed"));
                    }
                    match ch {
                        '[' => closers.push(']'),
                        '{' => closers.push('}'),
                        closer if closers.pop() != Some(closer) => {
                            return Err(malformed(
                                "`flows` contains unbalanced inline collections",
                            ));
                        }
                        _ => {}
                    }
                    current.push(ch);
                }
                ',' if closers.is_empty() => {
                    items.push(current.trim().to_string());
                    current.clear();
                }
                _ => current.push(ch),
            },
        }
    }
    if quote.is_some() {
        return Err(malformed("unterminated quote in flow collection"));
    }
    if !closers.is_empty() {
        return Err(malformed(
            "`flows` contains an unterminated inline collection",
        ));
    }
    items.push(current.trim().to_string());
    if items.iter().any(|item| item.is_empty()) {
        return Err(malformed("empty entry in flow collection"));
    }
    Ok(items)
}

fn parse_scalar(text: &str) -> Result<Node, ManifestFailure> {
    let text = text.trim();
    if text.is_empty() {
        return Err(malformed("empty scalar value"));
    }
    if let Some(inner) = text.strip_prefix('"') {
        let inner = inner
            .strip_suffix('"')
            .ok_or_else(|| malformed(format!("unterminated double quote in `{text}`")))?;
        return Ok(Node::Scalar(Scalar {
            value: inner.replace("\\\"", "\"").replace("\\\\", "\\"),
            quoted: true,
        }));
    }
    if let Some(inner) = text.strip_prefix('\'') {
        let inner = inner
            .strip_suffix('\'')
            .ok_or_else(|| malformed(format!("unterminated single quote in `{text}`")))?;
        return Ok(Node::Scalar(Scalar {
            value: inner.replace("''", "'"),
            quoted: true,
        }));
    }
    if text.starts_with('*') || text.starts_with('&') {
        return Err(ManifestFailure::new(
            failure_class::YAML_ALIAS,
            format!("YAML aliases and anchors are not allowed: `{text}`"),
        ));
    }
    if text.starts_with('!') {
        return Err(malformed(format!("YAML tags are not allowed: `{text}`")));
    }
    Ok(Node::Scalar(Scalar {
        value: text.to_string(),
        quoted: false,
    }))
}

/// True when a plain (unquoted) scalar would require implicit YAML type
/// coercion to be read as a string: such values are rejected rather than
/// coerced, per the closed-grammar contract.
fn requires_coercion(value: &str) -> bool {
    let lower = value.to_ascii_lowercase();
    if matches!(
        lower.as_str(),
        "true" | "false" | "yes" | "no" | "on" | "off" | "null" | "~"
    ) {
        return true;
    }
    value.parse::<f64>().is_ok()
}

// ---------------------------------------------------------------------------
// Closed-schema validation
// ---------------------------------------------------------------------------

fn expect_string(node: &Node, field: &str) -> Result<String, ManifestFailure> {
    let Node::Scalar(scalar) = node else {
        return Err(malformed(format!(
            "`{field}` must be a string, found a {}",
            node.kind()
        )));
    };
    if !scalar.quoted && requires_coercion(&scalar.value) {
        return Err(ManifestFailure::new(
            failure_class::SCALAR_COERCION,
            format!(
                "`{field}` value `{}` would require implicit scalar coercion; quote it if a string is intended",
                scalar.value
            ),
        ));
    }
    Ok(scalar.value.clone())
}

fn expect_uint(node: &Node, field: &str, failure: &'static str) -> Result<u64, ManifestFailure> {
    let Node::Scalar(scalar) = node else {
        return Err(ManifestFailure::new(
            failure,
            format!("`{field}` must be an integer, found a {}", node.kind()),
        ));
    };
    if scalar.quoted {
        return Err(ManifestFailure::new(
            failure,
            format!("`{field}` must be an unquoted integer"),
        ));
    }
    let digits_ok = !scalar.value.is_empty()
        && scalar.value.chars().all(|c| c.is_ascii_digit())
        && (scalar.value == "0" || !scalar.value.starts_with('0'));
    if !digits_ok {
        return Err(ManifestFailure::new(
            failure,
            format!(
                "`{field}` must be a non-negative integer, found `{}`",
                scalar.value
            ),
        ));
    }
    scalar
        .value
        .parse::<u64>()
        .map_err(|_| ManifestFailure::new(failure, format!("`{field}` is out of integer range")))
}

fn expect_string_list(node: &Node, field: &str) -> Result<Vec<String>, ManifestFailure> {
    let Node::List(items) = node else {
        return Err(malformed(format!(
            "`{field}` must be a list, found a {}",
            node.kind()
        )));
    };
    let mut values = Vec::new();
    for item in items {
        match item {
            Node::Scalar(_) => values.push(expect_string(item, field)?),
            other => {
                return Err(malformed(format!(
                    "`{field}` entries must be strings, found a {}",
                    other.kind()
                )));
            }
        }
    }
    Ok(values)
}

fn reject_unknown_keys(
    entries: &[(String, Node)],
    allowed: &[&str],
    context: &str,
) -> Result<(), ManifestFailure> {
    for (key, _) in entries {
        if !allowed.contains(&key.as_str()) {
            return Err(ManifestFailure::new(
                failure_class::UNKNOWN_KEY,
                format!("unknown key `{key}` in {context}"),
            ));
        }
    }
    Ok(())
}

fn find<'a>(entries: &'a [(String, Node)], key: &str) -> Option<&'a Node> {
    entries
        .iter()
        .find(|(existing, _)| existing == key)
        .map(|(_, node)| node)
}

// Persona flow syntax: `flows: [{package: dark-wake, version: 4}]` merges by
// package id; omitted flows and `flows: []` both inherit. `flows_remove: [id]`
// removes inherited packages before this layer's flows are added, so a later
// declaration (including in the same layer) adds them back. A separate removal
// key is smaller than overloading disabled_blocks: block ids are normalized and
// accumulated forever, whereas package ids are exact and removals are reversible.
const CATALOG_KEYS: &[&str] = &[
    "name",
    "version",
    "display_name",
    "lifecycle",
    "routing",
    "tools",
    "options",
    "model_recommendations",
    "capabilities",
    "skills",
    "identity",
    "fragments",
    "activation",
    "requires",
    "extends",
    "release",
    "disabled_blocks",
    "flows",
    "flows_remove",
];

/// Basal's docs/manifest.md:17 defines the flow-id alphabet (no first-byte rule);
/// docs/packages.md:13 caps package ids at 46 bytes to leave room for an instance
/// suffix. docs/packages.md:44 reserves ids ending in `_` plus 16 lowercase hex
/// digits, so a package id must not itself look like an instance id.
fn parse_flow_package_id(node: &Node, field: &str) -> Result<String, ManifestFailure> {
    let failure = failure_class::PERSONA_MANIFEST_FLOWS_INVALID;
    let package = string_for_class(node, field, failure)?;
    if package.is_empty()
        || package.len() > 46
        || !package.bytes().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'-' | b'_')
        })
    {
        return Err(ManifestFailure::new(
            failure,
            format!("`{field}` must be 1 to 46 bytes of a-z, 0-9, '-' or '_', found `{package}`"),
        ));
    }
    let bytes = package.as_bytes();
    if bytes.len() >= 17
        && bytes[bytes.len() - 17] == b'_'
        && bytes[bytes.len() - 16..]
            .iter()
            .all(|byte| byte.is_ascii_digit() || matches!(byte, b'a'..=b'f'))
    {
        return Err(ManifestFailure::new(
            failure,
            format!("`{field}` has a reserved instance-id suffix: `{package}`"),
        ));
    }
    Ok(package)
}

fn parse_flows(node: &Node) -> Result<Vec<PersonaFlowRef>, ManifestFailure> {
    let failure = failure_class::PERSONA_MANIFEST_FLOWS_INVALID;
    let Node::List(items) = node else {
        return Err(ManifestFailure::new(failure, "`flows` must be a list"));
    };
    let mut flows = Vec::with_capacity(items.len());
    let mut seen = BTreeSet::new();
    for item in items {
        let entries = expect_map(item, "flows entry", failure)?;
        reject_unknown_keys(
            entries,
            &["package", "version", "instance", "need"],
            "flows entry",
        )?;
        let required = |key: &str| {
            find(entries, key)
                .ok_or_else(|| ManifestFailure::new(failure, format!("`flows.{key}` is required")))
        };
        let package = parse_flow_package_id(required("package")?, "flows.package")?;
        if !seen.insert(package.clone()) {
            return Err(list_failure(failure_class::PERSONA_LIST_DUPLICATE));
        }
        let version = expect_uint(required("version")?, "flows.version", failure)?;
        if version == 0 {
            return Err(ManifestFailure::new(
                failure,
                "`flows.version` must be at least 1",
            ));
        }
        let instance = find(entries, "instance")
            .map(parse_flow_instance)
            .transpose()?;
        flows.push(PersonaFlowRef {
            package,
            version,
            instance,
            need: find(entries, "need").map(parse_need).transpose()?,
        });
    }
    Ok(flows)
}

fn parse_flow_instance(node: &Node) -> Result<PersonaFlowInstance, ManifestFailure> {
    use serde_json::Value;

    let invalid = |message: String| {
        ManifestFailure::new(failure_class::PERSONA_MANIFEST_FLOWS_INVALID, message)
    };
    let Node::Map(entries) = node else {
        return Err(invalid("`flows.instance` must be a mapping".into()));
    };
    let [(key, Node::Map(entries))] = entries.as_slice() else {
        return Err(invalid(
            "`flows.instance` must contain only the `params` mapping".into(),
        ));
    };
    if key != "params" {
        return Err(invalid("`flows.instance` requires `params`".into()));
    }
    let mut params = BTreeMap::new();
    for (name, value) in entries {
        let Node::Scalar(scalar) = value else {
            return Err(invalid(format!(
                "`flows.instance.params.{name}` must be a scalar"
            )));
        };
        if scalar.value.starts_with('$') && scalar.value != "$project_id" {
            return Err(invalid(format!(
                "unknown binding `{}` in `flows.instance.params.{name}`; expected `$project_id`",
                scalar.value
            )));
        }
        let value = if !scalar.quoted && requires_coercion(&scalar.value) {
            match serde_json::from_str(&scalar.value) {
                Ok(value @ (Value::Bool(_) | Value::Number(_))) => value,
                _ => return Err(invalid(format!("invalid scalar in `flows.instance.params.{name}`; quote it if a string is intended"))),
            }
        } else {
            Value::String(scalar.value.clone())
        };
        params.insert(name.clone(), value);
    }
    Ok(PersonaFlowInstance { params })
}

fn parse_flows_remove(node: &Node) -> Result<Vec<String>, ManifestFailure> {
    let failure = failure_class::PERSONA_MANIFEST_FLOWS_INVALID;
    let Node::List(items) = node else {
        return Err(ManifestFailure::new(
            failure,
            "`flows_remove` must be a list of package ids",
        ));
    };
    let mut packages = BTreeSet::new();
    for item in items {
        let package = parse_flow_package_id(item, "flows_remove")?;
        if !packages.insert(package.clone()) {
            return Err(ManifestFailure::new(
                failure,
                format!("duplicate `flows_remove` package: `{package}`"),
            ));
        }
    }
    Ok(packages.into_iter().collect())
}

fn expect_map<'a>(
    node: &'a Node,
    field: &str,
    failure: &'static str,
) -> Result<&'a [(String, Node)], ManifestFailure> {
    match node {
        Node::Map(entries) => Ok(entries),
        other => Err(ManifestFailure::new(
            failure,
            format!("`{field}` must be a mapping, found a {}", other.kind()),
        )),
    }
}

fn string_for_class(
    node: &Node,
    field: &str,
    failure: &'static str,
) -> Result<String, ManifestFailure> {
    match node {
        Node::Scalar(scalar) if scalar.quoted || !requires_coercion(&scalar.value) => {
            Ok(scalar.value.clone())
        }
        Node::Scalar(_) => Err(ManifestFailure::new(
            failure,
            format!("`{field}` must be a string and cannot rely on scalar coercion"),
        )),
        other => Err(ManifestFailure::new(
            failure,
            format!("`{field}` must be a string, found a {}", other.kind()),
        )),
    }
}

fn reject_keys_for_class(
    entries: &[(String, Node)],
    allowed: &[&str],
    context: &str,
    failure: &'static str,
) -> Result<(), ManifestFailure> {
    if let Some((key, _)) = entries
        .iter()
        .find(|(key, _)| !allowed.contains(&key.as_str()))
    {
        return Err(ManifestFailure::new(
            failure,
            format!("unknown key `{key}` in {context}"),
        ));
    }
    Ok(())
}

fn parse_identity(node: &Node) -> Result<PersonaIdentity, ManifestFailure> {
    let entries = expect_map(
        node,
        "identity",
        failure_class::PERSONA_MANIFEST_IDENTITY_INVALID,
    )?;
    reject_keys_for_class(
        entries,
        &["source"],
        "identity",
        failure_class::PERSONA_MANIFEST_IDENTITY_INVALID,
    )?;
    let source = find(entries, "source").ok_or_else(|| {
        ManifestFailure::new(
            failure_class::PERSONA_MANIFEST_IDENTITY_INVALID,
            "`identity` must contain `source`",
        )
    })?;
    match string_for_class(
        source,
        "identity.source",
        failure_class::PERSONA_MANIFEST_IDENTITY_INVALID,
    )?
    .as_str()
    {
        "registry" => Ok(PersonaIdentity {
            source: PersonaIdentitySource::Registry,
        }),
        other => Err(ManifestFailure::new(
            failure_class::PERSONA_MANIFEST_IDENTITY_INVALID,
            format!("`identity.source` must be `registry`, found `{other}`"),
        )),
    }
}

fn normalize_logical_ids(
    node: &Node,
    field: &str,
    failure: &'static str,
) -> Result<Vec<String>, ManifestFailure> {
    let items = match node {
        Node::List(items) => items,
        other => {
            return Err(ManifestFailure::new(
                failure,
                format!("`{field}` must be a list, found a {}", other.kind()),
            ))
        }
    };
    let mut normalized = Vec::with_capacity(items.len());
    let mut seen = BTreeSet::new();
    for item in items {
        let value = string_for_class(item, field, failure)?;
        let lower = value.trim().to_ascii_lowercase();
        let valid = lower
            .as_bytes()
            .first()
            .is_some_and(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit())
            && lower
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-');
        if !valid || lower == "." || lower == ".." {
            return Err(ManifestFailure::new(
                failure,
                format!("invalid `{field}` logical id `{value}`"),
            ));
        }
        if !seen.insert(lower.clone()) {
            return Err(ManifestFailure::new(
                failure,
                format!("duplicate normalized `{field}` logical id `{value}`"),
            ));
        }
        normalized.push(lower);
    }
    normalized.sort();
    Ok(normalized)
}

// `routing` must contain exactly the integer fields `iq` and `eq`, each in 0..=100.
fn parse_routing(routing_node: &Node) -> Result<Routing, ManifestFailure> {
    let Node::Map(routing_entries) = routing_node else {
        return Err(ManifestFailure::new(
            failure_class::INVALID_ROUTING,
            format!(
                "`routing` must be a mapping, found a {}",
                routing_node.kind()
            ),
        ));
    };
    reject_unknown_keys(routing_entries, &["iq", "eq"], "routing")?;
    let routing_value = |key: &'static str| -> Result<u8, ManifestFailure> {
        let node = find(routing_entries, key).ok_or_else(|| {
            ManifestFailure::new(
                failure_class::INVALID_ROUTING,
                format!("`routing` must contain `{key}`"),
            )
        })?;
        let value = expect_uint(node, key, failure_class::INVALID_ROUTING)?;
        if value > 100 {
            return Err(ManifestFailure::new(
                failure_class::INVALID_ROUTING,
                format!("`routing.{key}` must be in 0..=100, found {value}"),
            ));
        }
        Ok(value as u8)
    };
    Ok(Routing {
        iq: routing_value("iq")?,
        eq: routing_value("eq")?,
    })
}

fn parse_activation(node: &Node) -> Result<PersonaActivation, ManifestFailure> {
    let failure = failure_class::PERSONA_MANIFEST_ACTIVATION_INVALID;
    let entries = expect_map(node, "activation", failure)?;
    reject_keys_for_class(
        entries,
        &["target", "contexts", "name"],
        "activation",
        failure,
    )?;
    let target_node = find(entries, "target")
        .ok_or_else(|| ManifestFailure::new(failure, "`activation` must contain `target`"))?;
    let target = match string_for_class(target_node, "activation.target", failure)?.as_str() {
        "agent" => ActivationTarget::Agent,
        "role" => ActivationTarget::Role,
        other => {
            return Err(ManifestFailure::new(
                failure,
                format!("`activation.target` must be `agent` or `role`, found `{other}`"),
            ))
        }
    };
    let contexts_node = find(entries, "contexts")
        .ok_or_else(|| ManifestFailure::new(failure, "`activation` must contain `contexts`"))?;
    let Node::List(items) = contexts_node else {
        return Err(ManifestFailure::new(
            failure,
            "`activation.contexts` must be a non-empty list",
        ));
    };
    if items.is_empty() {
        return Err(ManifestFailure::new(
            failure,
            "`activation.contexts` must be non-empty",
        ));
    }
    let mut contexts = BTreeSet::new();
    for item in items {
        let pair = expect_map(item, "activation.contexts entry", failure)?;
        reject_keys_for_class(
            pair,
            &["model_family", "harness"],
            "activation.contexts entry",
            failure,
        )?;
        let parse_id = |key: &str| -> Result<String, ManifestFailure> {
            let node = find(pair, key).ok_or_else(|| {
                ManifestFailure::new(failure, format!("activation context is missing `{key}`"))
            })?;
            let raw = string_for_class(node, key, failure)?;
            let normalized = raw.trim().to_ascii_lowercase();
            if !is_valid_persona_id(&normalized) {
                return Err(ManifestFailure::new(
                    failure,
                    format!("invalid activation context `{key}` value `{raw}`"),
                ));
            }
            Ok(normalized)
        };
        contexts.insert(ActivationContext {
            model_family: parse_id("model_family")?,
            harness: parse_id("harness")?,
        });
    }
    let name = find(entries, "name")
        .map(|node| string_for_class(node, "activation.name", failure))
        .transpose()?;
    if let Some(name) = &name {
        if !is_valid_persona_id(name) {
            return Err(ManifestFailure::new(
                failure,
                format!("invalid `activation.name` `{name}`"),
            ));
        }
    }
    Ok(PersonaActivation {
        target,
        contexts: contexts.into_iter().collect(),
        name,
    })
}

fn parse_requires(node: &Node) -> Result<Vec<PersonaRequirement>, ManifestFailure> {
    let failure = failure_class::PERSONA_MANIFEST_REQUIRES_INVALID;
    let Node::List(items) = node else {
        return Err(ManifestFailure::new(failure, "`requires` must be a list"));
    };
    let mut requirements = Vec::with_capacity(items.len());
    let mut seen = BTreeSet::new();
    for item in items {
        let entries = expect_map(item, "requires entry", failure)?;
        let kind = find(entries, "kind")
            .ok_or_else(|| ManifestFailure::new(failure, "requires entry is missing `kind`"))?;
        let kind = string_for_class(kind, "requires.kind", failure)?;
        let optional_install = |allowed: &[&str]| -> Result<Option<String>, ManifestFailure> {
            reject_keys_for_class(entries, allowed, "requires entry", failure)?;
            find(entries, "install")
                .map(|node| string_for_class(node, "requires.install", failure))
                .transpose()
        };
        let required_id = |key: &str| -> Result<String, ManifestFailure> {
            let node = find(entries, key).ok_or_else(|| {
                ManifestFailure::new(failure, format!("requires `{kind}` is missing `{key}`"))
            })?;
            let raw = string_for_class(node, key, failure)?;
            let lower = raw.trim().to_ascii_lowercase();
            if !is_valid_persona_id(&lower) {
                return Err(ManifestFailure::new(
                    failure,
                    format!("invalid requires `{kind}` `{key}` value `{raw}`"),
                ));
            }
            Ok(lower)
        };
        let requirement = match kind.as_str() {
            "binary" => {
                let install = optional_install(&["kind", "name", "range", "install"])?;
                let name = required_id("name")?;
                let range_node = find(entries, "range").ok_or_else(|| {
                    ManifestFailure::new(failure, "requires `binary` is missing `range`")
                })?;
                let range = string_for_class(range_node, "requires.range", failure)?;
                let range = semver::VersionReq::parse(&range).map_err(|error| {
                    ManifestFailure::new(
                        failure,
                        format!("invalid semver range `{range}`: {error}"),
                    )
                })?;
                if crate::catalog_version::check_catalog_version_req(&range).is_err() {
                    return Err(ManifestFailure::new(
                        failure,
                        format!(
                            "invalid semver range `{range}`: core part above {}",
                            crate::catalog_version::CATALOG_VERSION_CORE_MAX
                        ),
                    ));
                }
                PersonaRequirement::Binary {
                    name,
                    range: range.to_string(),
                    install,
                }
            }
            "os" => PersonaRequirement::Os {
                install: optional_install(&["kind", "value", "install"])?,
                value: required_id("value")?,
            },
            "mcp_server" => PersonaRequirement::McpServer {
                install: optional_install(&["kind", "name", "install"])?,
                name: required_id("name")?,
            },
            "credential" => PersonaRequirement::Credential {
                install: optional_install(&["kind", "handle", "install"])?,
                handle: required_id("handle")?,
            },
            "model_family" => PersonaRequirement::ModelFamily {
                install: optional_install(&["kind", "value", "install"])?,
                value: required_id("value")?,
            },
            "harness_capability" => PersonaRequirement::HarnessCapability {
                install: optional_install(&["kind", "name", "install"])?,
                name: required_id("name")?,
            },
            other => {
                return Err(ManifestFailure::new(
                    failure,
                    format!("unknown requires kind `{other}`"),
                ))
            }
        };
        let (sort_kind, sort_value) = requirement.sort_key();
        let key = (sort_kind, sort_value.to_ascii_lowercase());
        if !seen.insert(key) {
            return Err(ManifestFailure::new(
                failure,
                format!("duplicate normalized requires entry `{sort_kind}:{sort_value}`"),
            ));
        }
        requirements.push(requirement);
    }
    requirements.sort_by(|left, right| left.sort_key().cmp(&right.sort_key()));
    Ok(requirements)
}

fn parse_extends(node: &Node, dir_id: &str) -> Result<PersonaExtends, ManifestFailure> {
    let failure = failure_class::PERSONA_MANIFEST_EXTENDS_SCOPE;
    let entries = expect_map(node, "extends", failure)?;
    reject_keys_for_class(entries, &["role", "tier"], "extends", failure)?;
    let role = find(entries, "role")
        .ok_or_else(|| ManifestFailure::new(failure, "`extends` must contain `role`"))?;
    let role = string_for_class(role, "extends.role", failure)?;
    if role != dir_id {
        return Err(ManifestFailure::new(
            failure,
            format!("catalog inheritance must stay within role `{dir_id}`, found `{role}`"),
        ));
    }
    let tier = find(entries, "tier")
        .ok_or_else(|| ManifestFailure::new(failure, "`extends` must contain `tier`"))?;
    let tier = string_for_class(tier, "extends.tier", failure)?;
    let tier = CatalogTier::parse(&tier)
        .ok_or_else(|| ManifestFailure::new(failure, format!("unknown extends tier `{tier}`")))?;
    if tier == CatalogTier::Agent {
        return Err(ManifestFailure::new(
            failure,
            "`extends.tier` cannot name the agent tier",
        ));
    }
    Ok(PersonaExtends { role, tier })
}

fn parse_release(node: &Node) -> Result<String, ManifestFailure> {
    let failure = failure_class::PERSONA_MANIFEST_RELEASE_INVALID;
    let raw = string_for_class(node, "release", failure)?;
    let version = semver::Version::parse(&raw).map_err(|error| {
        ManifestFailure::new(failure, format!("invalid release `{raw}`: {error}"))
    })?;
    if crate::catalog_version::check_catalog_version_core(
        version.major,
        version.minor,
        version.patch,
    )
    .is_err()
    {
        return Err(ManifestFailure::new(
            failure,
            format!(
                "invalid release `{raw}`: core part above {}",
                crate::catalog_version::CATALOG_VERSION_CORE_MAX
            ),
        ));
    }
    Ok(version.to_string())
}

fn parse_entries(frontmatter: &[String]) -> Result<Vec<(String, Node)>, ManifestFailure> {
    let lines = prepare_lines(frontmatter)?;
    if lines.is_empty() {
        return Err(malformed("empty frontmatter"));
    }
    if lines[0].indent != 0 {
        return Err(malformed("top-level keys must not be indented"));
    }
    let mut parser = Parser { lines, pos: 0 };
    let entries = parser.parse_block_map(0, false)?;
    if parser.pos != parser.lines.len() {
        return Err(malformed(format!(
            "unexpected content at `{}`",
            parser.lines[parser.pos].text
        )));
    }
    Ok(entries)
}

/// Parse and validate the frontmatter of one `PERSONA.md` against the closed
/// v1 schema. `dir_id` is the bundle directory name; `catalog` is the
/// host-supplied permission catalog used to validate `tools`.
pub fn parse_manifest(
    frontmatter: &[String],
    dir_id: &str,
    catalog: Option<&ToolCatalog>,
) -> Result<PersonaManifest, ManifestFailure> {
    let entries = parse_entries(frontmatter)?;
    reject_unknown_keys(&entries, CATALOG_KEYS, "manifest")?;

    let required = |key: &str| -> Result<&Node, ManifestFailure> {
        find(&entries, key).ok_or_else(|| {
            ManifestFailure::new(
                failure_class::MISSING_REQUIRED_FIELD,
                format!("missing required field `{key}`"),
            )
        })
    };

    // name: must equal the bundle directory id exactly.
    let name = expect_string(required("name")?, "name")?;
    if name != dir_id {
        return Err(ManifestFailure::new(
            failure_class::NAME_MISMATCH,
            format!("manifest name `{name}` does not match bundle directory id `{dir_id}`"),
        ));
    }

    // version: positive integer.
    let version = expect_uint(
        required("version")?,
        "version",
        failure_class::INVALID_VERSION,
    )?;
    if version == 0 {
        return Err(ManifestFailure::new(
            failure_class::INVALID_VERSION,
            "`version` must be a positive integer",
        ));
    }

    // display_name: non-empty presentation text of at most 128 UTF-8 bytes.
    let display_name = expect_string(required("display_name")?, "display_name")?;
    if display_name.trim().is_empty() || display_name.len() > 128 {
        return Err(ManifestFailure::new(
            failure_class::INVALID_DISPLAY_NAME,
            "`display_name` must be non-empty and at most 128 UTF-8 bytes",
        ));
    }

    // lifecycle: exactly one of the three strings; never a list.
    let lifecycle_node = required("lifecycle")?;
    let lifecycle = match lifecycle_node {
        Node::Scalar(scalar) => match scalar.value.as_str() {
            "seat" => Lifecycle::Seat,
            "hire" => Lifecycle::Hire,
            "both" => Lifecycle::Both,
            other => {
                return Err(ManifestFailure::new(
                    failure_class::INVALID_LIFECYCLE,
                    format!("`lifecycle` must be `seat`, `hire`, or `both`, found `{other}`"),
                ));
            }
        },
        other => {
            return Err(ManifestFailure::new(
                failure_class::INVALID_LIFECYCLE,
                format!(
                    "`lifecycle` must be a single string, found a {}",
                    other.kind()
                ),
            ));
        }
    };

    let routing = parse_routing(required("routing")?)?;

    // tools: ordered list of unique normalized permission identifiers,
    // validated against the host-supplied catalog. Never a handwritten list.
    let tools_node = required("tools")?;
    let tools = match tools_node {
        Node::List(_) => expect_string_list(tools_node, "tools")?,
        other => {
            return Err(ManifestFailure::new(
                failure_class::INVALID_TOOLS,
                format!("`tools` must be a list, found a {}", other.kind()),
            ));
        }
    };
    let mut seen_tools = BTreeSet::new();
    for tool in &tools {
        if tool.trim().is_empty() {
            return Err(ManifestFailure::new(
                failure_class::INVALID_TOOLS,
                "`tools` entries must be non-empty",
            ));
        }
        if !seen_tools.insert(tool.trim().to_ascii_lowercase()) {
            return Err(ManifestFailure::new(
                failure_class::DUPLICATE_TOOL,
                format!("duplicate tool identifier `{tool}`"),
            ));
        }
    }
    if !tools.is_empty() {
        let Some(catalog) = catalog else {
            return Err(ManifestFailure::new(
                failure_class::TOOL_CATALOG_UNAVAILABLE,
                "tool catalog is unavailable; declared tools cannot be validated",
            ));
        };
        for tool in &tools {
            if !catalog.tools.contains(tool) {
                return Err(ManifestFailure::new(
                    failure_class::UNKNOWN_TOOL,
                    format!(
                        "unknown tool `{tool}` (catalog version {})",
                        catalog.version
                    ),
                ));
            }
        }
    }

    let options = find(&entries, "options")
        .map(parse_options)
        .transpose()?
        .unwrap_or_default();

    // model_recommendations: optional closed {models, providers, families}.
    let model_recommendations = match find(&entries, "model_recommendations") {
        None => None,
        Some(node) => {
            let Node::Map(rec_entries) = node else {
                return Err(ManifestFailure::new(
                    failure_class::INVALID_RECOMMENDATION,
                    format!(
                        "`model_recommendations` must be a mapping, found a {}",
                        node.kind()
                    ),
                ));
            };
            reject_unknown_keys(
                rec_entries,
                &["models", "providers", "families"],
                "model_recommendations",
            )?;
            let list = |key: &str| -> Result<Vec<String>, ManifestFailure> {
                let Some(node) = find(rec_entries, key) else {
                    return Ok(Vec::new());
                };
                let raw = expect_string_list(node, key)?;
                let mut normalized = Vec::new();
                let mut seen = BTreeSet::new();
                for entry in raw {
                    let lower = entry.trim().to_ascii_lowercase();
                    let shape_ok = if key == "models" {
                        match lower.split_once('/') {
                            Some((provider, model)) => {
                                is_valid_canonical_id(provider) && is_valid_canonical_id(model)
                            }
                            None => false,
                        }
                    } else {
                        is_valid_canonical_id(&lower)
                    };
                    if !shape_ok {
                        return Err(ManifestFailure::new(
                            failure_class::INVALID_RECOMMENDATION,
                            format!("invalid `{key}` recommendation `{entry}`"),
                        ));
                    }
                    if !seen.insert(lower.clone()) {
                        return Err(ManifestFailure::new(
                            failure_class::DUPLICATE_RECOMMENDATION,
                            format!("duplicate normalized `{key}` recommendation `{entry}`"),
                        ));
                    }
                    normalized.push(lower);
                }
                Ok(normalized)
            };
            Some(ModelRecommendations {
                models: list("models")?,
                providers: list("providers")?,
                families: list("families")?,
            })
        }
    };

    let capabilities = find(&entries, "capabilities")
        .map(parse_capabilities)
        .transpose()?
        .unwrap_or_default();
    let mut skill_settings = Vec::new();
    // Legacy `id`/`injection` skill entries stay in `skills`, apart from the new
    // skill settings, so their system-prompt placement and the persona's serialized
    // bytes (and so its digest) don't change.
    let skills = match find(&entries, "skills") {
        None => Vec::new(),
        Some(node) => {
            let Node::List(items) = node else {
                return Err(ManifestFailure::new(
                    failure_class::INVALID_SKILLS,
                    format!("`skills` must be a list, found a {}", node.kind()),
                ));
            };
            let mut skills = Vec::new();
            let mut seen = BTreeSet::new();
            for item in items {
                let Node::Map(skill_entries) = item else {
                    return Err(ManifestFailure::new(
                        failure_class::INVALID_SKILLS,
                        format!(
                            "`skills` entries must be `{{id, injection}}` mappings, found a {}",
                            item.kind()
                        ),
                    ));
                };
                if find(skill_entries, "skill").is_some() {
                    let skill = parse_skill(item)?;
                    if !seen.insert(skill.skill.trim().to_ascii_lowercase()) {
                        return Err(list_failure(failure_class::PERSONA_LIST_DUPLICATE));
                    }
                    skill_settings.push(skill);
                    continue;
                }
                reject_unknown_keys(skill_entries, &["id", "injection"], "skills entry")?;
                let id_node = find(skill_entries, "id").ok_or_else(|| {
                    ManifestFailure::new(
                        failure_class::INVALID_SKILLS,
                        "`skills` entry is missing `id`",
                    )
                })?;
                let id = expect_string(id_node, "skills.id")?;
                if id.trim().is_empty() {
                    return Err(ManifestFailure::new(
                        failure_class::INVALID_SKILLS,
                        "`skills.id` must be non-empty",
                    ));
                }
                let injection_node = find(skill_entries, "injection").ok_or_else(|| {
                    ManifestFailure::new(
                        failure_class::INVALID_SKILLS,
                        format!("skill `{id}` is missing `injection`"),
                    )
                })?;
                let injection = expect_uint(
                    injection_node,
                    "injection",
                    failure_class::INVALID_INJECTION,
                )?;
                if injection > 2 {
                    return Err(ManifestFailure::new(
                        failure_class::INVALID_INJECTION,
                        format!("skill `{id}` injection must be 0, 1, or 2, found {injection}"),
                    ));
                }
                if !seen.insert(id.trim().to_ascii_lowercase()) {
                    return Err(ManifestFailure::new(
                        failure_class::DUPLICATE_SKILL,
                        format!("duplicate skill `{id}`"),
                    ));
                }
                skills.push(PersonaSkillRef {
                    id,
                    injection: injection as u8,
                });
            }
            skills
        }
    };

    let identity = find(&entries, "identity").map(parse_identity).transpose()?;
    let fragments = find(&entries, "fragments")
        .map(|node| {
            normalize_logical_ids(
                node,
                "fragments",
                failure_class::PERSONA_MANIFEST_FRAGMENT_INVALID,
            )
        })
        .transpose()?
        .unwrap_or_default();
    let activation = find(&entries, "activation")
        .map(parse_activation)
        .transpose()?;
    let requires = find(&entries, "requires")
        .map(parse_requires)
        .transpose()?
        .unwrap_or_default();
    let extends = find(&entries, "extends")
        .map(|node| parse_extends(node, dir_id))
        .transpose()?;
    let release = find(&entries, "release").map(parse_release).transpose()?;
    let flows = find(&entries, "flows")
        .map(parse_flows)
        .transpose()?
        .unwrap_or_default();
    let flows_remove = find(&entries, "flows_remove")
        .map(parse_flows_remove)
        .transpose()?
        .unwrap_or_default();
    let disabled_blocks = find(&entries, "disabled_blocks")
        .map(|node| {
            normalize_logical_ids(
                node,
                "disabled_blocks",
                failure_class::PERSONA_MANIFEST_FRAGMENT_INVALID,
            )
        })
        .transpose()?
        .unwrap_or_default();

    Ok(PersonaManifest {
        name,
        version,
        display_name,
        lifecycle,
        routing,
        tools,
        options,
        model_recommendations,
        skills,
        skill_settings,
        capabilities,
        identity,
        fragments,
        activation,
        requires,
        extends,
        release,
        disabled_blocks,
        flows,
        flows_remove,
    })
}

/// Parse one catalog layer. The lowest present layer is full; later layers are
/// partial so omitted fields inherit rather than acquiring per-layer defaults.
pub fn parse_catalog_manifest_layer(
    frontmatter: &[String],
    dir_id: &str,
    catalog: Option<&ToolCatalog>,
    tier: CatalogTier,
    full: bool,
) -> Result<CatalogManifestLayer, ManifestFailure> {
    let entries = parse_entries(frontmatter)?;
    reject_unknown_keys(&entries, CATALOG_KEYS, "manifest")?;
    let present = |key: &str| find(&entries, key).is_some();
    if full {
        let missing = [
            "name",
            "version",
            "display_name",
            "lifecycle",
            "routing",
            "tools",
            "identity",
            "activation",
        ]
        .into_iter()
        .filter(|key| !present(key))
        .collect::<Vec<_>>();
        if !missing.is_empty() {
            return Err(ManifestFailure::new(
                failure_class::PERSONA_MANIFEST_BASE_INCOMPLETE,
                format!("lowest catalog layer is missing: {}", missing.join(", ")),
            ));
        }
    }

    let mut complete = frontmatter.to_vec();
    if !present("name") {
        complete.push(format!("name: {dir_id}"));
    }
    if !present("version") {
        complete.push("version: 1".to_string());
    }
    if !present("display_name") {
        complete.push("display_name: \"Partial catalog override\"".to_string());
    }
    if !present("lifecycle") {
        complete.push("lifecycle: seat".to_string());
    }
    if !present("routing") {
        complete.extend([
            "routing:".to_string(),
            "  iq: 0".to_string(),
            "  eq: 0".to_string(),
        ]);
    }
    if !present("tools") {
        complete.push("tools: []".to_string());
    }
    let parsed = parse_manifest(&complete, dir_id, catalog)?;
    if let Some(extends) = &parsed.extends {
        if extends.tier >= tier {
            return Err(ManifestFailure::new(
                failure_class::PERSONA_MANIFEST_EXTENDS_SCOPE,
                format!(
                    "tier `{}` may extend only a lower tier, found `{}`",
                    tier.as_str(),
                    extends.tier.as_str()
                ),
            ));
        }
    }

    Ok(CatalogManifestLayer {
        tier,
        name: present("name").then_some(parsed.name),
        version: present("version").then_some(parsed.version),
        display_name: present("display_name").then_some(parsed.display_name),
        lifecycle: present("lifecycle").then_some(parsed.lifecycle),
        routing: present("routing").then_some(parsed.routing),
        tools: present("tools").then_some(parsed.tools),
        options: parsed.options,
        model_recommendations: present("model_recommendations")
            .then_some(parsed.model_recommendations.unwrap_or_default()),
        skills: (present("skills")
            && (parsed.skill_settings.is_empty() || !parsed.skills.is_empty()))
        .then_some(parsed.skills),
        skill_settings: parsed.skill_settings,
        capabilities: parsed.capabilities,
        identity: parsed.identity,
        fragments: present("fragments").then_some(parsed.fragments),
        activation: parsed.activation,
        requires: present("requires").then_some(parsed.requires),
        extends: parsed.extends,
        release: parsed.release,
        disabled_blocks: present("disabled_blocks").then_some(parsed.disabled_blocks),
        flows: present("flows").then_some(parsed.flows),
        flows_remove: present("flows_remove").then_some(parsed.flows_remove),
    })
}

/// Fold parsed layers from least to most specific. Persona configuration lists
/// merge by id; legacy prompt fields retain their original replacement rules.
pub fn compose_catalog_manifest(
    role: &str,
    layers: &[CatalogManifestLayer],
) -> Result<CatalogManifest, ManifestFailure> {
    if layers.is_empty() {
        return Err(ManifestFailure::new(
            failure_class::PERSONA_MANIFEST_BASE_INCOMPLETE,
            format!("catalog role `{role}` has no layers"),
        ));
    }
    for pair in layers.windows(2) {
        if pair[0].tier >= pair[1].tier {
            return Err(ManifestFailure::new(
                failure_class::FRONTMATTER_MALFORMED,
                "catalog layers must be strictly ordered from registry to agent",
            ));
        }
    }
    fold_catalog_manifest(role, layers)
}

/// Apply ordered layers without comparing tiers. Embedded ancestry is folded
/// within the registry tier before the runtime catalog composes distinct tiers.
pub(crate) fn fold_catalog_manifest(
    role: &str,
    layers: &[CatalogManifestLayer],
) -> Result<CatalogManifest, ManifestFailure> {
    let mut name = None;
    let mut version = None;
    let mut display_name = None;
    let mut lifecycle = None;
    let mut routing = None;
    let mut tools = None;
    let mut options = BTreeMap::new();
    let mut model_recommendations = None;
    let mut skills = None;
    let mut identity = None;
    let mut fragments = None;
    let mut activation = None;
    let mut requires = None;
    let mut extends = None;
    let mut release = None;
    let mut disabled_blocks = BTreeSet::new();
    let mut capabilities = BTreeMap::<String, PersonaCapability>::new();
    let mut skill_settings = BTreeMap::<String, PersonaSkill>::new();
    let mut configured_skill_ids = BTreeSet::new();
    let mut flows = BTreeMap::<String, CatalogFlowRef>::new();
    let mut mandatory_flows = BTreeMap::<String, bool>::new();

    for layer in layers {
        if let Some(value) = &layer.name {
            name = Some(value.clone());
        }
        if let Some(value) = layer.version {
            version = Some(value);
        }
        if let Some(value) = &layer.display_name {
            display_name = Some(value.clone());
        }
        if let Some(value) = layer.lifecycle {
            lifecycle = Some(value);
        }
        if let Some(value) = layer.routing {
            routing = Some(value);
        }
        if let Some(value) = &layer.tools {
            tools = Some(value.clone());
        }
        fold_options(&mut options, &layer.options)?;
        if let Some(value) = &layer.model_recommendations {
            model_recommendations = Some(value.clone());
        }
        if let Some(value) = &layer.skills {
            skills = Some(value.clone());
        }
        for capability in &layer.capabilities {
            let prior = capabilities.get(&capability.capability);
            let need = merge_need(prior.map(|item| item.need), capability.need)?;
            let default_delivery = if need == PersonaNeed::Mandatory {
                CapabilityDelivery::Direct
            } else {
                capability
                    .default_delivery
                    .or_else(|| prior.map(|item| item.default_delivery))
                    .unwrap_or_else(|| {
                        if need == PersonaNeed::Recommended {
                            RECOMMENDED_CAPABILITY_DELIVERY
                        } else {
                            CapabilityDelivery::default()
                        }
                    })
            };
            capabilities.insert(
                capability.capability.clone(),
                PersonaCapability {
                    capability: capability.capability.clone(),
                    need,
                    default_delivery,
                },
            );
        }
        let legacy_skills = layer.skills.iter().flatten().map(|skill| PersonaSkill {
            skill: skill.id.clone(),
            need: if skill.injection == 0 {
                PersonaNeed::Recommended
            } else {
                PersonaNeed::Mandatory
            },
            default_delivery: Some(if skill.injection == 0 {
                SkillDelivery::Search
            } else {
                SkillDelivery::Pinned
            }),
        });
        configured_skill_ids.extend(layer.skill_settings.iter().map(|skill| skill.skill.clone()));
        for skill in legacy_skills.chain(layer.skill_settings.iter().cloned()) {
            let id = skill.skill.trim().to_ascii_lowercase();
            let prior = skill_settings.get(&id);
            let need = merge_need(prior.map(|item| item.need), skill.need)?;
            let default_delivery = if need == PersonaNeed::Mandatory {
                SkillDelivery::Pinned
            } else {
                skill
                    .default_delivery
                    .or_else(|| prior.map(|item| item.default_delivery))
                    .unwrap_or_default()
            };
            skill_settings.insert(
                id,
                PersonaSkill {
                    skill: skill.skill,
                    need,
                    default_delivery,
                },
            );
        }
        if let Some(value) = &layer.identity {
            identity = Some(value.clone());
        }
        if let Some(value) = &layer.fragments {
            fragments = Some(value.clone());
        }
        if let Some(value) = &layer.activation {
            if activation
                .as_ref()
                .is_some_and(|prior: &PersonaActivation| prior.target != value.target)
            {
                return Err(ManifestFailure::new(
                    failure_class::PERSONA_ACTIVATION_TARGET_MISMATCH,
                    format!("catalog role `{role}` changes activation target between layers"),
                ));
            }
            activation = Some(value.clone());
        }
        if let Some(value) = &layer.requires {
            requires = Some(value.clone());
        }
        if let Some(value) = &layer.extends {
            extends = Some(value.clone());
        }
        if let Some(value) = &layer.release {
            release = Some(value.clone());
        }
        if let Some(values) = &layer.disabled_blocks {
            disabled_blocks.extend(values.iter().cloned());
        }
        if let Some(packages) = &layer.flows_remove {
            for package in packages {
                // Before `need` existed, `flows_remove` could remove an inherited
                // flow. Keep that behavior unless a layer marks the flow mandatory.
                if mandatory_flows.get(package) == Some(&true) {
                    return Err(list_failure(
                        failure_class::PERSONA_LIST_MANDATORY_DOWNGRADE,
                    ));
                }
                flows.remove(package);
            }
        }
        if let Some(references) = &layer.flows {
            for reference in references {
                let prior = if mandatory_flows.contains_key(&reference.package) {
                    Some(PersonaNeed::Mandatory)
                } else {
                    flows.get(&reference.package).map(|flow| flow.need)
                };
                let need = merge_need(prior, reference.need.unwrap_or_default())?;
                if need == PersonaNeed::Mandatory {
                    let explicit = mandatory_flows
                        .entry(reference.package.clone())
                        .or_default();
                    *explicit |= reference.need == Some(PersonaNeed::Mandatory);
                }
                flows.insert(
                    reference.package.clone(),
                    CatalogFlowRef {
                        package: reference.package.clone(),
                        version: reference.version,
                        winning_tier: layer.tier,
                        instance: reference.instance.clone(),
                        need,
                    },
                );
            }
        }
    }

    let options = validate_options(options)?;
    let incomplete = |field: &str| {
        ManifestFailure::new(
            failure_class::PERSONA_MANIFEST_BASE_INCOMPLETE,
            format!("composed catalog role `{role}` is missing `{field}`"),
        )
    };
    let name = name.ok_or_else(|| incomplete("name"))?;
    if name != role {
        return Err(ManifestFailure::new(
            failure_class::NAME_MISMATCH,
            format!("composed name `{name}` does not match role `{role}`"),
        ));
    }
    Ok(CatalogManifest {
        name,
        version: version.ok_or_else(|| incomplete("version"))?,
        display_name: display_name.ok_or_else(|| incomplete("display_name"))?,
        lifecycle: lifecycle.ok_or_else(|| incomplete("lifecycle"))?,
        routing: routing.ok_or_else(|| incomplete("routing"))?,
        tools: tools.ok_or_else(|| incomplete("tools"))?,
        options,
        model_recommendations,
        skills: skills.unwrap_or_default(),
        skill_settings: skill_settings
            .iter()
            .filter(|(id, _)| configured_skill_ids.contains(*id))
            .map(|(_, skill)| skill.clone())
            .collect(),
        resolved_skills: skill_settings.into_values().collect(),
        capabilities: capabilities.into_values().collect(),
        embedded_capability_defaults: BTreeSet::new(),
        identity: identity.ok_or_else(|| incomplete("identity"))?,
        fragments: fragments.unwrap_or_default(),
        activation: activation.ok_or_else(|| incomplete("activation"))?,
        requires: requires.unwrap_or_default(),
        extends,
        release,
        disabled_blocks: disabled_blocks.into_iter().collect(),
        flows: flows.into_values().collect(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const BASE: &str = "name: mason\nversion: 1\ndisplay_name: Mason\nlifecycle: both\nrouting: {iq: 70, eq: 60}\ntools: []\nidentity: {source: registry}\nactivation:\n  target: role\n  contexts:\n    - model_family: gpt\n      harness: opencode\n";

    fn parse_layer(
        tier: CatalogTier,
        additions: &str,
    ) -> Result<CatalogManifestLayer, ManifestFailure> {
        let full = tier == CatalogTier::Registry;
        let source = format!("{}{additions}", if full { BASE } else { "name: mason\n" });
        parse_catalog_manifest_layer(
            &source.lines().map(str::to_string).collect::<Vec<_>>(),
            "mason",
            None,
            tier,
            full,
        )
    }

    fn assert_refused(source: &str, field: &str, class: &str) {
        for tier in [CatalogTier::Registry, CatalogTier::Project] {
            let error = parse_layer(tier, source).unwrap_err();
            assert_eq!(error.failure_class, class, "{}", error.message);
            assert!(error.message.contains(field), "{}", error.message);
        }
    }

    #[test]
    fn release_core_parts_above_2_to_53_minus_1_are_refused_like_malformed() {
        let accepted =
            parse_layer(CatalogTier::Global, "release: \"9007199254740991.0.0\"\n").unwrap();
        assert_eq!(accepted.release.as_deref(), Some("9007199254740991.0.0"));
        let error =
            parse_layer(CatalogTier::Global, "release: \"9007199254740992.0.0\"\n").unwrap_err();
        assert_eq!(
            error.failure_class,
            failure_class::PERSONA_MANIFEST_RELEASE_INVALID,
            "{}",
            error.message
        );
        assert!(error.message.contains("release"), "{}", error.message);
    }

    #[test]
    fn persona_lists_combine_needs_deliveries_and_legacy_skill_refs() {
        use PersonaNeed::{Mandatory, Optional, Recommended};
        let base = parse_layer(CatalogTier::Registry, concat!(
            "capabilities: {required: [code.read/v1], optional: [prefrontal:board/v1]}\n",
            "skills:\n  - {id: rust, injection: 2}\n  - {id: git, injection: 0}\n",
            "flows: [{package: board-tidy, version: 5}, {package: ci-watch, version: 1, need: optional}]\n",
        )).unwrap();
        let global = parse_layer(CatalogTier::Global, concat!(
            "capabilities:\n  - {capability: prefrontal:board/v1, need: recommended, delivery: search}\n",
                "skills: [{skill: '@example/new', need: optional, delivery: pinned}, {skill: promoted, need: optional, delivery: search}]\n",
        )).unwrap();
        let workspace = parse_layer(
            CatalogTier::Workspace,
            concat!(
                "capabilities: [{capability: code.read/v1, need: mandatory, delivery: direct}]\n",
                "skills: [{skill: '@example/new', need: recommended}]\n",
                "flows: [{package: ci-watch, version: 2, need: recommended}]\n",
            ),
        )
        .unwrap();
        let project = parse_layer(
            CatalogTier::Project,
            "capabilities: [{capability: prefrontal:board/v1, need: mandatory}]\nskills: [{skill: promoted, need: mandatory}]\n",
        )
        .unwrap();
        let composed =
            compose_catalog_manifest("mason", &[base, global, workspace, project]).unwrap();
        let lists = composed.resolved_lists();
        assert_eq!(
            lists.capabilities,
            [
                PersonaCapability {
                    capability: "code.read/v1".into(),
                    need: Mandatory,
                    default_delivery: CapabilityDelivery::Direct
                },
                PersonaCapability {
                    capability: "prefrontal:board/v1".into(),
                    need: Mandatory,
                    default_delivery: CapabilityDelivery::Direct
                },
            ]
        );
        assert_eq!(
            lists.skills,
            [
                PersonaSkill {
                    skill: "@example/new".into(),
                    need: Recommended,
                    default_delivery: SkillDelivery::Pinned
                },
                PersonaSkill {
                    skill: "git".into(),
                    need: Recommended,
                    default_delivery: SkillDelivery::Search
                },
                PersonaSkill {
                    skill: "promoted".into(),
                    need: Mandatory,
                    default_delivery: SkillDelivery::Pinned
                },
                PersonaSkill {
                    skill: "rust".into(),
                    need: Mandatory,
                    default_delivery: SkillDelivery::Pinned
                },
            ]
        );
        assert_eq!(composed.skills[0].injection, 2);
        assert_eq!(composed.skills[1].injection, 0);
        assert_eq!(
            composed
                .skill_settings
                .iter()
                .map(|skill| skill.skill.as_str())
                .collect::<Vec<_>>(),
            ["@example/new", "promoted"]
        );
        assert_eq!(
            lists
                .flows
                .iter()
                .map(|flow| (flow.package.as_str(), flow.need, flow.winning_tier))
                .collect::<Vec<_>>(),
            [
                ("board-tidy", Mandatory, CatalogTier::Registry),
                ("ci-watch", Recommended, CatalogTier::Workspace),
            ]
        );
        let legacy = parse_layer(
            CatalogTier::Registry,
            "capabilities: {optional: [code.read/v1]}\n",
        )
        .unwrap();
        let legacy = compose_catalog_manifest("mason", &[legacy]).unwrap();
        assert_eq!(legacy.capabilities[0].need, Optional);
        assert_eq!(
            legacy.capabilities[0].default_delivery,
            CapabilityDelivery::Direct
        );
    }

    #[test]
    fn persona_lists_reject_invalid_entries_and_duplicates() {
        use failure_class::*;
        for (source, class) in [
            ("capabilities: [{capability: code.read/v1, need: enabled}]", PERSONA_LIST_NEED_INVALID),
            ("capabilities: [{capability: code.read/v1, need: recommended, delivery: attached}]", PERSONA_LIST_DELIVERY_INVALID),
            ("capabilities: [{capability: code.read/v1, need: mandatory, delivery: pinned}]", PERSONA_LIST_MANDATORY_DELIVERY),
            ("capabilities: [{capability: 'code read', need: mandatory}]", PERSONA_LIST_CAPABILITY_INVALID),
            ("capabilities: {required: [code.read/v1], optional: [code.read/v1]}", PERSONA_LIST_DUPLICATE),
            ("capabilities: [{capability: code.read/v1, need: mandatory}, {capability: code.read/v1, need: optional}]", PERSONA_LIST_DUPLICATE),
            ("flows: [{package: board-tidy, version: 5, need: yes}]", PERSONA_LIST_NEED_INVALID),
            ("skills: [{skill: rust, need: recommended, delivery: direct}]", PERSONA_LIST_DELIVERY_INVALID),
            ("skills: [{skill: rust, need: mandatory, delivery: search}]", PERSONA_LIST_MANDATORY_DELIVERY),
            ("skills: [{skill: rust, need: mandatory}, {skill: rust, need: optional}]", PERSONA_LIST_DUPLICATE),
        ] {
            let failure = parse_layer(CatalogTier::Registry, source).unwrap_err();
            assert_eq!(failure.failure_class, class, "{source}");
        }
    }

    #[test]
    fn persona_lists_refuse_mandatory_downgrades_and_explicit_flow_removal() {
        let base = parse_layer(
            CatalogTier::Registry,
            concat!(
                "capabilities: [{capability: code.read/v1, need: mandatory}]\n",
                "skills: [{skill: rust, need: mandatory}]\n",
                "flows: [{package: board-tidy, version: 5, need: mandatory}]\n",
            ),
        )
        .unwrap();
        for source in [
            "capabilities: [{capability: code.read/v1, need: recommended}]",
            "skills: [{skill: rust, need: optional}]",
            "flows: [{package: board-tidy, version: 6, need: optional}]",
            "flows_remove: [board-tidy]",
        ] {
            let overlay = parse_layer(CatalogTier::Workspace, source).unwrap();
            let error = compose_catalog_manifest("mason", &[base.clone(), overlay]).unwrap_err();
            assert_eq!(
                error.failure_class,
                failure_class::PERSONA_LIST_MANDATORY_DOWNGRADE,
                "{source}"
            );
        }
    }

    #[test]
    fn flows_accept_inline_and_block_entries_at_catalog_load() {
        let inline = parse_layer(
            CatalogTier::Registry,
            "flows: [{package: dark-wake, version: 4}]\n",
        )
        .unwrap();
        let block = parse_layer(
            CatalogTier::Registry,
            "flows:\n  - package: dark-wake\n    version: 4\n",
        )
        .unwrap();
        assert_eq!(inline, block);
        assert_eq!(
            inline.flows.unwrap(),
            vec![PersonaFlowRef {
                package: "dark-wake".into(),
                version: 4,
                instance: None,
                need: None,
            }]
        );
    }

    #[test]
    fn flows_refuse_unknown_entry_fields_at_catalog_load() {
        for field in ["extra", "winning_tier"] {
            assert_refused(
                &format!("flows: [{{package: dark-wake, version: 4, {field}: project}}]\n"),
                field,
                failure_class::UNKNOWN_KEY,
            );
        }
        assert_refused(
            "flows_removed: []\n",
            "flows_removed",
            failure_class::UNKNOWN_KEY,
        );
    }

    #[test]
    fn flows_refuse_duplicate_packages_within_one_layer() {
        let failure = parse_layer(
            CatalogTier::Registry,
            "flows: [{package: dark-wake, version: 4}, {package: dark-wake, version: 5}]\n",
        )
        .unwrap_err();
        assert_eq!(failure.failure_class, failure_class::PERSONA_LIST_DUPLICATE);
    }

    #[test]
    fn flows_refuse_zero_and_noninteger_versions() {
        for version in [
            "0",
            "-1",
            "1.5",
            "\"4\"",
            "true",
            "01",
            "18446744073709551616",
        ] {
            assert_refused(
                &format!("flows: [{{package: dark-wake, version: {version}}}]\n"),
                "flows.version",
                failure_class::PERSONA_MANIFEST_FLOWS_INVALID,
            );
        }
    }

    #[test]
    fn flows_pin_package_id_byte_limits() {
        let accepted = "a".repeat(46);
        assert_eq!(
            parse_layer(
                CatalogTier::Registry,
                &format!("flows: [{{package: {accepted}, version: 1}}]\n")
            )
            .unwrap()
            .flows
            .unwrap()[0]
                .package,
            accepted
        );
        for package in ["a".repeat(47), "é".repeat(24), "\"\"".into()] {
            assert_refused(
                &format!("flows: [{{package: {package}, version: 1}}]\n"),
                "flows.package",
                failure_class::PERSONA_MANIFEST_FLOWS_INVALID,
            );
        }
    }

    #[test]
    fn flows_pin_exact_flow_id_alphabet_without_a_first_byte_rule() {
        for package in [
            "dark-wake",
            "ci_watch",
            "0",
            "_",
            "-",
            "-leading",
            "_leading",
            "9_package-",
        ] {
            assert_eq!(
                parse_layer(
                    CatalogTier::Registry,
                    &format!("flows: [{{package: \"{package}\", version: 1}}]\n")
                )
                .unwrap()
                .flows
                .unwrap()[0]
                    .package,
                package
            );
        }
        for package in [
            "Dark-wake",
            "dark.wake",
            "dark/wake",
            "dark wake",
            "$self",
            "é",
            "../wake",
        ] {
            assert_refused(
                &format!("flows: [{{package: \"{package}\", version: 1}}]\n"),
                "flows.package",
                failure_class::PERSONA_MANIFEST_FLOWS_INVALID,
            );
        }
    }

    #[test]
    fn flows_refuse_reserved_instance_id_suffix() {
        for package in ["dark-wake_0123456789abcdef", "_0123456789abcdef"] {
            assert_refused(
                &format!("flows: [{{package: {package}, version: 1}}]\n"),
                "flows.package",
                failure_class::PERSONA_MANIFEST_FLOWS_INVALID,
            );
        }
        for package in [
            "dark-wake_0123456789abcde",
            "dark-wake_0123456789abcdef0",
            "dark-wake_0123456789abcdeg",
        ] {
            assert!(parse_layer(
                CatalogTier::Registry,
                &format!("flows: [{{package: {package}, version: 1}}]\n")
            )
            .is_ok());
        }
    }

    #[test]
    fn flows_refuse_wrong_shapes_and_missing_fields() {
        for (source, field) in [
            ("flows: dark-wake\n", "flows"),
            ("flows: [dark-wake]\n", "flows entry"),
            ("flows: [{version: 4}]\n", "flows.package"),
            ("flows: [{package: dark-wake}]\n", "flows.version"),
            ("flows: [{package: [], version: 4}]\n", "flows.package"),
            (
                "flows: [{package: dark-wake, version: []}]\n",
                "flows.version",
            ),
        ] {
            assert_refused(source, field, failure_class::PERSONA_MANIFEST_FLOWS_INVALID);
        }
    }

    #[test]
    fn flows_inline_grammar_stays_balanced_and_rejects_duplicate_keys() {
        for source in [
            "flows: [{package: dark-wake, version: 4]]\n",
            "flows: [{package: dark-wake, version: 4]\n",
            "flows: [{package: dark-wake, version: 4},]\n",
            "flows: [{package: \"dark-wake, version: 4}]\n",
            "flows: [[[[[[[[[[{package: dark-wake, version: 4}]]]]]]]]]]\n",
        ] {
            assert!(
                parse_layer(CatalogTier::Registry, source).is_err(),
                "{source}"
            );
        }
        assert_refused(
            "flows: [{package: dark-wake, version: 4, version: 5}]\n",
            "version",
            failure_class::DUPLICATE_KEY,
        );
        assert_refused(
            "flows: [{package: *id, version: 4}]\n",
            "*id",
            failure_class::YAML_ALIAS,
        );
    }

    #[test]
    fn flows_inline_mapping_support_does_not_widen_other_manifest_fields() {
        let error = parse_layer(
            CatalogTier::Registry,
            "requires: [{kind: os, value: linux}]\n",
        )
        .unwrap_err();
        assert_eq!(error.failure_class, failure_class::FRONTMATTER_MALFORMED);
        assert_eq!(error.message, "nested flow collections are not allowed");
    }

    #[test]
    fn flows_remove_validates_package_ids_and_closed_list_shape() {
        for source in [
            "flows_remove: dark-wake\n",
            "flows_remove: [{package: dark-wake}]\n",
            "flows_remove: [dark-wake, dark-wake]\n",
            "flows_remove: [../wake]\n",
            "flows_remove: [dark-wake_0123456789abcdef]\n",
        ] {
            assert_refused(
                source,
                "flows_remove",
                failure_class::PERSONA_MANIFEST_FLOWS_INVALID,
            );
        }
        assert_refused(
            &format!("flows_remove: [{}]\n", "a".repeat(47)),
            "flows_remove",
            failure_class::PERSONA_MANIFEST_FLOWS_INVALID,
        );
    }

    #[test]
    fn flows_inherit_merge_remove_and_readd_with_winning_tiers() {
        let base = parse_layer(
            CatalogTier::Registry,
            "flows: [{package: dark-wake, version: 4}, {package: ci-watch, version: 1}]\n",
        )
        .unwrap();
        let omitted = parse_layer(CatalogTier::Global, "release: \"1.0.0\"\n").unwrap();
        assert!(omitted.flows.is_none());
        let empty = parse_layer(CatalogTier::Workspace, "flows: []\n").unwrap();
        assert_eq!(empty.flows, Some(vec![]));
        let inherited =
            compose_catalog_manifest("mason", &[base.clone(), omitted.clone(), empty.clone()])
                .unwrap();
        assert_eq!(
            inherited.flows,
            vec![
                CatalogFlowRef {
                    package: "ci-watch".into(),
                    version: 1,
                    winning_tier: CatalogTier::Registry,
                    instance: None,
                    need: PersonaNeed::Mandatory,
                },
                CatalogFlowRef {
                    package: "dark-wake".into(),
                    version: 4,
                    winning_tier: CatalogTier::Registry,
                    instance: None,
                    need: PersonaNeed::Mandatory,
                },
            ]
        );
        let remove = parse_layer(CatalogTier::Project, "flows_remove: [dark-wake, never-inherited]\nflows: [{package: ci-watch, version: 2}]\n").unwrap();
        let removed =
            compose_catalog_manifest("mason", &[base.clone(), omitted, empty, remove.clone()])
                .unwrap();
        assert_eq!(
            removed.flows,
            vec![CatalogFlowRef {
                package: "ci-watch".into(),
                version: 2,
                winning_tier: CatalogTier::Project,
                instance: None,
                need: PersonaNeed::Mandatory,
            }]
        );
        let readd = parse_layer(
            CatalogTier::Agent,
            "flows: [{package: dark-wake, version: 5}]\n",
        )
        .unwrap();
        let composed = compose_catalog_manifest("mason", &[base, remove, readd]).unwrap();
        assert_eq!(
            composed.flows,
            vec![
                CatalogFlowRef {
                    package: "ci-watch".into(),
                    version: 2,
                    winning_tier: CatalogTier::Project,
                    instance: None,
                    need: PersonaNeed::Mandatory,
                },
                CatalogFlowRef {
                    package: "dark-wake".into(),
                    version: 5,
                    winning_tier: CatalogTier::Agent,
                    instance: None,
                    need: PersonaNeed::Mandatory,
                },
            ]
        );
        assert_eq!(
            composed.canonical_value()["flows"],
            serde_json::json!([
                {"package": "ci-watch", "version": 2, "winning_tier": "project"},
                {"package": "dark-wake", "version": 5, "winning_tier": "agent"},
            ])
        );
    }

    #[test]
    fn flows_remove_then_add_in_same_layer_and_canonical_order_are_deterministic() {
        let base = parse_layer(
            CatalogTier::Registry,
            "flows: [{package: dark-wake, version: 4}]\n",
        )
        .unwrap();
        let project = parse_layer(CatalogTier::Project, "flows_remove: [dark-wake]\nflows: [{package: dark-wake, version: 5}, {package: ci-watch, version: 2}]\n").unwrap();
        let reversed = parse_layer(CatalogTier::Project, "flows: [{package: ci-watch, version: 2}, {package: dark-wake, version: 5}]\nflows_remove: [dark-wake]\n").unwrap();
        let composed = compose_catalog_manifest("mason", &[base.clone(), project]).unwrap();
        assert_eq!(composed.flows.len(), 2);
        assert_eq!(
            composed.flows[1],
            CatalogFlowRef {
                package: "dark-wake".into(),
                version: 5,
                winning_tier: CatalogTier::Project,
                instance: None,
                need: PersonaNeed::Mandatory,
            }
        );
        assert_eq!(
            composed.canonical_json(),
            compose_catalog_manifest("mason", &[base, reversed])
                .unwrap()
                .canonical_json()
        );
    }

    #[test]
    fn personas_without_flows_keep_their_canonical_manifest() {
        let base = parse_layer(CatalogTier::Registry, "").unwrap();
        let original = compose_catalog_manifest("mason", &[base.clone()]).unwrap();
        assert!(original.flows.is_empty());
        assert!(original.canonical_value().get("flows").is_none());
        let empty = parse_layer(CatalogTier::Project, "flows: []\nflows_remove: []\n").unwrap();
        assert_eq!(
            original.canonical_json(),
            compose_catalog_manifest("mason", &[base, empty])
                .unwrap()
                .canonical_json()
        );
    }
}
