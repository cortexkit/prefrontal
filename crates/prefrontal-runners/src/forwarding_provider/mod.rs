//! Core's `tool-provider/v1` catalog and tool route.
//!
//! Web and code search relay to Plexus.
//! Checkout-bound history executes locally; file-reading tools belong to other providers.
//! The role ops (`role.describe`, `tool.catalog`) and tool calls are named
//! requests on core's tool route. Calls validate `call_key` and `schema_pin`
//! before execution; local reader tools use the checkout root bound to the route.
//!
//! The argument schemas of the relayed `web_search` and `code_search` are the
//! ones Plexus advertises.
//!
//! `system_text` (a head's persona text, a worker's role text) is served on
//! the same `tool.catalog`, behind the scope gate in [`system_text`].
//!
//! Every onward call takes durable custody with a `pf:` key and the incoming
//! carrier's key as attribution. Scope end withdraws core's open relay records.

pub mod reader_tools;
mod render_cache;
mod reply;
#[cfg(test)]
mod schema_portability_tests;
mod shipped_pins;
pub use render_cache::CatalogRenderCache;
pub use reply::response_value;
mod runner_head_catalog;
pub mod runner_head_relays;
pub mod system_text;
pub mod tool_display;

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use crate::tool_provider_errors as errors;
use cortexkit_role_tool_provider::call::SchemaPin;
use cortexkit_role_tool_provider::catalog::{
    composition_digest, schema_digest, CatalogAnswer, CatalogRequest, CatalogTool, Reply,
};
use cortexkit_role_tool_provider::describe::{Major, RoleDescribe};
use cortexkit_role_tool_provider::{call::VersionedSchemaPin, catalog::ToolVersion};
use cortexkit_role_tool_provider::{ops, PROVIDES};
use serde_json::{json, Map, Value};
use subc_protocol::ErrorBody;

use crate::web_search_relay::{WebSearchRelayError, PLEXUS_MODULE_ID, WEB_SEARCH_TOOL_NAME};

/// Explicit compatibility catalog for consumers still fetching core's relays.
pub const PRESET_HEAD: &str = "head";
/// Repository history is opt-in; file reading belongs to a separate provider.
pub const PRESET_READER: &str = "reader";
pub const PRESET_SIDEKICK: &str = "sidekick";
/// A worker's catalog: forwarding tools plus parent questions, curated skills
/// and read-only sidekick research. Planned Broca workers get all their tools
/// from the catalog, not declarations on the send.
pub const PRESET_WORKER: &str = "worker";

/// The parent-ask tool's name and behaviour version.
pub const ASK_TOOL_NAME: &str = "ask";
/// `ask`'s capability tag, in core's namespace: no commons tag describes it.
pub const ASK_CAPABILITY: &str = prefrontal_core::module_name!(":parent.ask/v1");
// `ASK_REPLY_MAX_MS` sets `ask.reply.max_ms` to 120,000 ms (120 s),
// exactly Broca's 120 s dispatch floor, so it changes no dispatch deadline
// today. Core waits at most 110 s for the parent (`TOOL_WAIT_LIMIT`),
// leaving 10 s to return the terminal response.
const ASK_REPLY_MAX_MS: u64 = 120_000;

/// `ask` as a catalog tool, from the same declaration a planless worker send
/// carries, so the two never drift apart.
pub fn ask_catalog_tool() -> CatalogTool {
    let declaration = crate::llm_runner_consumer::ask_tool_declaration();
    let schema = declaration["input_schema"].clone();
    let digest = schema_digest(&schema).expect("the ask schema is flat and canonicalizes");
    let tool = CatalogTool::new(ASK_TOOL_NAME, &digest, TOOL_SEMANTICS, schema)
        // The worker tool only asks its parent session a question; it has no read action.
        .with_version(ToolVersion::new(1, 0, 0))
        .with_capabilities(vec![ASK_CAPABILITY.to_string()])
        .with_reply(Reply::new(ASK_REPLY_MAX_MS));
    match declaration["description"].as_str() {
        Some(description) => tool.with_description(description),
        None => tool,
    }
}

/// `sidekick` as a catalog tool, for heads and workers alike. It declares the
/// same reply bound as `ask`: core replies `pending` before that bound when
/// the answer takes longer (`sidekick_tool::FOREGROUND_WAIT`).
pub fn sidekick_catalog_tool() -> CatalogTool {
    let declaration = crate::worker_tools::sidekick_declaration();
    let schema = declaration["input_schema"].clone();
    let digest = schema_digest(&schema).expect("the sidekick schema is flat and canonicalizes");
    CatalogTool::new("sidekick", &digest, TOOL_SEMANTICS, schema)
        .with_version(owned_version("sidekick"))
        .with_capabilities(vec![crate::worker_tools::SIDEKICK_CAPABILITY.to_string()])
        .with_reply(Reply::new(crate::sidekick::SIDEKICK_REPLY_MAX_MS))
        .with_description(
            declaration["description"]
                .as_str()
                .expect("sidekick description"),
        )
}

/// `review` as a catalog tool, for heads only: notes the user pinned to a
/// file or a diff, served by core (see `crate::reviews::tool`).
pub fn review_catalog_tool() -> CatalogTool {
    let schema = crate::reviews::tool::input_schema();
    let digest = schema_digest(&schema).expect("the review schema canonicalizes");
    CatalogTool::new(
        crate::reviews::tool::TOOL_NAME,
        &digest,
        TOOL_SEMANTICS,
        schema,
    )
    .with_version(owned_version(crate::reviews::tool::TOOL_NAME))
    .with_capabilities(vec![crate::reviews::REVIEW_CAPABILITY.to_string()])
    .with_description(crate::reviews::text::TOOL_DESCRIPTION)
}

/// The behaviour version of every forwarding tool. Bump a tool's value when
/// what a call does changes while its schema does not.
pub const TOOL_SEMANTICS: u64 = 1;

/// The declared version of each prefrontal-owned tool. An agent's session keeps
/// the tool definition it was given until a step that discards cached history
/// or the operator applies the plan. A call pinned to an older major is refused
/// with `tool_major_changed`. So bump
/// the minor for an addition or a removal (a removed action, argument or enum
/// value is refused by the normal argument check). Bump the major only when an
/// older call can't be served safely: a renamed argument, a newly required one,
/// or a changed type or meaning.
pub fn owned_version(name: &str) -> ToolVersion {
    match name {
        ASK_TOOL_NAME => ToolVersion::new(1, 6, 0),
        "athena" => ToolVersion::new(1, 2, 0),
        "board" => ToolVersion::new(1, 3, 0),
        "hire" => ToolVersion::new(3, 0, 1),
        crate::inbox::tools::INBOX => ToolVersion::new(1, 2, 0),
        "knowhow" | "meeting_wait" | "review" => ToolVersion::new(1, 1, 0),
        "meeting" => ToolVersion::new(2, 0, 0),
        "peer_inbox" => ToolVersion::new(1, 1, 0),
        "peer_send" => ToolVersion::new(1, 1, 2),
        "room" => ToolVersion::new(2, 3, 0),
        "room_wait" => ToolVersion::new(1, 2, 0),
        "work" => ToolVersion::new(1, 4, 1),
        "workspace" => ToolVersion::new(1, 0, 1),
        _ => ToolVersion::new(1, 0, 0),
    }
}

pub fn emit_section_catalog_tool() -> CatalogTool {
    let declaration = crate::persona::role::contract::spec::emit_section_tool_declaration();
    crate::sidekick_lane_plan::catalog_tool(&declaration, &[])
        .expect("the built-in emit_section declaration is a valid catalog tool")
        .with_version(owned_version("emit_section"))
}

pub fn shipped_version(declaration: &Value) -> Option<ToolVersion> {
    let tool = crate::sidekick_lane_plan::catalog_tool(declaration, &[]).ok()?;
    let version = owned_version(&tool.name);
    let pin = tool.with_version(version).schema_pin().encode().ok()?;
    shipped_pins::contains_version(&pin, version).then_some(version)
}

/// One tool core serves, either locally or through a relay.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ForwardingTool {
    WebSearch,
    GitHistory,
    ReadJson,
    /// Captured comment and prose changes for sidekick comment review. Core
    /// serves it only to a sidekick lead or review session it opened:
    /// each call runs on that session's own capture state.
    ChangedText,
}

impl ForwardingTool {
    /// Every core tool, in catalog order.
    pub const ALL: [Self; 4] = [
        Self::WebSearch,
        Self::GitHistory,
        Self::ReadJson,
        Self::ChangedText,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Self::WebSearch => WEB_SEARCH_TOOL_NAME,
            Self::GitHistory => "git_history",
            Self::ReadJson => "read_json",
            Self::ChangedText => crate::changed_text::TOOL_NAME,
        }
    }

    fn in_preset(self, preset: &str) -> bool {
        let reader = matches!(self, Self::GitHistory | Self::ReadJson | Self::ChangedText);
        preset == PRESET_READER && reader
    }

    pub fn from_name(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|tool| tool.name() == name)
    }

    /// The tool's primary capability: a generic activity when commons defines
    /// one, otherwise the owning provider's contract.
    pub fn capability(self) -> &'static str {
        match self {
            // The current tool-provider contract crate rejects web.search/v1;
            // its generic-tag release also needs the SUBC protocol 0.31 upgrade.
            // Keep this retiring relay's advertised tag and catalog hashes stable.
            // Reader/worker grants use generic public-search tags independently.
            Self::WebSearch => "plexus:web.search/v1",
            Self::GitHistory => "git.history/v1",
            Self::ReadJson => prefrontal_core::module_name!(":json.read/v1"),
            Self::ChangedText => prefrontal_core::module_name!(":changed_text/v1"),
        }
    }

    /// Advertise provider-specific contracts beside the primary capability.
    pub fn capabilities(self) -> Vec<&'static str> {
        let mut tags = vec![self.capability()];
        match self {
            // Core's own spelling stays beside the generic tag for callers
            // that rely on this reader's argument and output shape.
            Self::GitHistory => tags.push(prefrontal_core::module_name!(":git_history/v1")),
            _ => {}
        }
        tags.sort_unstable();
        tags
    }

    pub fn is_local(self) -> bool {
        matches!(self, Self::GitHistory | Self::ReadJson | Self::ChangedText)
    }

    pub(crate) fn relay_provider(self) -> Option<&'static str> {
        (self == Self::WebSearch).then_some(PLEXUS_MODULE_ID)
    }
}

/// Description of the sidekick reader's budgeted web search tool.
pub const WEB_SEARCH_DESCRIPTION: &str = "Search the public web. Returns numbered results with title, url, the published date when known, and a short excerpt. Use include_domains to restrict to sites (bare hostnames such as example.com) and recency to limit results to recently published pages.";

/// The reader's search schema omits `agent_assertion`: Core forwards no token
/// because the daemon's route stamp identifies the caller to Plexus.
pub fn web_search_input_schema() -> Value {
    json!({
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "additionalProperties": false,
        "properties": {
            "include_domains": {
                "description": "Only return results from these sites, as bare hostnames (example.com, not https://example.com/).",
                "items": { "type": "string" },
                "maxItems": 20,
                "type": "array"
            },
            "max_results": {
                "description": "How many results to return (default 8).",
                "maximum": 20,
                "minimum": 1,
                "type": "integer"
            },
            "query": {
                "description": "What to search for.",
                "maxLength": 500,
                "minLength": 1,
                "type": "string"
            },
            "recency": {
                "description": "Only return pages published within this period.",
                "enum": ["day", "week", "month", "year"],
                "type": "string"
            }
        },
        "required": ["query"],
        "type": "object"
    })
}

/// One tool as core serves it right now.
#[derive(Debug, Clone, PartialEq)]
pub struct ServedTool {
    pub call_yield: bool,
    pub tool: ForwardingTool,
    pub description: Option<String>,
    pub input_schema: Value,
    pub schema_digest: String,
}
prefrontal_core::held_bytes!(ServedTool {
    description,
    input_schema,
    schema_digest
});

impl ServedTool {
    fn new(tool: ForwardingTool, description: Option<String>, input_schema: Value) -> Option<Self> {
        match schema_digest(&input_schema) {
            Ok(schema_digest) => Some(Self {
                call_yield: false,
                tool,
                description,
                input_schema,
                schema_digest,
            }),
            Err(error) => {
                eprintln!(
                    "[forwarding-provider] {} is not served: {error}",
                    tool.name()
                );
                None
            }
        }
    }

    pub fn catalog_tool(&self) -> CatalogTool {
        let mut tool = CatalogTool::new(
            self.tool.name(),
            &self.schema_digest,
            TOOL_SEMANTICS,
            self.input_schema.clone(),
        )
        .with_capabilities(
            self.tool
                .capabilities()
                .into_iter()
                .map(str::to_string)
                .collect(),
        );
        if self.tool.is_local() {
            tool = tool.with_version(owned_version(self.tool.name()));
        }
        if self.call_yield {
            tool.capabilities
                .push(cortexkit_role_tool_provider::CALL_YIELD_TOOL_TAG.into());
        }
        if self.tool == ForwardingTool::WebSearch {
            tool = tool.with_result_format(
                cortexkit_role_tool_provider::result::ResultFormat::ToolResultV1,
            );
        }
        match &self.description {
            Some(description) => tool.with_description(description),
            None => tool,
        }
    }
}

pub fn worker_catalog_tool(name: &str) -> Option<CatalogTool> {
    match name {
        ASK_TOOL_NAME => return Some(ask_catalog_tool()),
        "sidekick" => return Some(sidekick_catalog_tool()),
        _ => {}
    }
    let declaration = crate::worker_tools::declarations()
        .into_iter()
        .find(|declaration| declaration["name"] == name)?;
    Some(other_worker_catalog_tool(name, &declaration))
}

pub fn local_catalog_tool(name: &str) -> Option<CatalogTool> {
    static LOCAL: std::sync::LazyLock<ServedTools> =
        std::sync::LazyLock::new(|| ServedTools::from_catalog_modules(&[]));
    let tool = ForwardingTool::from_name(name).filter(|tool| tool.is_local())?;
    LOCAL.get(tool).map(ServedTool::catalog_tool)
}

fn other_worker_catalog_tool(name: &str, declaration: &Value) -> CatalogTool {
    let schema = declaration["input_schema"].clone();
    let digest = schema_digest(&schema).expect("worker schemas canonicalize");
    CatalogTool::new(name, &digest, TOOL_SEMANTICS, schema)
        .with_version(owned_version(name))
        .with_capabilities(vec![crate::worker_tools::capability(name).into()])
        .with_description(
            declaration["description"]
                .as_str()
                .expect("worker description"),
        )
}

/// The tools available across both presets under the current host facts.
#[derive(Debug, Clone, PartialEq)]
pub struct ServedTools {
    tools: Vec<ServedTool>,
    runner_head_config: Value,
    runner_head_remote_tools: bool,
    #[cfg(test)]
    pub test_runner_head_tool: Option<CatalogTool>,
}
prefrontal_core::held_bytes!(ServedTools {
    tools,
    runner_head_config
});

impl ServedTools {
    /// Keep the web search schema for sidekick calls and the local reader tools.
    pub fn from_catalog_modules(modules: &[Value]) -> Self {
        let mut tools = Vec::new();
        tools.extend(
            ServedTool::new(
                ForwardingTool::WebSearch,
                Some(WEB_SEARCH_DESCRIPTION.to_string()),
                web_search_input_schema(),
            )
            .map(|mut tool| {
                tool.call_yield = plexus_call_yield(modules);
                tool
            }),
        );
        for name in reader_tools::NAMES {
            let descriptor = reader_tools::descriptor(name);
            tools.extend(ServedTool::new(
                ForwardingTool::from_name(name).unwrap(),
                descriptor["description"].as_str().map(str::to_owned),
                descriptor["schema"].clone(),
            ));
        }
        tools.extend(ServedTool::new(
            ForwardingTool::ChangedText,
            Some(crate::changed_text::tool_description().to_string()),
            crate::changed_text::tool_schema(),
        ));
        Self {
            tools,
            runner_head_config: Value::Null,
            runner_head_remote_tools: false,
            #[cfg(test)]
            test_runner_head_tool: None,
        }
    }

    /// Use the head's merged project config, never request-supplied catalog params.
    pub fn with_runner_head_config(mut self, config: Value) -> Self {
        self.runner_head_config = config;
        self
    }

    pub fn runner_head_config(&self) -> &Value {
        &self.runner_head_config
    }

    pub fn with_runner_head_remote_tools(mut self, enabled: bool) -> Self {
        self.runner_head_remote_tools = enabled;
        self
    }

    pub fn allows_runner_head_remote_tools(&self) -> bool {
        self.runner_head_remote_tools
    }

    pub fn tools(&self) -> &[ServedTool] {
        &self.tools
    }

    pub fn get(&self, tool: ForwardingTool) -> Option<&ServedTool> {
        self.tools.iter().find(|served| served.tool == tool)
    }

    /// The catalog `generation`: a digest of every tool core serves under
    /// the current host facts, before any request's `exclude`. It changes
    /// whenever one of them changes, including its description.
    pub fn generation(&self) -> String {
        let tools: Vec<CatalogTool> = self.tools.iter().map(ServedTool::catalog_tool).collect();
        digest_of(&json!({ "tools": tools }))
    }
}

fn plexus_call_yield(modules: &[Value]) -> bool {
    modules.iter().any(|module| {
        module["module_id"] == PLEXUS_MODULE_ID
            && module["capabilities"]["provides"]
                .as_array()
                .is_some_and(|caps| caps.iter().any(|cap| cap == "call-yield/v1"))
    })
}

fn digest_of(value: &Value) -> String {
    prefrontal_core::rfc8785::canonical_digest(value)
        .expect("a catalog built from decoded JSON canonicalizes")
}

/// Discovery for both catalog presets. The contract describes the shared role,
/// not a selected preset; catalog requests choose forwarding or reader tools.
/// This answer depends only on the build, not on the route or selected preset.
pub fn role_describe() -> Value {
    let mut role_ops = vec![
        ops::ROLE_DESCRIBE.to_string(),
        ops::TOOL_CATALOG.to_string(),
        "tool.yield".into(),
        "tool.stop_session".into(),
        "late_results".into(),
        "late_results.ack".into(),
    ];
    let mut capabilities = vec![
        "call-modes/v1".into(),
        "call-yield/v1".into(),
        "stop-session/v1".into(),
    ];
    if tool_display::SERVE_TOOL_VIEWS {
        role_ops.push("tool.views".into());
        capabilities.push("tool-views/v1".into());
    }
    let description = RoleDescribe::new(
        vec![Major {
            version: PROVIDES.to_string(),
            ops: role_ops,
            stability: "alpha".to_string(),
        }],
        env!("CARGO_PKG_VERSION"),
    )
    .with_capabilities(capabilities);
    serde_json::to_value(description).expect("role.describe serializes")
}

/// Only negotiated worker routes may receive held results or advertise their feed.
pub fn held_worker_catalog(mut answer: Value, digest_only: bool) -> Value {
    answer["capabilities"]["late_results"] = json!(true);
    if let Some(tools) = answer["tools"].as_array_mut() {
        for tool in tools {
            if tool["name"] == ASK_TOOL_NAME {
                tool["result_format"] = json!("tool-result/v1");
            }
        }
    }
    finish_scoped_catalog(answer, digest_only)
}

const MODULE_SIDEKICK_SYSTEM_TEXT: &str = r#"## Sidekick
`sidekick` hands read-only questions to a cheap, fast reader on a fresh context. Use it to find where something lives in this project, what one file, function or document says, or which files name something, instead of reading files one by one yourself. It reads this session's checkout; set `root` only to read a different registered checkout. It cannot edit or run commands, and it doesn't judge: it reports what the source says, with citations, and doesn't decide whether something is right, a bug, or worth keeping. That judgment stays with you.

One call holds up to six tasks that run in parallel, and each task is one kind:
- `explore`: a question, answered with file and line citations.
- `map`: the code excerpts about one area that you need for your next step.
- `review`: reads the comments and prose in a git change as a newcomer would, and reports where they lose the thread.

Give each task one clear question, and name the files or terms you already know. The call returns when all its answers are in."#;

pub const SIDEKICK_DEFAULT_ROOT_FIELD: &str = "params.default_root";

/// Attested module sessions use a kept-alive call instead of the foreground hand-back.
/// The route checks the returned root against the project ID on the session scope before publishing the answer.
pub fn module_sidekick_catalog(arguments: &Value) -> Result<(Value, Option<PathBuf>), ErrorBody> {
    let request: CatalogRequest = serde_json::from_value(arguments.clone()).map_err(|_| {
        errors::invalid_request(
            "arguments",
            "A module session's catalog request may name only the `sidekick` preset, or none.",
        )
    })?;
    let default_root = request
        .params
        .get("default_root")
        .map(|value| {
            if request.preset.as_deref() != Some(PRESET_SIDEKICK) {
                return Err(errors::invalid_request(
                    SIDEKICK_DEFAULT_ROOT_FIELD,
                    "params.default_root applies only to the `sidekick` preset.",
                ));
            }
            value
                .as_str()
                .map(Path::new)
                .filter(|path| path.is_absolute())
                .map(Path::to_path_buf)
                .ok_or_else(|| {
                    errors::invalid_request(
                        SIDEKICK_DEFAULT_ROOT_FIELD,
                        "params.default_root must be the absolute path of a registered checkout.",
                    )
                })
        })
        .transpose()?;
    let mut adapted = arguments.clone();
    adapted["preset"] = json!(PRESET_SIDEKICK);
    adapted["digest_only"] = json!(false);
    adapted
        .as_object_mut()
        .expect("catalog request")
        .remove("system_text");
    if let Some(params) = adapted.get_mut("params").and_then(Value::as_object_mut) {
        params.remove("default_root");
    }
    let mut answer = answer_catalog_offering(
        &adapted,
        &ServedTools::from_catalog_modules(&[]),
        None,
        false,
    )
    .map_err(|_| {
        errors::invalid_request(
            "arguments",
            "A module session's catalog request may name only the `sidekick` preset, or none.",
        )
    })?;
    if request.preset.is_none() {
        answer["presets"] = json!([PRESET_SIDEKICK]);
    }
    if let Some(tools) = answer["tools"].as_array_mut() {
        if let Some(tool) = tools.iter_mut().find(|tool| tool["name"] == "sidekick") {
            tool.as_object_mut().expect("tool object").remove("reply");
        }
    }
    if request.system_text.is_some() {
        // The contract requires both digests on every system-text answer. This
        // text is fixed, so its preflight digest is the text's own digest too.
        let digest =
            cortexkit_role_tool_provider::catalog::system_text_digest(MODULE_SIDEKICK_SYSTEM_TEXT);
        answer["system_text"] = serde_json::to_value(
            cortexkit_role_tool_provider::catalog::SystemTextAnswer::new(digest.clone(), digest)
                .with_text(MODULE_SIDEKICK_SYSTEM_TEXT)
                .with_tool_names(["sidekick"]),
        )
        .expect("system text answer serializes");
    }
    Ok((
        finish_scoped_catalog(answer, request.digest_only == Some(true)),
        default_root,
    ))
}

fn finish_scoped_catalog(mut answer: Value, digest_only: bool) -> Value {
    let mut content = answer.clone();
    content
        .as_object_mut()
        .expect("catalog object")
        .remove("catalog_digest");
    content
        .as_object_mut()
        .expect("catalog object")
        .remove("generation");
    answer["catalog_digest"] = json!(digest_of(&content));
    if digest_only {
        json!({"generation":answer["generation"],"catalog_digest":answer["catalog_digest"]})
    } else {
        answer
    }
}

/// The shared params vocabulary's values core accepts. Each has no effect on
/// what is served: core has one description per tool, and its tools act the
/// same under either behavior.
const BEHAVIOR_VALUES: &[&str] = &["autonomous", "interactive"];
const TOOL_DESCS_VALUES: &[&str] = &["concise", "full"];
/// Every tool provider serves `scope: all`. Core does not sort its forwarding
/// tools into read and write, so it refuses `read` and `readwrite` rather than
/// guess which tools they would leave.
const SCOPE_VALUES: &[&str] = &["all"];

fn params_field(key: &str) -> String {
    format!("params.{key}")
}

fn check_vocabulary(key: &str, value: &Value, allowed: &[&str]) -> Result<(), ErrorBody> {
    match value.as_str() {
        Some(text) if allowed.contains(&text) => Ok(()),
        _ => Err(errors::invalid_request(
            &params_field(key),
            format!(
                "prefrontal does not serve {key} {value}; it serves {}",
                allowed.join(", ")
            ),
        )),
    }
}

/// The tools a request's `exclude` param removes. Older plans can still exclude
/// `code_search`; it is never listed by core now.
fn excluded_tools(value: &Value) -> Result<BTreeSet<ForwardingTool>, ErrorBody> {
    let field = params_field("exclude");
    let Some(names) = value.as_array() else {
        return Err(errors::invalid_request(
            &field,
            "exclude must be an array of tool names",
        ));
    };
    names
        .iter()
        .filter(|name| *name != "code_search")
        .map(|name| {
            name.as_str()
                .and_then(ForwardingTool::from_name)
                .ok_or_else(|| {
                    errors::invalid_request(
                        &field,
                        format!("prefrontal serves no tool named {name}"),
                    )
                })
        })
        .collect()
}

/// Check the plan item's params and return the tools it excludes.
fn check_params(params: &Map<String, Value>) -> Result<BTreeSet<ForwardingTool>, ErrorBody> {
    let mut excluded = BTreeSet::new();
    for (key, value) in params {
        match key.as_str() {
            "exclude" => excluded = excluded_tools(value)?,
            "behavior" => check_vocabulary(key, value, BEHAVIOR_VALUES)?,
            "tool_descs" => check_vocabulary(key, value, TOOL_DESCS_VALUES)?,
            "scope" => check_vocabulary(key, value, SCOPE_VALUES)?,
            other => {
                return Err(errors::invalid_request(
                    &params_field(other),
                    format!("prefrontal has no param {other}"),
                ))
            }
        }
    }
    Ok(excluded)
}

/// Answer one `tool.catalog` request from its `arguments` and the tools core
/// serves right now, for a caller with no route to serve `system_text` on.
/// A request asking for `system_text` is refused naming it.
pub fn answer_catalog(arguments: &Value, served: &ServedTools) -> Result<Value, ErrorBody> {
    answer_catalog_with_text(arguments, served, None)
}

/// Answer one `tool.catalog` request. The answer is a pure function of the
/// arguments, the tools core serves now and, when `system_text` is asked
/// for, the text the gate in [`system_text::authorize`] lets this route have.
///
/// `catalog_digest` is the digest of the answer's content: the preset in
/// effect, the tools after `exclude`, the composition's digest when the
/// request carried one, and the whole `system_text` answer when one was
/// asked for, so a change to the text alone moves it. A `digest_only`
/// request computes the same value and answers only
/// `{generation, catalog_digest}`.
///
/// With no tool preset, list core-owned tools: the classic `sidekick` and
/// `review`, which programs may also call, and the head tools served only to
/// programs, marked `modes: ["codemode"]` so no direct tool list offers them.
/// Text-only fetches list none.
/// Forwarded tools belong to their providers; re-exporting them by default
/// would make generic discovery mistake core for a second owner. Explicit
/// compatibility presets retain their bytes while their consumers migrate.
pub fn answer_catalog_with_text(
    arguments: &Value,
    served: &ServedTools,
    text: Option<&system_text::TextFetch<'_>>,
) -> Result<Value, ErrorBody> {
    answer_catalog_offering(arguments, served, text, true)
}

/// [`answer_catalog_with_text`] for a caller that may or may not receive the
/// runner-head preset. A preset-less answer lists only presets the caller can
/// then fetch, so a caller that isn't a head's runner doesn't see
/// `runner_head` listed.
pub fn answer_catalog_offering(
    arguments: &Value,
    served: &ServedTools,
    text: Option<&system_text::TextFetch<'_>>,
    offer_runner_head: bool,
) -> Result<Value, ErrorBody> {
    answer_catalog_offering_cached(arguments, served, text, offer_runner_head, None)
}

/// What core answers when Basal, which runs programs, asks for the catalog on a
/// program's own scope: no preset, and no runner-head preset offered, because
/// Basal is not the head's runner.
pub fn answer_program_scope_catalog(served: &ServedTools) -> Result<Value, ErrorBody> {
    answer_catalog_offering(&json!({"params":{}}), served, None, false)
}

pub fn answer_catalog_offering_cached(
    arguments: &Value,
    served: &ServedTools,
    text: Option<&system_text::TextFetch<'_>>,
    offer_runner_head: bool,
    cache: Option<(&CatalogRenderCache, &Value)>,
) -> Result<Value, ErrorBody> {
    if !arguments.is_object() {
        return Err(errors::invalid_request(
            "arguments",
            "tool.catalog arguments must be an object",
        ));
    }
    let request: CatalogRequest = serde_json::from_value(arguments.clone()).map_err(|error| {
        errors::invalid_request("arguments", format!("tool.catalog arguments: {error}"))
    })?;
    // The tool-provider contract lets only providers of session-notices/v1 answer
    // `notice_templates`; every other provider must refuse the field by name, and
    // prefrontal isn't one, so it refuses rather than answering an empty list.
    if request.notice_templates.is_some() {
        return Err(errors::invalid_request(
            "notice_templates",
            "prefrontal has no notice templates: it doesn't provide session-notices/v1",
        ));
    }
    let text_only = request.preset.is_none();
    let preset = match request.preset.as_deref() {
        None | Some(PRESET_HEAD) => PRESET_HEAD,
        Some(PRESET_READER) => PRESET_READER,
        Some(PRESET_SIDEKICK) => PRESET_SIDEKICK,
        Some(PRESET_WORKER) => PRESET_WORKER,
        Some(crate::runner_head_tools::PRESET) => crate::runner_head_tools::PRESET,
        Some(other) => {
            return Err(errors::invalid_request(
                "preset",
                format!(
                    "prefrontal defines no preset {other:?}; its presets are {PRESET_HEAD:?}, {PRESET_WORKER:?}, {PRESET_READER:?}, {PRESET_SIDEKICK:?} and {:?}",
                    crate::runner_head_tools::PRESET
                ),
            ))
        }
    };
    // Core owns the worker and runner-head helpers independently of providers.
    let tool_preset = if preset == PRESET_WORKER || preset == crate::runner_head_tools::PRESET {
        PRESET_HEAD
    } else {
        preset
    };
    let mut params = request.params.clone();
    let snapshot = params.remove(runner_head_relays::PARAM);
    let message_tool = params.remove(crate::runner_head_tools::MESSAGE_TOOL_PARAM);
    if message_tool.as_ref().is_some_and(|tool| {
        preset != crate::runner_head_tools::PRESET || tool.as_str() != Some("say")
    }) {
        return Err(errors::invalid_request("params.message_tool", "message_tool is accepted only as \"say\", and only on the runner-head preset. Nothing was composed."));
    }
    let message_tool = message_tool.as_ref().and_then(Value::as_str);
    let message_tools_by_tag = match params.remove(crate::runner_head_tools::MESSAGE_TOOLS_BY_TAG_PARAM) {
        None => false,
        Some(Value::Bool(true)) if preset == crate::runner_head_tools::PRESET && message_tool.is_none() => true,
        Some(_) => return Err(errors::invalid_request(
            "params.message_tools_by_tag",
            "message_tools_by_tag is accepted only as true, only on the runner-head preset, and only without message_tool. Nothing was composed.",
        )),
    };
    let meetings = match params.remove(crate::runner_head_tools::MEETINGS_PARAM) {
        None => false,
        Some(Value::Bool(true)) if preset == crate::runner_head_tools::PRESET => true,
        Some(_) => {
            return Err(errors::invalid_request(
                "params.meetings",
                "meetings is accepted only as true, and only on the runner-head preset. Nothing was composed.",
            ))
        }
    };
    let omitted = params.remove(crate::runner_head_tools::OMIT_HEAD_TOOLS_PARAM);
    let omitted = match omitted.as_ref() {
        None => &[][..],
        Some(value) => value
            .as_array()
            .filter(|names| {
                preset == crate::runner_head_tools::PRESET
                    && names.iter().all(|name| {
                        name.as_str().is_some_and(|name| {
                            crate::runner_head_tools::TOOLS.contains(&name)
                                || crate::runner_head_tools::is_plexus_head_search(name)
                                || crate::runner_head_tools::is_cerebellum_head_tool(name)
                        })
                    })
            })
            .map(Vec::as_slice)
            .ok_or_else(|| {
                errors::invalid_request(
                    "params.omit_head_tools",
                    "expected only runner-head tool names on the runner-head preset",
                )
            })?,
    };
    if snapshot.is_some() && preset != crate::runner_head_tools::PRESET {
        return Err(errors::invalid_request(
            "params.relayed_tools",
            "relayed_tools is only defined for runner_head",
        ));
    }
    if let Some(snapshot) = snapshot {
        runner_head_relays::validate(&snapshot)?;
    }
    let excluded = check_params(&params)?;
    // Without a route to check, text is never served. The refusal names the
    // field so a caller can tell it apart from a malformed request.
    let text_request = match (&request.system_text, text) {
        (None, _) => None,
        (Some(_), None) => {
            return Err(errors::invalid_request(
                "system_text",
                "prefrontal serves system_text only on its tool route, under a scope it owns",
            ))
        }
        (Some(item), Some(fetch)) => Some((item, fetch, system_text::authorize(fetch, item)?)),
    };

    let resolved = text_request
        .as_ref()
        .map(|(_, fetch, subject)| {
            let composed = system_text::composed_tool_names(request.composition.as_ref());
            fetch.source.resolve(subject, &composed)
        })
        .transpose()?;
    let key = cache.map(|(_, capabilities)| render_cache::RenderKey {
        arguments: arguments.clone(),
        served: served.clone(),
        resolved: resolved.clone(),
        offer_runner_head,
        runner_capabilities: capabilities.clone(),
    });
    if let Some((cache, _)) = cache {
        if let Some(answer) = cache.get(key.as_ref().expect("cache key")) {
            return Ok(answer);
        }
    }

    #[cfg(test)]
    CATALOG_RENDERS.with(|count| count.set(count.get() + 1));

    let tools: Vec<CatalogTool> = if preset == PRESET_SIDEKICK {
        vec![sidekick_catalog_tool()]
    } else if text_only {
        // Generic head discovery asks with no preset and no text: it gets the
        // tools core itself owns. The program-only head tools are listed too,
        // marked codemode-only below, because Basal admits a program's call to
        // core only for a tool core's catalog serves in codemode. Every direct
        // tool list filters them out by that mode. A text-only fetch gets none.
        if request.system_text.is_none() {
            let mut tools = vec![sidekick_catalog_tool(), review_catalog_tool()];
            tools.extend(crate::inbox::tools::catalog_tools());
            tools.extend(crate::notify::catalog_tools());
            tools.push(crate::say::tool::catalog_tool());
            tools.extend(crate::codemode_head::catalog_tool(ASK_TOOL_NAME));
            tools.extend(crate::codemode_head::catalog_tools());
            tools
        } else {
            Vec::new()
        }
    } else if preset == PRESET_WORKER {
        crate::worker_tools::declarations()
            .into_iter()
            .map(|declaration| {
                let name = declaration["name"].as_str().expect("worker tool name");
                match name {
                    ASK_TOOL_NAME => ask_catalog_tool(),
                    "sidekick" => sidekick_catalog_tool(),
                    _ => other_worker_catalog_tool(name, &declaration),
                }
            })
            .collect()
    } else if preset == crate::runner_head_tools::PRESET {
        runner_head_catalog::render_tools(
            served,
            &excluded,
            message_tool,
            message_tools_by_tag,
            omitted,
            meetings,
        )?
    } else {
        let mut tools: Vec<CatalogTool> = served
            .tools()
            .iter()
            .filter(|tool| tool.tool.in_preset(tool_preset) && !excluded.contains(&tool.tool))
            .map(ServedTool::catalog_tool)
            .collect();
        if preset == PRESET_HEAD {
            // Not `review`: this preset also serves heads Broca runs, whose
            // tool calls arrive on Broca's route, where `review` is refused.
            tools.push(sidekick_catalog_tool());
        }
        tools
    };
    let composition_digest = request
        .composition
        .as_ref()
        .map(|composition| composition_digest(&Value::Object(composition.clone())))
        .transpose()
        .map_err(|error| errors::invalid_request("composition", error.to_string()))?;
    let text_body = match text_request {
        None => None,
        Some((item, _, _)) => {
            let resolved = resolved.expect("text request was resolved");
            let reply_tools: Vec<&str> = tools.iter().map(|tool| tool.name.as_str()).collect();
            Some(system_text::answer_body(
                item,
                resolved,
                composition_digest.clone(),
                &reply_tools,
            ))
        }
    };

    let mut content = json!({
        "preset": if text_only { Value::Null } else { json!(preset) },
        "tools": tools,
    });
    if preset == crate::runner_head_tools::PRESET {
        content["capabilities"] = json!({"late_results":true});
    }
    let presets: Vec<&str> = [
        PRESET_HEAD,
        PRESET_WORKER,
        PRESET_READER,
        PRESET_SIDEKICK,
        crate::runner_head_tools::PRESET,
    ]
    .into_iter()
    .filter(|preset| offer_runner_head || *preset != crate::runner_head_tools::PRESET)
    .collect();
    if request.preset.is_none() {
        content["presets"] = json!(presets);
    }
    if text_only {
        crate::codemode_head::declare_modes(&mut content["tools"]);
        crate::codemode_head::declare_result_format(&mut content["tools"]);
    }
    if let Some(digest) = &composition_digest {
        content["composition_digest"] = json!(digest);
    }
    if let Some(body) = &text_body {
        content["system_text"] = serde_json::to_value(body).expect("system_text serializes");
    }
    let catalog_digest = digest_of(&content);
    let generation = served.generation();

    if request.digest_only == Some(true) {
        let answer = json!({ "generation": generation, "catalog_digest": catalog_digest });
        if let Some((cache, _)) = cache {
            cache.insert(key.expect("cache key"), answer.clone());
        }
        return Ok(answer);
    }
    let mut answer = CatalogAnswer::new(generation, catalog_digest).with_tools(tools);
    if preset == crate::runner_head_tools::PRESET {
        answer
            .capabilities
            .insert("late_results".into(), json!(true));
    }
    if request.preset.is_none() {
        answer = answer.with_presets(presets);
    }
    if let Some(digest) = composition_digest {
        answer = answer.with_composition_digest(digest);
    }
    if let Some(body) = text_body {
        answer = answer.with_system_text(body);
    }
    let mut answer = serde_json::to_value(answer).expect("a catalog answer serializes");
    if text_only {
        crate::codemode_head::declare_modes(&mut answer["tools"]);
        crate::codemode_head::declare_result_format(&mut answer["tools"]);
    }
    if let Some((cache, _)) = cache {
        cache.insert(key.expect("cache key"), answer.clone());
    }
    Ok(answer)
}

#[cfg(test)]
thread_local! {
    static CATALOG_RENDERS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Check a call's `schema_pin` against what core serves now. A tool that is
/// not served now (Cerebellum does not advertise it) is `unknown_tool`.
pub fn check_pin(pin: &SchemaPin, served: &ServedTools) -> Result<(), ErrorBody> {
    let tool = ForwardingTool::from_name(&pin.tool)
        .and_then(|tool| served.get(tool))
        .ok_or_else(|| errors::unknown_tool(&pin.tool))?;
    check_legacy_pin(
        &pin.tool,
        &pin.schema_digest,
        pin.semantics,
        &tool.catalog_tool(),
    )
}

fn check_legacy_pin(
    name: &str,
    digest: &str,
    semantics: u64,
    tool: &CatalogTool,
) -> Result<(), ErrorBody> {
    if digest != tool.schema_digest {
        return Err(changed(
            errors::TOOL_SCHEMA_CHANGED,
            name,
            json!(digest),
            json!(tool.schema_digest),
        ));
    }
    if semantics != tool.semantics {
        return Err(changed(
            errors::TOOL_SEMANTICS_CHANGED,
            name,
            json!(semantics),
            json!(tool.semantics),
        ));
    }
    Ok(())
}

pub fn check_versioned_pin(
    pin: &VersionedSchemaPin,
    served: &ServedTools,
) -> Result<(), ErrorBody> {
    let name = pin.tool();
    let tool = ForwardingTool::from_name(name)
        .and_then(|tool| served.get(tool))
        .ok_or_else(|| errors::unknown_tool(name))?;
    check_catalog_pin(pin, &tool.catalog_tool())
}

pub fn check_catalog_pin(pin: &VersionedSchemaPin, tool: &CatalogTool) -> Result<(), ErrorBody> {
    admit_pin(pin, tool, shipped_pins::legacy_version)
}

fn admit_pin(
    pin: &VersionedSchemaPin,
    tool: &CatalogTool,
    legacy_version: impl FnOnce(&str) -> Option<ToolVersion>,
) -> Result<(), ErrorBody> {
    let name = pin.tool();
    let invalid_pin = || {
        errors::invalid_request(
            "schema_pin",
            "the call's schema_pin is malformed or names a different tool",
        )
    };
    if name != tool.name {
        return Err(invalid_pin());
    }
    let expected = pin.encode().map_err(|_| invalid_pin())?;
    let major = match pin {
        VersionedSchemaPin::Tp1(pin) => {
            match tool.version.and_then(|_| legacy_version(&expected)) {
                Some(version) => version.major,
                None => return check_legacy_pin(name, &pin.schema_digest, pin.semantics, tool),
            }
        }
        VersionedSchemaPin::Tp2(pin) => pin.major,
        _ => return Err(invalid_pin()),
    };
    let current = tool.schema_pin().encode().map_err(|_| invalid_pin())?;
    if let Some(version) = tool.version {
        if major == version.major {
            return Ok(());
        }
        return Err(
            ErrorBody::new(
                cortexkit_role_tool_provider::errors::TOOL_MAJOR_CHANGED,
                format!(
                    "{name} changed in a way this session's copy of it can't call. Wait for the session's tool list to refresh, then call it again with the new definition."
                ),
            )
                .with_detail(json!({"tool": name, "expected": expected, "current": current})),
        );
    }
    Err(changed(
        errors::TOOL_SEMANTICS_CHANGED,
        name,
        json!(expected),
        json!(current),
    ))
}

pub fn check_owned_call_pin(wire: &Value, tool: &CatalogTool) -> Result<(), ErrorBody> {
    check_call_pin_with_history(wire, tool, shipped_pins::legacy_version)
}

fn check_call_pin_with_history(
    wire: &Value,
    tool: &CatalogTool,
    legacy_version: impl FnOnce(&str) -> Option<ToolVersion>,
) -> Result<(), ErrorBody> {
    if wire.is_null() {
        return Ok(());
    }
    let pin = wire
        .as_str()
        .and_then(|wire| VersionedSchemaPin::parse(wire).ok())
        .ok_or_else(|| {
            errors::invalid_request(
                "schema_pin",
                "the call's schema_pin is not a valid tp1 or tp2 pin",
            )
        })?;
    admit_pin(&pin, tool, legacy_version)
}

pub fn validate_arguments(schema: &Value, arguments: &Value) -> Result<(), ErrorBody> {
    let validator = jsonschema::validator_for(schema)
        .map_err(|error| ErrorBody::new("invalid_tool_schema", error.to_string()))?;
    validator
        .validate(arguments)
        .map_err(|error| ErrorBody::new("invalid_request", error.to_string()))
}

pub fn changed(code: &str, tool: &str, expected: Value, current: Value) -> ErrorBody {
    ErrorBody::new(
        code,
        format!("{tool} no longer matches the pinned {expected}; it is now {current}"),
    )
    .with_detail(json!({ "tool": tool, "expected": expected, "current": current }))
}

/// The relay params a tool-route call runs with: `callerSession`,
/// `callerDirectory` and `arguments`, the members the management ops take.
/// The session comes from the route's bind and the folder from the caller's
/// project as core resolved it for that route, just as the module overwrites
/// them on a management route. A known project id is added as
/// `callerProjectID`, so a relay record saved from these params keeps the
/// caller's project without reading the route again.
/// A known position is optional attribution, never part of the tool arguments.
pub fn relay_params(
    route_session: &str,
    caller_folder: &Path,
    caller_project_id: Option<&str>,
    arguments: &Value,
    message_position: Option<&subc_protocol::tool_call::MessagePosition>,
) -> Value {
    let mut params = json!({
        "callerSession": route_session,
        "callerDirectory": caller_folder,
        "arguments": arguments,
    });
    if let Some(project_id) = caller_project_id.filter(|id| !id.is_empty()) {
        params["callerProjectID"] = json!(project_id);
    }
    // The dispatcher supplies the authenticated caller identity and request key.
    // Keep the host's message position as relay metadata so it can be recorded
    // and sent to providers that use it without changing the tool arguments.
    if let Some(position) = message_position {
        params["callerOrigin"] = json!({"message_position": position});
    }
    params
}

/// How a forwarded call ends on the tool route.
#[derive(Debug, Clone, PartialEq)]
pub enum RouteOutcome {
    /// A `RESPONSE` frame with these body bytes.
    Response(Vec<u8>),
    /// An `ERROR` frame with this body.
    Error(ErrorBody),
}

/// A `web_search` relay outcome on the tool route. The relay renders Plexus's
/// answer into the text the model reads, so the reply is a tool result with
/// that text, an error result when Plexus refused, and the relay's reply as
/// the structured content. The relay's own refusals are error frames.
pub fn web_search_outcome(result: Result<Value, WebSearchRelayError>) -> RouteOutcome {
    match result {
        Ok(reply) => {
            let text = reply
                .get("text")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            let is_error = reply.get("outcome").and_then(Value::as_str) != Some("results");
            let code = is_error.then(|| {
                reply["code"]
                    .as_str()
                    .unwrap_or("web_search_refused")
                    .to_owned()
            });
            let body = crate::tool_result_pages::result(text, code.as_deref(), Some(reply));
            RouteOutcome::Response(serde_json::to_vec(&body).expect("a tool result serializes"))
        }
        Err(error) => RouteOutcome::Error(ErrorBody::new(error.code, error.message)),
    }
}
