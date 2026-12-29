//! Core's own tools for a head hosted by an llm-runner (see
//! [`crate::runner_head`]).
//!
//! The runner fetches them from core's `runner_head` tool preset under the
//! head's scope and calls them back on the same scope, and core executes each
//! call as the head's agent and native session.
//!
//! Names, schemas and descriptions come from the declarations core already
//! holds for heads: the shared head contracts (read through
//! [`crate::codemode_head`]) and the `sidekick` and `review` declarations. Every tool is served in
//! full; only the waiting calls are bounded, because each one holds the
//! runner's tool request open while it waits:
//!
//! - `room_wait` and `meeting_wait`: one call waits at most
//!   [`ROOM_WAIT_MAX_MS`].
//! - `work`: one `wait` call waits at most [`WORK_WAIT_MAX_MS`].
//!
//! The persona's tool groups decide which of these tools a head gets; the
//! plan's core-tool item names the omitted ones, and `meeting` and
//! `meeting_wait` are served only when the item asks for meetings.
//!
//! `athena.consult` also takes a caller's identity (`callerProviderId`) and its
//! discovered models (`availableModels`), which a model can't know. The
//! executor sends a runner-head identity and the models that routing's live
//! catalog knows; Athena's panel seats come from routing either way.

use std::collections::BTreeSet;

use chrono::{DateTime, Utc};
use cortexkit_role_tool_provider::catalog::{schema_digest, CatalogTool, Reply};
use serde_json::{json, Value};
use subc_protocol::ErrorBody;

#[cfg(test)]
use crate as core_module;

use crate::fetch_plan::plan::{ComposedTool, PlanItem, PlanSpec, CORE_PROVIDER};
use crate::fetch_plan::preflight::{manifest_from_answer, PreflightError};

/// Core's tool preset for a runner-hosted head.
pub const PRESET: &str = "runner_head";
pub const MESSAGE_TOOL_PARAM: &str = "message_tool";
pub const OMIT_HEAD_TOOLS_PARAM: &str = "omit_head_tools";
pub const MESSAGE_TOOLS_BY_TAG_PARAM: &str = "message_tools_by_tag";
/// Core-tool item parameter that serves [`MEETING_TOOLS`]. A plan without it
/// gets no meeting tools, so plans composed before meetings became a persona
/// group keep their bytes.
pub const MEETINGS_PARAM: &str = "meetings";
/// The tools of the meetings persona group, served only with [`MEETINGS_PARAM`].
pub const MEETING_TOOLS: &[&str] = &["meeting", "meeting_wait"];
pub const MACHINES: &str = "machines";
pub const WORKSPACE: &str = "workspace";

pub const CEREBELLUM_HEAD_PROVIDER: &str = "cerebellum";
pub const CEREBELLUM_HEAD_TOOLS: &[&str] = &["browser_use", "computer_use"];
pub const ABILITY_USE: &str = "ability_use";
pub const ABILITY_CAPABILITY: &str = "ability.use/v1";

pub fn is_cerebellum_head_tool(name: &str) -> bool {
    CEREBELLUM_HEAD_TOOLS.contains(&name) || name == ABILITY_USE
}

pub fn admits_ability_use<E>(omitted: &[Value], probe: Result<bool, E>) -> bool {
    matches!(probe, Ok(false))
        && !enabled_owner_tools(std::iter::once(ABILITY_USE), omitted).is_empty()
}

pub fn cerebellum_head_observation(name: &str) -> String {
    format!("{CEREBELLUM_HEAD_PROVIDER}:head-tool:{name}")
}

pub fn admitted_cerebellum_head_tools<E>(omitted: &[Value], probe: Result<bool, E>) -> Vec<String> {
    if !matches!(probe, Ok(false)) {
        return Vec::new();
    }
    enabled_owner_tools(CEREBELLUM_HEAD_TOOLS.iter().copied(), omitted)
}

pub const PLEXUS_HEAD_PROVIDER: &str = "plexus";
// Keep these names stable for persona settings and head search diagnostics.
// Select provider tools by capability, not by these names.
pub const PLEXUS_HEAD_SEARCH: [(&str, &str); 2] = [
    (
        "code_search",
        crate::fetch_plan::capability::PUBLIC_CODE_SEARCH,
    ),
    ("web_search", crate::fetch_plan::capability::WEB_SEARCH),
];

pub fn is_plexus_head_search(name: &str) -> bool {
    PLEXUS_HEAD_SEARCH.iter().any(|(tool, _)| *tool == name)
}

pub fn is_plexus_head_search_capability(tag: &str) -> bool {
    PLEXUS_HEAD_SEARCH
        .iter()
        .any(|(_, capability)| *capability == tag)
}

pub fn has_plexus_head_search_capability(tool: &Value) -> bool {
    tool["capabilities"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .any(is_plexus_head_search_capability)
}

pub fn plexus_search_names<'a>(
    tools: impl IntoIterator<Item = &'a ComposedTool>,
    expected: &BTreeSet<&str>,
    exact: bool,
) -> Option<Vec<&'a str>> {
    let mut matched = BTreeSet::new();
    let mut names = BTreeSet::new();
    for tool in tools {
        let mut tags = tool
            .capabilities
            .iter()
            .map(String::as_str)
            .filter(|tag| is_plexus_head_search_capability(tag));
        let Some(tag) = tags.next() else {
            if exact {
                return None;
            }
            continue;
        };
        if !exact && !expected.contains(tag) {
            if tags.any(|tag| expected.contains(tag)) {
                return None;
            }
            continue;
        }
        if tags.next().is_some() || !matched.insert(tag) || !names.insert(tool.name.as_str()) {
            return None;
        }
    }
    (matched == *expected).then(|| names.into_iter().collect())
}

pub fn valid_plexus_search_descriptor(tool: &Value) -> bool {
    let schema = &tool["input_schema"];
    schema["type"] == "object"
        && ["allOf", "anyOf", "oneOf"]
            .iter()
            .all(|key| schema.get(key).is_none())
        && tool["schema_digest"]
            .as_str()
            .is_some_and(|digest| !digest.is_empty())
}

pub fn plexus_head_search_observation(name: &str) -> String {
    format!("{PLEXUS_HEAD_PROVIDER}:head-search:{name}")
}

pub fn admitted_plexus_head_search(omitted: &[Value]) -> Vec<String> {
    let names = PLEXUS_HEAD_SEARCH.iter().map(|(name, _)| *name);
    enabled_owner_tools(names, omitted)
}

fn enabled_owner_tools<'a>(names: impl Iterator<Item = &'a str>, omitted: &[Value]) -> Vec<String> {
    let names = names
        .filter(|name| !omitted.iter().any(|value| value == *name))
        .filter(|name| crate::persona::tool_gate::module_tool_granted(name, false))
        .map(str::to_owned)
        .collect();
    crate::persona::tool_surface::tool_surface(names)
}

/// The capability tag of the head tools that have no tag of their own.
pub const CAPABILITY: &str = prefrontal_core::module_name!(":runner_head_tools/v1");

/// Display copy for Prefrontal's own head capabilities, including stored tags.
pub(crate) fn capability_text(tag: &str) -> Option<(&'static str, &'static str)> {
    let (module, name) = tag.split_once(':')?;
    if !prefrontal_core::is_self(module) {
        return None;
    }
    Some(match name {
        "runner_head_tools/v1" | "runner-head-tools/v1" => (
            "Coordination",
            "Delegates work, asks the person, keeps the board, and talks with other Fonsos and rooms.",
        ),
        "inbox/v1" => (
            "Inbox",
            "Reads and manages what's waiting for the Fonso: messages, results and notices.",
        ),
        "knowhow.read/v1" => (
            "Know-how",
            "Finds and reads how-to guides for skills and tools.",
        ),
        "review/v1" => (
            "Reviews",
            "Reads and answers the person's review notes, and asks for reviews.",
        ),
        "sidekick.research/v1" => (
            "Research helper",
            "Sends quick read-only research to a sidekick: code, documentation and the web.",
        ),
        "notify/v1" => (
            "Notifications",
            "Tells the person something without asking a question.",
        ),
        "head_program_tools/v1" => (
            "Coordination in programs",
            "Calls the coordination tools from code programs.",
        ),
        "work/v1" => (
            "Delegated work",
            "Starts workers and spec campaigns, reviews and settles their results, and lists models.",
        ),
        "board/v1" => (
            "Board",
            "Keeps a board of open work that the person and other Fonsos can see.",
        ),
        "ask/v1" => (
            "Asks",
            "Asks the person questions and brings decisions to them for approval.",
        ),
        "meetings/v1" => (
            "Meetings",
            "Meetings with other Fonsos and the person, with a chair, a stage and minutes.",
        ),
        "rooms/v1" => (
            "Rooms and meetings",
            "Talks with other Fonsos and the person in shared rooms and meetings.",
        ),
        "peers/v1" => (
            "Messages to other Fonsos",
            "Finds other Fonsos and sends them direct messages.",
        ),
        "athena/v1" => (
            "Athena consults",
            "Asks Athena, a panel of models, for a reviewed verdict on a design or a change.",
        ),
        "hire/v1" => (
            "Hiring",
            "Proposes new Fonsos and workspaces for the person to approve.",
        ),
        "say/v1" => (
            "Chat messages",
            "Sends the person chat messages while it works.",
        ),
        _ => return None,
    })
}

pub const AVAILABLE_MODELS: &str = "available_models";

/// Core's candidate tools for a runner-hosted head, in catalog order.
pub const TOOLS: &[&str] = &[
    "work",
    AVAILABLE_MODELS,
    "board",
    "ask",
    "notify",
    crate::say::tool::NAME,
    "room",
    "room_wait",
    "meeting",
    "meeting_wait",
    "peer_send",
    "peer_inbox",
    "peer_list",
    "knowhow",
    "sidekick",
    "review",
    crate::inbox::tools::INBOX,
    "athena",
    "hire",
    WORKSPACE,
];

/// The longest one `room_wait` or `meeting_wait` call waits. A call holds the
/// runner's tool request open while it waits, so it ends well inside the
/// reply bound core declares for it ([`REPLY_MAX_MS`]); the model calls again
/// to keep waiting.
pub const ROOM_WAIT_MAX_MS: u64 = 100_000;

/// The longest one `work wait` call waits, for the same reason as
/// [`ROOM_WAIT_MAX_MS`].
pub const WORK_WAIT_MAX_MS: u64 = 100_000;

/// The reply bound declared for the tools that may wait: `room_wait`,
/// `meeting_wait`, `sidekick` and `work` (its `wait` action). It matches
/// core's other waiting tools (`ask` for workers).
pub const REPLY_MAX_MS: u64 = 120_000;

/// Recognize names for routing, including tools the current config may deny.
pub fn is_core_tool(name: &str) -> bool {
    TOOLS.contains(&name) || name == MACHINES
}

/// A known core tool is callable only while the head's current catalog serves it.
pub fn handles(name: &str, catalog: &Value) -> bool {
    is_core_tool(name)
        && catalog["tools"]
            .as_array()
            .is_some_and(|tools| tools.iter().any(|tool| tool["name"] == name))
}

/// Core's tool item for a runner-hosted head.
pub fn core_tool_item() -> PlanItem {
    PlanItem::new(CORE_PROVIDER, PRESET, json!({}))
}

/// Replace core's tool item in a head plan with the runner-head item and the
/// tools core's catalog serves for it, computed in-process from the same
/// answer the runner's fetch receives, so the plan's tool names always match
/// what the catalog serves. Basal's provider item is left untouched.
///
/// `relay_web_search` controls the legacy core `exclude` parameter, kept so the
/// core item stays byte-identical. It does not filter the separate Plexus item.
pub fn use_runner_head_tools(
    spec: &mut PlanSpec,
    modules: &[Value],
    served: &crate::forwarding_provider::ServedTools,
    relay_web_search: bool,
) -> Result<(), PreflightError> {
    use_runner_head_tools_cached(spec, modules, served, relay_web_search, None, None)
}

pub fn use_runner_head_tools_cached(
    spec: &mut PlanSpec,
    modules: &[Value],
    served: &crate::forwarding_provider::ServedTools,
    relay_web_search: bool,
    message_tool: Option<&str>,
    cache: Option<(&crate::forwarding_provider::CatalogRenderCache, &Value)>,
) -> Result<(), PreflightError> {
    use_runner_head_tools_cached_omitting(
        spec,
        modules,
        served,
        relay_web_search,
        message_tool,
        cache,
        &[],
    )
}

pub fn use_runner_head_tools_cached_omitting(
    spec: &mut PlanSpec,
    _modules: &[Value],
    served: &crate::forwarding_provider::ServedTools,
    relay_web_search: bool,
    message_tool: Option<&str>,
    cache: Option<(&crate::forwarding_provider::CatalogRenderCache, &Value)>,
    omitted: &[&str],
) -> Result<(), PreflightError> {
    use_runner_head_tools_with_selection(
        spec,
        served,
        relay_web_search,
        message_tool,
        false,
        cache,
        omitted,
        false,
    )
}

pub fn use_runner_head_tools_with_selection(
    spec: &mut PlanSpec,
    served: &crate::forwarding_provider::ServedTools,
    relay_web_search: bool,
    message_tool: Option<&str>,
    message_tools_by_tag: bool,
    cache: Option<(&crate::forwarding_provider::CatalogRenderCache, &Value)>,
    omitted: &[&str],
    meetings: bool,
) -> Result<(), PreflightError> {
    let mut item = core_tool_item();
    if !omitted.is_empty() {
        item.params
            .insert(OMIT_HEAD_TOOLS_PARAM.into(), json!(omitted));
    }
    if meetings {
        item.params.insert(MEETINGS_PARAM.into(), json!(true));
    }
    if message_tools_by_tag {
        item.params
            .insert(MESSAGE_TOOLS_BY_TAG_PARAM.into(), json!(true));
    } else if message_tool == Some("say") {
        item.params.insert(MESSAGE_TOOL_PARAM.into(), json!("say"));
    }
    if !relay_web_search {
        item.params.insert(
            "exclude".into(),
            json!([crate::fetch_plan::plan::DIRECT_WEB_SEARCH]),
        );
    }
    item.params.insert(
        crate::forwarding_provider::runner_head_relays::PARAM.into(),
        json!([]),
    );
    spec.provider_observations.insert(
        CORE_PROVIDER.to_owned(),
        crate::fetch_plan::provider::ProviderObservation::Available,
    );
    let answer = crate::forwarding_provider::answer_catalog_offering_cached(
        &json!({"preset": item.preset, "params": Value::Object(item.params.clone())}),
        served,
        None,
        true,
        cache,
    )
    .map_err(|body| PreflightError::Refused {
        module: CORE_PROVIDER.to_owned(),
        temporary: crate::fetch_plan::preflight::refusal_retry_class(body.detail.as_ref()),
        code: body.code,
        message: body.message,
    })?;
    let manifest = manifest_from_answer(CORE_PROVIDER, &answer)?;
    spec.tool_definitions.retain(|name, tool| {
        !is_cerebellum_head_tool(name)
            || !tool["module"]
                .as_str()
                .is_some_and(prefrontal_core::is_self)
    });
    crate::fetch_plan::tool_definitions::add(
        &mut spec.tool_definitions,
        CORE_PROVIDER,
        &manifest.catalog_tools,
    );
    let tools: Vec<ComposedTool> = manifest.tools;
    match spec
        .tool_items
        .iter_mut()
        .find(|tool_item| prefrontal_core::is_self(&tool_item.item.provider))
    {
        Some(tool_item) => {
            tool_item.item = item;
            tool_item.tools = tools;
        }
        None => spec
            .tool_items
            .push(crate::fetch_plan::plan::ToolItem { item, tools }),
    }
    Ok(())
}

/// The inbox tool's definition, the same one OpenCode heads are served.
fn inbox_definition() -> Value {
    crate::inbox::tools::definitions()
        .into_iter()
        .find(|definition| definition["name"] == crate::inbox::tools::INBOX)
        .expect("inbox tool definition")
}

/// The shared head contract for `name`.
fn contract(name: &str) -> Value {
    crate::codemode_head::head_contract(name)
}

/// The input schema core validates a runner head's call to `name` against,
/// or `None` when `name` is not served by the runner-head preset.
pub fn input_schema(name: &str) -> Option<Value> {
    let schema = match name {
        "sidekick" => crate::worker_tools::sidekick_declaration()["input_schema"].clone(),
        "review" => crate::reviews::tool::input_schema(),
        crate::say::tool::NAME => crate::say::tool::input_schema(),
        crate::inbox::tools::INBOX => inbox_definition()["inputSchema"].clone(),
        MACHINES => json!({"type":"object", "properties":{}, "additionalProperties":false}),
        "room_wait" | "meeting_wait" => {
            let mut schema = contract(name)["wireSchema"].clone();
            schema["properties"]["budget_ms"] = json!({
                "type": "number",
                "minimum": 0,
                "maximum": ROOM_WAIT_MAX_MS,
                "description": format!("0 reads immediately; default and max {ROOM_WAIT_MAX_MS}. Call again to keep waiting"),
            });
            schema
        }
        _ if TOOLS.contains(&name) => contract(name)["wireSchema"].clone(),
        _ => return None,
    };
    Some(schema)
}

/// The description a runner head sees for `name`. Narrowed tools describe
/// only what core serves; the rest keep the OpenCode head's description.
pub fn description(name: &str) -> String {
    match name {
        "sidekick" => crate::worker_tools::sidekick_declaration()["description"]
            .as_str()
            .expect("sidekick description")
            .to_owned(),
        "review" => crate::reviews::text::TOOL_DESCRIPTION.to_owned(),
        MACHINES => {
            "List the computers paired with this one that can run your tools: each one's name, whether it's reachable now, and which modules' tools it runs. Pass a name from this list as a tool's machine argument.".into()
        }
        crate::say::tool::NAME => crate::say::tool::DESCRIPTION.to_owned(),
        crate::inbox::tools::INBOX => inbox_definition()["description"]
            .as_str()
            .expect("inbox description")
            .to_owned(),
        "work" => format!(
            "{} On this host a wait call waits at most {} seconds; call again to keep waiting.",
            contract("work")["description"]
                .as_str()
                .expect("work description"),
            WORK_WAIT_MAX_MS / 1000
        ),
        "room_wait" | "meeting_wait" => format!(
            "{} A call waits at most {} seconds; call again to keep waiting.",
            contract(name)["description"]
                .as_str()
                .expect("wait tool description"),
            ROOM_WAIT_MAX_MS / 1000
        ),
        _ => contract(name)["description"]
            .as_str()
            .expect("head tool description")
            .to_owned(),
    }
}

fn capabilities(name: &str) -> Vec<String> {
    let tag = match name {
        "sidekick" => crate::worker_tools::SIDEKICK_CAPABILITY,
        "review" => crate::reviews::REVIEW_CAPABILITY,
        "knowhow" => crate::worker_tools::KNOWHOW_CAPABILITY,
        crate::inbox::tools::INBOX => crate::inbox::tools::CAPABILITY,
        _ => CAPABILITY,
    };
    let mut tags = vec![tag.to_owned()];
    if matches!(name, "sidekick" | "work" | "room_wait" | "meeting_wait") {
        tags.push(cortexkit_role_tool_provider::CALL_YIELD_TOOL_TAG.to_owned());
    }
    tags
}

/// Core's candidate runner-head catalog entries, before config admission.
/// Every reply is a `tool-result/v1` envelope.
pub fn catalog_tools() -> Vec<CatalogTool> {
    TOOLS.iter().filter_map(|name| catalog_tool(name)).collect()
}

pub fn catalog_tool(name: &str) -> Option<CatalogTool> {
    let schema = input_schema(name)?;
    let digest = schema_digest(&schema).expect("runner head schema canonicalizes");
    let tool = CatalogTool::new(
        name,
        digest,
        crate::forwarding_provider::TOOL_SEMANTICS,
        schema,
    )
    .with_version(crate::forwarding_provider::owned_version(name))
    .with_capabilities(capabilities(name))
    .with_description(description(name))
    .with_result_format(cortexkit_role_tool_provider::result::ResultFormat::ToolResultV1);
    Some(
        if matches!(name, "sidekick" | "room_wait" | "meeting_wait" | "work") {
            tool.with_reply(Reply::new(REPLY_MAX_MS))
        } else {
            tool
        },
    )
}

/// Check a runner head's call arguments against the schema core serves.
pub fn validate(name: &str, arguments: &Value) -> Result<(), ErrorBody> {
    let Some(schema) = input_schema(name) else {
        return Err(ErrorBody::new("unknown_tool", name));
    };
    crate::forwarding_provider::validate_arguments(&schema, arguments)
}

pub fn machines_reply(inventory: &crate::callosum_consumer::remote_providers::Inventory) -> String {
    machines_reply_at(inventory, Utc::now())
}

pub fn machines_reply_at(
    inventory: &crate::callosum_consumer::remote_providers::Inventory,
    now: DateTime<Utc>,
) -> String {
    let lines: Vec<_> = inventory
        .unambiguous_computers()
        .map(|computer| {
            let status = match (computer.reachable, computer.away_since) {
                (true, _) => "reachable".into(),
                (false, Some(since)) => {
                    let minutes = (now - since).num_minutes().max(0);
                    let ago = match minutes {
                        0..=89 => format!("{minutes} min"),
                        90..=2879 => format!("{} h", minutes / 60),
                        _ => format!("{} days", minutes / 1440),
                    };
                    // Today's time alone; an older start also needs its date.
                    let at = if since.date_naive() == now.date_naive() {
                        since.format("%H:%MZ").to_string()
                    } else {
                        since.format("%Y-%m-%d %H:%MZ").to_string()
                    };
                    format!("away since {at} ({ago} ago)")
                }
                (false, None) => "unreachable".into(),
            };
            format!(
                "{}: {status}; runs tools from {}",
                computer.name,
                computer.modules.join(", ")
            )
        })
        .collect();
    if lines.is_empty() {
        "No paired computer shares tools with this one.".into()
    } else {
        lines.join("\n")
    }
}

#[cfg(test)]
#[path = "runner_head_tools_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "runner_head_tools_persona_tests.rs"]
mod persona_tests;
