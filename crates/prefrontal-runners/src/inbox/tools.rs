//! A head's own inbox and do-not-disturb tool, `inbox`, with the actions
//! `list`, `read`, `dnd_set` and `dnd_end`. Core serves it as a tool provider. They are not
//! the agent-inbox crate's external `inbox.list {}` / `inbox.read {item_id}`
//! wire shape; core does not serve that shape yet.
//!
//! The caller is always the live head behind the attested route, never an
//! argument. Worker routes are refused before any store access; workers get no
//! inbox or DND tool. For the list and read
//! actions, arguments only narrow what authorization selects: a head lists and
//! reads its own items and the items of the worker tasks it parents, whatever
//! residence those tasks are bound to. The DND actions act only on the caller's
//! own layer.
//!
//! Heads are granted the tool through `CAPABILITY`, which
//! `HEAD_PROVIDER_CAPABILITIES` lists (persona/tool_gate.rs), so every head
//! catalog shows it; other routes are refused as described above.

use cortexkit_role_agent_inbox::neutralize;
use cortexkit_role_agent_inbox::post::Attention;
use cortexkit_role_agent_inbox::read::ItemState;
use prefrontal_core_store::agent_registry::ResolveSessionAgent;
use prefrontal_core_store::inbox::{
    DndLayerKey, DndRefusal, DndSetReply, InboxItem, InboxListEntry, InboxReadOutcome, InboxTarget,
};
use prefrontal_core_store::AlfonsoCoreStore;
use serde::Serialize;
use serde_json::{json, Map, Value};

use super::render::{self, RenderMode, TemplateCatalog};

/// The one tool a head sees. Its `action` argument picks what it does, as
/// `board`, `work` and `room` do, so a head carries one definition, not four.
pub const INBOX: &str = "inbox";
pub const TOOL_NAMES: [&str; 1] = [INBOX];
pub const LIST: &str = "list";
pub const READ: &str = "read";
pub const DND_SET: &str = "dnd_set";
pub const DND_END: &str = "dnd_end";
pub const ACTIONS: [&str; 4] = [LIST, READ, DND_SET, DND_END];

/// The do-not-disturb a head agent sets for itself lasts at most an hour, the
/// store's limit for the agent layer. Agents give a duration, never an absolute
/// time: working out epoch milliseconds made heads shell out to `date`.
const MAX_DND_MINUTES: i64 = 60;

/// A UTC timestamp to the second, such as `2026-10-30T15:45:00Z`.
fn utc(ms: i64) -> String {
    chrono::DateTime::from_timestamp_millis(ms)
        .map(|time| time.format("%Y-%m-%dT%H:%M:%SZ").to_string())
        .unwrap_or_else(|| ms.to_string())
}
pub const CAPABILITY: &str = prefrontal_core::module_name!(":inbox/v1");

pub fn catalog_tools() -> Vec<cortexkit_role_tool_provider::catalog::CatalogTool> {
    use cortexkit_role_tool_provider::catalog::{schema_digest, CatalogTool};
    definitions()
        .into_iter()
        .map(|definition| {
            let schema = definition["inputSchema"].clone();
            let digest = schema_digest(&schema).expect("inbox tool schema canonicalizes");
            CatalogTool::new(
                definition["name"].as_str().unwrap(),
                &digest,
                crate::forwarding_provider::TOOL_SEMANTICS,
                schema,
            )
            .with_version(crate::forwarding_provider::owned_version(
                definition["name"].as_str().unwrap(),
            ))
            .with_capabilities(vec![CAPABILITY.into()])
            .with_description(definition["description"].as_str().unwrap())
            // Replies are tool-result/v1 text parts. Without the declaration
            // the OpenCode plugin shows the model the whole reply envelope as
            // JSON instead of its text.
            .with_result_format(cortexkit_role_tool_provider::result::ResultFormat::ToolResultV1)
        })
        .collect()
}

/// The `state` values the list action accepts and reports. `landed_summary` is
/// an item a DND release counted without pushing its body.
pub const LIST_STATES: [&str; 4] = ["pending", "in_flight", "unconfirmed", "landed_summary"];

pub fn is_inbox_tool(name: &str) -> bool {
    name == INBOX
}

/// Tool descriptions, argument descriptions and refusal messages, kept in one
/// place so their wording can be set without touching the logic. Item bodies
/// and metadata come from the store and the renderer instead.
pub mod text {
    pub const DESCRIPTION: &str = concat!(
        "Your inbox and your own do-not-disturb. Choose one action. ",
        "list: shows items for you and for workers you launched, as metadata only. It counts unread and already-read items apart. ",
        "family, state and task_id narrow the list; limit and offset page it. held: true means do-not-disturb holds the item. ",
        "read: shows one item's body by its item_id from list, and marks it read. What you read here, room posts included, won't also arrive as a notice, unless it was already on its way. You can't read an item the user's do-not-disturb holds until it ends. dnd_set: turns on your own do-not-disturb for the next `minutes`, 1 to 60. Notices wait, except the user's messages, answers to your asks, and news about work you delegated: your workers' results, questions and problems, sidekick answers, and Athena and campaign results. Calling it again replaces the end time. dnd_end: ends your own do-not-disturb now, and the held notices arrive together. It can't end the user's do-not-disturb, which holds the news about your delegated work, too, unless that work began while it was on."
    );
    pub const ACTION_ARGUMENT: &str = "What to do: list, read, dnd_set or dnd_end.";
    pub const FAMILY_ARGUMENT: &str = "list: only items of this producer family.";
    pub const STATE_ARGUMENT: &str = "list: only items in this delivery state.";
    pub const TASK_ID_ARGUMENT: &str =
        "list: only items of this worker task. It must be a task you launched.";
    pub const ITEM_ID_ARGUMENT: &str = "read: an item_id from list.";
    pub const LIMIT_ARGUMENT: &str =
        "list: at most this many items, newest first (1 to 25, default 25).";
    pub const OFFSET_ARGUMENT: &str = "list, or read of a long late tool result: copy it from the previous page's next arguments. Leave it out to start at the beginning.";
    pub const MINUTES_ARGUMENT: &str = "dnd_set: how many minutes do-not-disturb lasts, 1 to 60.";

    pub const WORKER_ROUTE: &str = "Workers have no inbox or do-not-disturb tool.";
    pub const CALLER_NOT_FOUND: &str = "The calling session is not a live registered head.";
    pub const CALLER_AMBIGUOUS: &str =
        "More than one live agent has the calling session, so the caller can't be named.";
    pub const CALLER_NOT_HEAD: &str = "Only a head can use this tool.";
    /// Followed at each refusal by the arguments the action accepts.
    pub const INVALID_ARGUMENTS: &str = "The arguments don't match this action.";
    pub const UNKNOWN_ACTION: &str = "action must be one of list, read, dnd_set or dnd_end.";
    pub const UNKNOWN_FAMILY: &str = "family is not a known producer family.";
    /// Followed by the accepted states, built from `LIST_STATES`.
    pub const UNKNOWN_STATE: &str = "state must be one of ";
    pub const TASK_NOT_PARENTED: &str = "task_id is not a worker task you launched.";
    pub const NOT_FOUND: &str = "No item with this id is in your inbox or your workers' inboxes.";
    pub const HELD_BY_USER_DND: &str = "The user's do-not-disturb holds this item. Its body can be read after that ends; it stays listed meanwhile.";
    pub const MINUTES_OUT_OF_RANGE: &str = "minutes must be a whole number from 1 to 60.";
    pub const STORE_ERROR: &str = "Core could not read or write its store. Try again shortly.";
}

/// A refusal: a stable code plus the text the head reads.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct InboxToolRefusal {
    pub code: &'static str,
    pub message: String,
}

impl InboxToolRefusal {
    fn new(code: &'static str, message: &str) -> Self {
        Self {
            code,
            message: message.to_string(),
        }
    }

    fn store(error: impl std::fmt::Display) -> Self {
        Self {
            code: "store_error",
            message: format!("{} ({error})", text::STORE_ERROR),
        }
    }
}

/// The attested route a tool call arrived on. The dispatcher fills it from
/// the daemon-bound route context, never from the call's arguments.
#[derive(Clone, Copy, Debug)]
pub struct InboxToolRoute<'a> {
    pub session: &'a str,
    /// A tool route Broca opened for a session it runs; inbox tools refuse it.
    pub worker_route: bool,
}

/// Each action's own arguments. Validation and the refusal that names what an
/// action accepts both read this, so the two can't drift apart.
fn action_schema(action: &str) -> Value {
    let object =
        |properties: Value, required: &[&str]| json!({"properties":properties,"required":required});
    match action {
        LIST => object(
            json!({"family": {}, "limit": {}, "offset": {}, "state": {}, "task_id": {}}),
            &[],
        ),
        READ => object(json!({"item_id": {}, "offset": {}}), &["item_id"]),
        DND_SET => object(json!({"minutes": {}}), &["minutes"]),
        DND_END => object(json!({}), &[]),
        _ => json!({}),
    }
}

/// The tool definition for the provider catalog, for when the tool is granted.
pub fn definitions() -> Vec<Value> {
    vec![json!({"name": INBOX, "description": text::DESCRIPTION,
        "inputSchema": {"type":"object","properties": {
            "action": {"type":"string","enum": ACTIONS,"description": text::ACTION_ARGUMENT},
            "family": {"type":"string","description": text::FAMILY_ARGUMENT},
            "state": {"type":"string","enum": LIST_STATES,"description": text::STATE_ARGUMENT},
            "task_id": {"type":"string","description": text::TASK_ID_ARGUMENT},
            "item_id": {"type":"string","description": text::ITEM_ID_ARGUMENT},
            "limit": {"type":"integer","minimum":1,"description": text::LIMIT_ARGUMENT},
            "offset": {"type":"integer","minimum":0,"description": text::OFFSET_ARGUMENT},
            "minutes": {"type":"integer","minimum":1,"maximum":MAX_DND_MINUTES,"description": text::MINUTES_ARGUMENT},
        },"required":["action"],"additionalProperties":false}})]
}

/// Serves the inbox tool for one call. `families` are the producer family
/// names the list action's `family` filter accepts; any other value is refused.
pub struct InboxTools<'a> {
    store: &'a AlfonsoCoreStore,
    templates: &'a dyn TemplateCatalog,
    families: &'a [&'a str],
}

impl<'a> InboxTools<'a> {
    pub fn new(
        store: &'a AlfonsoCoreStore,
        templates: &'a dyn TemplateCatalog,
        families: &'a [&'a str],
    ) -> Self {
        Self {
            store,
            templates,
            families,
        }
    }

    /// The route must not be a worker route, and its session must resolve to
    /// exactly one live head.
    pub fn caller(&self, route: &InboxToolRoute<'_>) -> Result<String, InboxToolRefusal> {
        if route.worker_route {
            return Err(InboxToolRefusal::new("worker_route", text::WORKER_ROUTE));
        }
        let agent_id = match self
            .store
            .resolve_live_agent_id_by_session_id(route.session)
            .map_err(InboxToolRefusal::store)?
        {
            ResolveSessionAgent::Live(agent_id) => agent_id,
            ResolveSessionAgent::NotFound => {
                return Err(InboxToolRefusal::new(
                    "caller_not_found",
                    text::CALLER_NOT_FOUND,
                ))
            }
            ResolveSessionAgent::Ambiguous => {
                return Err(InboxToolRefusal::new(
                    "caller_ambiguous",
                    text::CALLER_AMBIGUOUS,
                ))
            }
        };
        if self
            .store
            .inbox_is_live_head(&agent_id)
            .map_err(InboxToolRefusal::store)?
        {
            Ok(agent_id)
        } else {
            Err(InboxToolRefusal::new(
                "caller_not_head",
                text::CALLER_NOT_HEAD,
            ))
        }
    }

    /// Serves one call. The reply is the tool's JSON result.
    pub fn call(
        &self,
        route: &InboxToolRoute<'_>,
        name: &str,
        arguments: &Value,
        now_ms: i64,
    ) -> Result<Value, InboxToolRefusal> {
        let caller = self.caller(route)?;
        if name != INBOX {
            return Err(invalid_arguments(name));
        }
        let mut arguments = arguments_object(arguments)?;
        let action = match arguments.remove("action") {
            Some(Value::String(action)) if ACTIONS.contains(&action.as_str()) => action,
            _ => {
                return Err(InboxToolRefusal::new(
                    "unknown_action",
                    text::UNKNOWN_ACTION,
                ))
            }
        };
        match action.as_str() {
            LIST => self.list(&caller, &arguments, now_ms),
            READ => self.read(&caller, route.session, &arguments, now_ms),
            DND_SET => self.dnd_set(&caller, &arguments, now_ms),
            _ => self.dnd_end(&caller, &arguments, now_ms),
        }
    }

    fn list(
        &self,
        caller: &str,
        arguments: &Map<String, Value>,
        now_ms: i64,
    ) -> Result<Value, InboxToolRefusal> {
        only(LIST, arguments)?;
        let family = optional_string(LIST, arguments, "family")?;
        let state = optional_string(LIST, arguments, "state")?;
        let task_id = optional_string(LIST, arguments, "task_id")?;
        let limit = match arguments.get("limit") {
            None => LIST_SHOWN,
            Some(value) => value
                .as_u64()
                .filter(|&value| value > 0)
                .map(|value| value.min(LIST_SHOWN as u64) as usize)
                .ok_or_else(|| invalid_arguments(LIST))?,
        };
        let offset = match arguments.get("offset") {
            None => 0,
            Some(value) => value
                .as_u64()
                .and_then(|value| usize::try_from(value).ok())
                .ok_or_else(|| invalid_arguments(LIST))?,
        };
        if let Some(family) = family {
            if !self.families.contains(&family) {
                return Err(InboxToolRefusal::new(
                    "unknown_family",
                    text::UNKNOWN_FAMILY,
                ));
            }
        }
        if let Some(state) = state {
            if !LIST_STATES.contains(&state) {
                return Err(InboxToolRefusal {
                    code: "unknown_state",
                    message: format!("{}{}.", text::UNKNOWN_STATE, LIST_STATES.join(", ")),
                });
            }
        }
        if let Some(task) = task_id {
            if !self
                .store
                .inbox_reads_task(caller, task)
                .map_err(InboxToolRefusal::store)?
            {
                return Err(InboxToolRefusal::new(
                    "task_not_parented",
                    text::TASK_NOT_PARENTED,
                ));
            }
        }
        let listing = self
            .store
            .inbox_listing(caller, now_ms)
            .map_err(InboxToolRefusal::store)?;
        let task_target = task_id.map(|task| InboxTarget::Worker(task.to_string()));
        // The store returns insert order. Offsets count matching rows, newest first.
        let matches = listing
            .entries
            .iter()
            .rev()
            .filter(|entry| family.is_none_or(|family| entry.item.family == family))
            .filter(|entry| state.is_none_or(|state| list_state(&entry.item) == state))
            .filter(|entry| {
                task_target
                    .as_ref()
                    .is_none_or(|target| &entry.item.target == target)
            });
        let (mut read, mut unread, mut held) = (0, 0, 0);
        let mut items = Vec::new();
        for (index, entry) in matches.enumerate() {
            if entry.item.read_at_ms.is_some() {
                read += 1;
            } else {
                unread += 1;
            }
            held += usize::from(entry.held);
            if index < offset || items.len() >= limit {
                continue;
            }
            let mut listed = list_entry(entry);
            if let Some(name) = self.sender_name(&entry.item.principal)? {
                listed["sender"] = json!(name);
            }
            items.push(listed);
        }
        bounded_list(items, (read, unread, held), offset, arguments)
    }

    /// The registered name of the agent that sent an item, when its principal
    /// is an agent; module principals such as `reserved:basal` have none.
    fn sender_name(&self, principal: &str) -> Result<Option<String>, InboxToolRefusal> {
        Ok(self
            .store
            .get_agent_row(principal)
            .map_err(InboxToolRefusal::store)?
            .map(|agent| neutralize(&agent.name)))
    }

    fn read(
        &self,
        caller: &str,
        caller_session: &str,
        arguments: &Map<String, Value>,
        now_ms: i64,
    ) -> Result<Value, InboxToolRefusal> {
        only(READ, arguments)?;
        let Some(item_id) =
            optional_string(READ, arguments, "item_id")?.filter(|id| !id.is_empty())
        else {
            return Err(invalid_arguments(READ));
        };
        let offset = crate::tool_result_pages::offset(&Value::Object(arguments.clone()))
            .map_err(|message| InboxToolRefusal::new("invalid_arguments", &message))?;
        match self
            .store
            .inbox_read_item(caller, item_id, now_ms)
            .map_err(InboxToolRefusal::store)?
        {
            InboxReadOutcome::NotFound => Err(InboxToolRefusal::new("not_found", text::NOT_FOUND)),
            InboxReadOutcome::HeldByUserDnd => Err(InboxToolRefusal::new(
                "held_by_user_dnd",
                text::HELD_BY_USER_DND,
            )),
            InboxReadOutcome::Read { item, fold } => {
                if item.body_cleared {
                    // Reuse the existing relay refusal; do not render metadata
                    // or fall back to echoing the stored stub as body content.
                    return Err(InboxToolRefusal::new(
                        prefrontal_core_store::relay_record::RESULT_NO_LONGER_HELD,
                        "result no longer held",
                    ));
                }
                if item.family == "external_event" && item.source.get("relay_record_id").is_some() {
                    if let Some(result) = item.source.get("result") {
                        let text = match result.get("content").and_then(Value::as_array) {
                            Some(content) => content
                                .iter()
                                .filter(|part| part["type"] == "text")
                                .filter_map(|part| part["text"].as_str())
                                .collect::<Vec<_>>()
                                .join("\n"),
                            None => crate::tool_result_pages::data_text(result),
                        };
                        let page = crate::tool_result_pages::page(
                            &text,
                            offset,
                            &[],
                            crate::tool_result_pages::MAX_MODEL_VISIBLE_BYTES,
                            |end| json!({"action": READ, "item_id": item_id, "offset": end}),
                        )
                        .map_err(|message| InboxToolRefusal::new("invalid_arguments", &message))?;
                        return Ok(json!({"item_id": item_id, "result_page": page}));
                    }
                }
                let snapshot = fold.as_ref().map(|view| &view.snapshot);
                let mut reply = list_entry(&InboxListEntry {
                    item: item.clone(),
                    held: false,
                });
                // A body that cannot be rendered (a template core has no
                // rendition for, or a link that is not http(s)) is still
                // shown, as its neutralized stored content, so a read never
                // marks an item read without showing something.
                let sender = self
                    .store
                    .get_agent_row(&item.principal)
                    .map_err(InboxToolRefusal::store)?
                    .map(|agent| agent.name);
                if let Some(name) = &sender {
                    reply["sender"] = json!(neutralize(name));
                }
                let view = super::family_b::read_view(&item);
                let body = if let Some(empty) = fold.as_ref().filter(|view| {
                    view.snapshot.posts.is_empty() && view.snapshot.omitted_through_seq == 0
                }) {
                    Ok(if empty.bundled_for_delivery {
                        "These posts are already in a room digest on its way to you. Read them there.".to_owned()
                    } else {
                        "No posts are left to show for this item. They were already delivered to you or acknowledged.".to_owned()
                    })
                } else if render::is_user_turn(&item) {
                    render::render_item(&view, snapshot, RenderMode::Idle, self.templates)
                } else {
                    let mut prepared = render::PreparedItem::prepare(
                        &view,
                        snapshot,
                        RenderMode::Idle,
                        self.templates,
                        sender,
                    );
                    if let Ok(prepared) = &mut prepared {
                        prepared
                            .attach_peer_attestations(self.store)
                            .map_err(InboxToolRefusal::store)?;
                    }
                    prepared.map(|prepared| {
                        String::from_utf8(render::assemble_delivery(
                            &[&prepared],
                            RenderMode::Idle,
                            self.templates,
                            None,
                            None,
                        ))
                        .expect("rendered inbox text is UTF-8")
                    })
                };
                match body {
                    Ok(body) => {
                        reply["body"] = json!(body);
                        reply["rendered"] = json!(true);
                    }
                    Err(_) => {
                        let content =
                            serde_json::to_string(&item.notice.content).unwrap_or_default();
                        reply["body"] = json!(neutralize(&content));
                        reply["rendered"] = json!(false);
                    }
                }
                if let Some(view) = &fold {
                    reply["further_unread_posts"] = json!(view.further_unread);
                }
                let text = render_read(&reply);
                let was_rendered = reply["rendered"] == true;
                let mut last = true;
                use crate::tool_result_pages as pages;
                if offset != 0 || !pages::fits(&text, pages::MAX_MODEL_VISIBLE_BYTES) {
                    if fold.is_some() {
                        return Err(InboxToolRefusal::new("result_too_large", "This room digest is too large to return here. Read its posts with room_wait."));
                    }
                    let page = pages::page(
                        &text,
                        offset,
                        &[],
                        pages::MAX_MODEL_VISIBLE_BYTES,
                        |end| json!({"action":READ,"item_id":item_id,"offset":end}),
                    )
                    .map_err(|message| InboxToolRefusal::new("invalid_arguments", &message))?;
                    last = page["next"].is_null();
                    reply = json!({"item_id":item_id,"result_page":page});
                }
                if was_rendered && last {
                    self.store
                        .record_rendered_inbox_ask_read(&view, caller_session, now_ms)
                        .map_err(InboxToolRefusal::store)?;
                }
                Ok(reply)
            }
        }
    }

    fn dnd_set(
        &self,
        caller: &str,
        arguments: &Map<String, Value>,
        now_ms: i64,
    ) -> Result<Value, InboxToolRefusal> {
        only(DND_SET, arguments)?;
        let Some(minutes) = arguments.get("minutes").and_then(Value::as_i64) else {
            return Err(invalid_arguments(DND_SET));
        };
        if !(1..=MAX_DND_MINUTES).contains(&minutes) {
            return Err(InboxToolRefusal::new(
                "minutes_out_of_range",
                text::MINUTES_OUT_OF_RANGE,
            ));
        }
        let until_ms = now_ms + minutes * 60_000;
        own_dnd_reply(self.set_own_dnd(caller, until_ms, now_ms)?, until_ms)
    }

    fn set_own_dnd(
        &self,
        caller: &str,
        until_ms: i64,
        now_ms: i64,
    ) -> Result<Result<DndSetReply, DndRefusal>, InboxToolRefusal> {
        self.store
            .inbox_dnd_set(
                &DndLayerKey::AgentSelf(caller.to_string()),
                until_ms,
                now_ms,
            )
            .map_err(InboxToolRefusal::store)
    }

    fn dnd_end(
        &self,
        caller: &str,
        arguments: &Map<String, Value>,
        now_ms: i64,
    ) -> Result<Value, InboxToolRefusal> {
        only(DND_END, arguments)?;
        let change = self
            .store
            .inbox_dnd_clear(&DndLayerKey::AgentSelf(caller.to_string()), now_ms)
            .map_err(InboxToolRefusal::store)?;
        Ok(json!({ "ended": change.cleared }))
    }
}

/// A missing `arguments` member decodes as null; it means no arguments, and
/// so no action, which the caller refuses as `unknown_action`. Arguments that
/// are not an object at all are refused as malformed.
fn arguments_object(arguments: &Value) -> Result<Map<String, Value>, InboxToolRefusal> {
    match arguments {
        Value::Null => Ok(Map::new()),
        Value::Object(map) => Ok(map.clone()),
        _ => Err(InboxToolRefusal::new(
            "invalid_arguments",
            text::UNKNOWN_ACTION,
        )),
    }
}

fn schema_names(schema: &Value, member: &str) -> Vec<String> {
    match &schema[member] {
        Value::Object(properties) => properties.keys().cloned().collect(),
        Value::Array(names) => names
            .iter()
            .filter_map(Value::as_str)
            .map(str::to_string)
            .collect(),
        _ => Vec::new(),
    }
}

/// "a", "a and b", "a, b and c".
fn joined(names: &[String]) -> String {
    match names {
        [] => String::new(),
        [only] => only.clone(),
        [rest @ .., last] => format!("{} and {last}", rest.join(", ")),
    }
}

/// The sentence naming what `action` accepts, built from its schema, e.g.
/// "inbox action list takes family, limit, offset, state and task_id, all optional."
fn accepted_arguments(action: &str) -> String {
    let schema = action_schema(action);
    let tool = format!("{INBOX} action {action}");
    let properties = schema_names(&schema, "properties");
    let required = schema_names(&schema, "required");
    let (needed, optional): (Vec<String>, Vec<String>) = properties
        .into_iter()
        .partition(|name| required.contains(name));
    let all = |names: &[String]| if names.len() == 1 { "" } else { "all " };
    match (needed.is_empty(), optional.is_empty()) {
        (true, true) => format!("{tool} takes no arguments."),
        (true, false) => format!(
            "{tool} takes {}, {}optional.",
            joined(&optional),
            all(&optional)
        ),
        (false, true) => format!("{tool} requires {}.", joined(&needed)),
        (false, false) => format!(
            "{tool} requires {} and also takes {}, {}optional.",
            joined(&needed),
            joined(&optional),
            all(&optional)
        ),
    }
}

fn invalid_arguments(action: &str) -> InboxToolRefusal {
    let message = if ACTIONS.contains(&action) {
        format!("{} {}", text::INVALID_ARGUMENTS, accepted_arguments(action))
    } else {
        text::INVALID_ARGUMENTS.to_string()
    };
    InboxToolRefusal {
        code: "invalid_arguments",
        message,
    }
}

/// The reply to setting the caller's own do-not-disturb, ending at `until_ms`.
fn own_dnd_reply(
    set: Result<DndSetReply, DndRefusal>,
    until_ms: i64,
) -> Result<Value, InboxToolRefusal> {
    match set {
        Ok(set) => Ok(json!({
            "until": utc(until_ms),
            "replaced_until": set.replaced_until_ms.map(utc),
        })),
        // `minutes` is checked before the store is called, so the end is always
        // after now and at most an hour ahead; the store restates the same range.
        Err(
            DndRefusal::MissingDeadline
            | DndRefusal::UntilNotInFuture
            | DndRefusal::AgentLayerTooLong { .. },
        ) => Err(InboxToolRefusal::new(
            "minutes_out_of_range",
            text::MINUTES_OUT_OF_RANGE,
        )),
        // The caller resolved as a live head a moment ago; the store refusing it
        // means it stopped being one in between.
        Err(DndRefusal::UnknownHead) => Err(InboxToolRefusal::new(
            "caller_not_head",
            text::CALLER_NOT_HEAD,
        )),
    }
}

/// Refuses any argument `action`'s schema does not declare.
fn only(action: &str, arguments: &Map<String, Value>) -> Result<(), InboxToolRefusal> {
    let allowed = schema_names(&action_schema(action), "properties");
    if arguments.keys().all(|key| allowed.contains(key)) {
        Ok(())
    } else {
        Err(invalid_arguments(action))
    }
}

fn optional_string<'m>(
    action: &str,
    arguments: &'m Map<String, Value>,
    key: &str,
) -> Result<Option<&'m str>, InboxToolRefusal> {
    match arguments.get(key) {
        None => Ok(None),
        Some(Value::String(value)) => Ok(Some(value)),
        Some(_) => Err(invalid_arguments(action)),
    }
}

/// Default and maximum list page size. Items counted only in a delivery summary
/// stay listable until read, so an unbounded list can grow with every release.
const LIST_SHOWN: usize = 25;

fn bounded_list(
    mut items: Vec<Value>,
    (read, unread, held): (usize, usize, usize),
    offset: usize,
    arguments: &Map<String, Value>,
) -> Result<Value, InboxToolRefusal> {
    loop {
        let end = offset + items.len();
        let next = (end < read + unread).then(|| {
            let mut next = arguments.clone();
            next.insert("action".into(), json!(LIST));
            next.insert("offset".into(), json!(end));
            next
        });
        let reply =
            json!({"items": items, "read": read, "unread": unread, "held": held, "next": next});
        use crate::tool_result_pages as pages;
        if pages::fits(&render_list(&reply), pages::MAX_MODEL_VISIBLE_BYTES) {
            return Ok(reply);
        }
        if items.len() <= 1 {
            return Err(InboxToolRefusal::new(
                "result_too_large",
                "One inbox entry is too large to list. Narrow the list with family, state or task_id.",
            ));
        }
        items.pop();
    }
}

/// The text a head reads for `reply`, the value [`InboxTools::call`] returned
/// for these `arguments`. The model gets this text, never the value as JSON.
pub fn render_reply(arguments: &Value, reply: &Value) -> String {
    match arguments["action"].as_str() {
        Some(LIST) => render_list(reply),
        Some(READ) => render_read(reply),
        Some(DND_SET) => {
            let mut text = format!(
                "Do-not-disturb is on until {}.",
                reply["until"].as_str().unwrap_or_default()
            );
            if let Some(replaced) = reply["replaced_until"].as_str() {
                text.push_str(&format!(" It replaces the earlier end, {replaced}."));
            }
            text
        }
        _ if reply["ended"] == true => {
            "Your do-not-disturb ended. Held notices arrive together; if the user has one on, when that ends.".to_string()
        }
        _ => "You had no do-not-disturb of your own on.".to_string(),
    }
}

fn render_list(reply: &Value) -> String {
    let items = reply["items"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or_default();
    let read = reply["read"].as_u64().unwrap_or_default();
    let unread = reply["unread"].as_u64().unwrap_or_default();
    if read + unread == 0 {
        return "Nothing in your inbox or your workers' inboxes matches.".to_string();
    }
    let held = reply["held"].as_u64().unwrap_or_default();
    let mut text = format!("{unread} unread, {read} already read");
    if held > 0 {
        text.push_str(&format!(", {held} held by do-not-disturb"));
    }
    text.push_str(". Newest first.");
    for item in items {
        let mut line = format!(
            "\n{} · {}",
            item["item_id"].as_str().unwrap_or_default(),
            origin(item)
        );
        if item["target"]["kind"] == "worker" {
            line.push_str(&format!(
                " · for worker {}",
                item["target"]["task_id"].as_str().unwrap_or_default()
            ));
        }
        line.push_str(&format!(
            " · {}",
            state_words(item["state"].as_str().unwrap_or_default())
        ));
        if item["held"] == true {
            line.push_str(" · held");
        }
        if item["read_at_ms"].is_i64() {
            line.push_str(" · already read");
        }
        line.push_str(&format!(" · {}", minute(item["created_at_ms"].as_i64())));
        text.push_str(&line);
    }
    if items.is_empty() {
        text.push_str("\nNo items on this page.");
    } else {
        text.push_str("\nRead one with inbox(action=\"read\", item_id=\"…\").");
    }
    if !reply["next"].is_null() {
        text.push_str("\nOlder items: call inbox again with these arguments:\n");
        text.push_str(&reply["next"].to_string());
    }
    text
}

fn render_read(reply: &Value) -> String {
    if let Some(page) = reply.get("result_page") {
        // The next page comes from calling this inbox tool again, so the shared
        // pager's own continuation notice and next-call arguments fit as they are.
        return crate::tool_result_pages::page_text(page);
    }
    let mut text = format!(
        "{} · {} · {}\n\n",
        reply["item_id"].as_str().unwrap_or_default(),
        origin(reply),
        minute(reply["created_at_ms"].as_i64())
    );
    if reply["rendered"] == false {
        text.push_str(
            "Prefrontal has no template for this notice, so its stored content follows.\n",
        );
    }
    text.push_str(reply["body"].as_str().unwrap_or_default());
    if let Some(more) = reply["further_unread_posts"]
        .as_u64()
        .filter(|more| *more > 0)
    {
        text.push_str(&format!(
            "\n\n{} in this room aren't shown.",
            plural(more as usize, "more unread post")
        ));
    }
    text
}

/// "peer message from BROCA", "flow digest from basal (github-events)".
/// Items from core itself name no sender.
fn origin(item: &Value) -> String {
    let family = item["family"].as_str().unwrap_or_default();
    let mut text = family.replace('_', " ");
    let principal = item["principal"].as_str().unwrap_or_default();
    let sender = item["sender"]
        .as_str()
        .unwrap_or_else(|| principal.strip_prefix("reserved:").unwrap_or(principal));
    if !sender.is_empty() && sender != "core" {
        text.push_str(&format!(" from {sender}"));
    }
    if let Some(source) = item["source"]
        .as_str()
        .filter(|source| !source.is_empty() && *source != family)
    {
        text.push_str(&format!(" ({source})"));
    }
    text
}

fn state_words(state: &str) -> &str {
    match state {
        "pending" => "waiting to be delivered",
        "in_flight" => "being delivered",
        "unconfirmed" => "sent, delivery not confirmed",
        "landed_summary" => "counted in a summary, not read",
        other => other,
    }
}

fn minute(ms: Option<i64>) -> String {
    ms.and_then(chrono::DateTime::from_timestamp_millis)
        .map(|time| time.format("%Y-%m-%d %H:%M UTC").to_string())
        .unwrap_or_default()
}

fn plural(count: usize, noun: &str) -> String {
    if count == 1 {
        format!("1 {noun}")
    } else {
        format!("{count} {noun}s")
    }
}

/// The list's state token: the item state, with a release's counted-only
/// landing reported as `landed_summary`.
fn list_state(item: &InboxItem) -> &str {
    match &item.state {
        ItemState::Landed if item.landing_kind.as_deref() == Some("summary") => "landed_summary",
        state => state.as_str(),
    }
}

fn attention_word(attention: Attention) -> &'static str {
    match attention {
        Attention::Wake => "wake",
        Attention::Ride => "ride",
        Attention::Silent => "silent",
    }
}

/// Metadata only: never the body, links or opaque notice data. The chat
/// projection preserves structured addresses separately from the source label.
fn list_entry(entry: &InboxListEntry) -> Value {
    let item = &entry.item;
    let target = match &item.target {
        InboxTarget::Head(id) => json!({"kind": "head", "id": id}),
        InboxTarget::Worker(id) => json!({"kind": "worker", "task_id": id}),
    };
    let mut row = json!({
        "item_id": item.item_id,
        "target": target,
        "principal": neutralize(&item.principal),
        "source": neutralize(&item.delegated_source),
        "family": neutralize(&item.family),
        "attention": attention_word(item.notice.attention),
        "state": list_state(item),
        "held": entry.held,
        "created_at_ms": item.created_at_ms,
        "deliver_after_ms": item.notice.deliver_after_ms,
        "expires_at_ms": item.notice.expires_at_ms,
        "terminal_at_ms": item.terminal_at_ms,
        "read_at_ms": item.read_at_ms,
    });
    if item.family == prefrontal_core_store::inbox::chat::FAMILY {
        if let Some(source) = super::chat::display_source(&item.source) {
            row["chat"] = source;
        }
    }
    row
}

#[cfg(test)]
mod render_tests {
    #[test]
    fn inbox_list_model_budget_recalculates_next_after_shortening_the_page() {
        use super::*;
        use crate::tool_result_pages as pages;
        let args = json!({"action":"list","family":"peer_message","limit":25});
        for sender in ["x\n".repeat(1100), "é".repeat(16_000)] {
            let items = vec![
                json!({"item_id":"in_one","sender":sender,"family":"peer_message"}),
                json!({"item_id":"in_two","sender":sender,"family":"peer_message"}),
            ];
            let first =
                bounded_list(items.clone(), (0, 2, 0), 0, args.as_object().unwrap()).unwrap();
            let shown = render_list(&first);
            assert!(pages::fits(&shown, pages::MAX_MODEL_VISIBLE_BYTES));
            assert_eq!(first["items"].as_array().unwrap().len(), 1);
            assert_eq!(first["next"]["offset"], 1);
            assert_eq!(first["next"]["family"], "peer_message");
            assert!(shown.ends_with(&first["next"].to_string()));
            let next = bounded_list(
                items[1..].to_vec(),
                (0, 2, 0),
                1,
                first["next"].as_object().unwrap(),
            )
            .unwrap();
            assert!(pages::fits(
                &render_list(&next),
                pages::MAX_MODEL_VISIBLE_BYTES
            ));
            assert_eq!(next["items"][0]["item_id"], "in_two");
            assert!(next["next"].is_null());
        }
    }
    use super::*;

    fn item(id: &str, family: &str, principal: &str, state: &str, held: bool) -> Value {
        json!({"item_id": id, "target": {"kind": "head", "id": "agent_a"}, "principal": principal,
            "source": family, "family": family, "attention": "wake", "state": state, "held": held,
            "created_at_ms": 1_793_380_128_864_i64, "deliver_after_ms": null, "expires_at_ms": null,
            "terminal_at_ms": null, "read_at_ms": null})
    }

    /// A read item still waiting to be delivered stays listed, but neither the
    /// header nor its line calls it unread, so a head doesn't read or answer it twice.
    #[test]
    fn list_marks_a_read_item_that_still_waits_for_delivery() {
        let mut read = item(
            "inbox-item-read",
            "peer_message",
            "agent_b",
            "pending",
            false,
        );
        read["sender"] = json!("LAKE");
        read["read_at_ms"] = json!(1_793_380_200_000_i64);
        let unread = item(
            "inbox-item-new",
            "peer_message",
            "agent_b",
            "pending",
            false,
        );
        let text = render_reply(
            &json!({"action": "list"}),
            &json!({"items": [read.clone()], "read": 1, "unread": 0}),
        );
        assert!(
            text.starts_with("0 unread, 1 already read. Newest first."),
            "{text}"
        );
        assert!(
            text.contains("\ninbox-item-read · peer message from LAKE · waiting to be delivered · already read · "),
            "{text}"
        );
        let text = render_reply(
            &json!({"action": "list"}),
            &json!({"items": [read, unread], "read": 1, "unread": 1}),
        );
        assert!(
            text.starts_with("1 unread, 1 already read. Newest first."),
            "{text}"
        );
        assert!(
            !text.contains(
                "\ninbox-item-new · peer message · waiting to be delivered · already read"
            ),
            "{text}"
        );
    }

    /// The list shows readable metadata, one line per item with an id the model can pass to read.
    #[test]
    fn list_renders_page_as_metadata_lines() {
        let room = item(
            "inbox-item-room",
            "room_post",
            "core",
            "landed_summary",
            false,
        );
        let mut peer = item(
            "inbox-item-peer",
            "peer_message",
            "agent_b",
            "pending",
            true,
        );
        peer["sender"] = json!("BROCA");
        let mut digest = item(
            "inbox-item-digest",
            "flow_digest",
            "reserved:basal",
            "pending",
            false,
        );
        digest["source"] = json!("github-events");
        digest["target"] = json!({"kind": "worker", "task_id": "bg_1"});
        let text = render_reply(
            &json!({"action": "list"}),
            &json!({"items": [digest, peer, room], "unread": 3, "read": 0, "held": 1}),
        );
        let shown_ids = text
            .lines()
            .filter_map(|line| line.split_once(" · "))
            .map(|(id, _)| id)
            .collect::<Vec<_>>();
        let expected_ids = ["inbox-item-digest", "inbox-item-peer", "inbox-item-room"];
        assert_eq!(shown_ids, expected_ids);
        assert!(!text.contains('{') && !text.contains("\\\""), "{text}");
        assert!(
            text.starts_with("3 unread, 0 already read, 1 held by do-not-disturb. Newest first."),
            "{text}"
        );
        assert!(
            text.contains(
                "\ninbox-item-room · room post · counted in a summary, not read · 2026-10-30 "
            ),
            "{text}"
        );
        assert!(
            text.contains(
                "\ninbox-item-peer · peer message from BROCA · waiting to be delivered · held · "
            ),
            "{text}"
        );
        assert!(text.contains("\ninbox-item-digest · flow digest from basal (github-events) · for worker bg_1 · waiting to be delivered · "), "{text}");
        assert!(
            text.ends_with("\nRead one with inbox(action=\"read\", item_id=\"…\")."),
            "{text}"
        );
        assert_eq!(
            render_reply(&json!({"action": "list"}), &json!({"items": []})),
            "Nothing in your inbox or your workers' inboxes matches."
        );
    }

    #[test]
    fn read_and_dnd_replies_render_as_text() {
        let mut read = item(
            "inbox-item-peer",
            "peer_message",
            "agent_b",
            "landed",
            false,
        );
        read["sender"] = json!("BROCA");
        read["body"] = json!("BROCA → ALF: found it.");
        read["rendered"] = json!(true);
        read["further_unread_posts"] = json!(2);
        let text = render_reply(
            &json!({"action": "read", "item_id": "inbox-item-peer"}),
            &read,
        );
        assert!(
            text.starts_with("inbox-item-peer · peer message from BROCA · 2026-10-30 "),
            "{text}"
        );
        assert!(
            text.contains(
                "\n\nBROCA → ALF: found it.\n\n2 more unread posts in this room aren't shown."
            ),
            "{text}"
        );
        assert_eq!(
            render_reply(
                &json!({"action": "dnd_set", "minutes": 30}),
                &json!({"until": "2026-11-03T21:00:00Z", "replaced_until": null})
            ),
            "Do-not-disturb is on until 2026-11-03T21:00:00Z."
        );
        assert_eq!(
            render_reply(&json!({"action": "dnd_end"}), &json!({"ended": true})),
            "Your do-not-disturb ended. Held notices arrive together; if the user has one on, when that ends."
        );
    }
}
