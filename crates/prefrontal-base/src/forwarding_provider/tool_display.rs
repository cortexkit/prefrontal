use cortexkit_role_tool_display::{FieldKind, RecordSchema};
use cortexkit_role_tool_provider::views::ViewTool;
use serde::{Deserialize, Serialize};
use serde_json::json;

mod history;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ViewManifest {
    pub record_schema: RecordSchema,
    pub reads: Vec<serde_json::Value>,
    pub template: serde_json::Value,
    /// Raised each time a pin's template is replaced. The app server keeps a
    /// pin's record schema and reads forever and takes a new template only with
    /// a higher revision (tool-provider contract §2.1). Omitted when 0, so a
    /// view that never changed its template serializes as it always did.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub template_revision: u64,
    /// The tool definition behind the view's pin. A display server checks a
    /// view's templates against this input schema when the pin isn't in the
    /// catalog it reads from this provider (tool-display §6): `ask` is pinned
    /// by runners from the head plan, outside the forwarding catalog. The
    /// tool member is also part of the comparison against a kept view.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool: Option<ViewTool>,
}

fn is_zero(value: &u64) -> bool {
    *value == 0
}

// Tool views ship with templates validated by the Occipital app server's checker.
pub const SERVE_TOOL_VIEWS: bool = true;

macro_rules! embedded_view {
    ($name:literal) => {{
        static VIEW: std::sync::LazyLock<ViewManifest> = std::sync::LazyLock::new(|| {
            serde_json::from_str(include_str!(concat!(
                "../../../prefrontal-core-module/views/",
                $name,
                ".json"
            )))
            .expect("an embedded tool view is valid JSON; its test pins it")
        });
        &*VIEW
    }};
}

fn embedded_manifest(tool: &str) -> Option<&'static ViewManifest> {
    Some(match tool {
        "ask" => embedded_view!("ask"),
        "peer_send" => embedded_view!("peer_send"),
        "room" => embedded_view!("room"),
        _ => return None,
    })
}

pub fn record_schema(tool: &str) -> Option<RecordSchema> {
    if let Some(view) = embedded_manifest(tool) {
        return Some(view.record_schema.clone());
    }
    use FieldKind::{Code, Id, Integer};
    let fields: &[(&str, FieldKind)] = match tool {
        "work" => &[
            ("workId", Id),
            ("executionId", Id),
            ("campaignId", Id),
            ("action", Code),
            ("state", Code),
            ("model", Id),
            ("serviceTier", Code),
            ("iq", Integer),
            ("eq", Integer),
            ("score", Integer),
            ("listed", Integer),
        ],
        "board" => &[
            ("verb", Code),
            ("laneIds", Id),
            ("itemIds", Id),
            ("opsApplied", Integer),
            ("opsRefused", Integer),
        ],
        _ => return None,
    };
    Some(RecordSchema::new(
        format!("core.{tool}"),
        1,
        fields
            .iter()
            .map(|(name, kind)| ((*name).into(), *kind))
            .collect(),
    ))
}

fn view_manifest(tool: &str) -> Option<ViewManifest> {
    if let Some(view) = embedded_manifest(tool) {
        return Some(view.clone());
    }
    Some(ViewManifest {
        record_schema: record_schema(tool)?,
        reads: vec![],
        template: json!({}),
        template_revision: 0,
        tool: None,
    })
}

pub fn views(pins: &[String]) -> std::collections::BTreeMap<String, serde_json::Value> {
    pins.iter()
        .map(|wire| {
            (
                wire.clone(),
                history::view(wire)
                    .cloned()
                    .unwrap_or_else(|| json!("unknown")),
            )
        })
        .collect()
}

pub fn answer_views(arguments: &Value) -> Result<Value, subc_protocol::ErrorBody> {
    let invalid =
        |field: &str| crate::tool_provider_errors::invalid_request(field, "invalid view pins");
    let pins = arguments["pins"]
        .as_array()
        .filter(|pins| pins.len() <= 64)
        .ok_or_else(|| invalid("pins"))?;
    let pins = pins
        .iter()
        .enumerate()
        .map(|(index, pin)| {
            let field = format!("pins[{index}]");
            let pin = pin.as_str().ok_or_else(|| invalid(&field))?;
            subc_protocol::tool_call::validate_schema_pin(pin).map_err(|_| invalid(&field))?;
            Ok(pin.to_owned())
        })
        .collect::<Result<Vec<_>, subc_protocol::ErrorBody>>()?;
    Ok(json!({"views": views(&pins)}))
}

use cortexkit_role_tool_display::{DisplayKind, DisplayLimits, DisplayWrite, DESCRIBE_GROUP};
use serde_json::{Map, Value};
use std::sync::{Arc, Mutex};
use std::time::Instant;

#[derive(Clone)]
pub struct Capture {
    tool: String,
    write: DisplayWrite,
    started: Instant,
    facts: Arc<Mutex<Map<String, Value>>>,
    ask_options: Option<Arc<[Option<String>]>>,
}

tokio::task_local! {
    static CURRENT: Capture;
}

impl Capture {
    pub fn new(runner: &subc_protocol::Principal, call: &Value) -> Option<Self> {
        Self::for_call(
            runner,
            call["name"].as_str()?,
            &call["arguments"],
            call["call_key"].as_str()?,
            call["schema_pin"].as_str()?,
        )
    }

    pub fn for_call(
        runner: &subc_protocol::Principal,
        tool: &str,
        args: &Value,
        call_key: &str,
        schema_pin: &str,
    ) -> Option<Self> {
        record_schema(tool)?;
        let ask_options =
            (tool == "ask" && args["action"].as_str().unwrap_or("create") == "create").then(|| {
                // Core drops blank choices, but the template indexes the original input.
                args["options"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .map(|value| {
                        value
                            .as_str()
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .map(str::to_owned)
                    })
                    .collect()
            });
        let capture = Self {
            tool: tool.into(),
            write: new_write(DisplayKind::Record, runner, call_key, schema_pin)?,
            started: Instant::now(),
            facts: Arc::new(Mutex::new(Map::new())),
            ask_options,
        };
        let (field, default) = if tool == "board" {
            ("verb", "")
        } else {
            ("action", if tool == "ask" { "create" } else { "" })
        };
        let action = args[field].as_str().unwrap_or(default);
        if (tool == "ask"
            && ["create", "update", "dismiss", "append", "list", "read"].contains(&action))
            || (tool == "board" && ["show", "update"].contains(&action))
            || (tool == "room"
                && [
                    "create", "invite", "join", "post", "leave", "adjourn", "list",
                ]
                .contains(&action))
            || tool == "work"
        {
            capture.insert(field, json!(action));
        }
        if tool == "room" && !matches!(action, "list" | "create") {
            if let Some(id) = args["room_id"].as_str().filter(|id| id.starts_with("rm_")) {
                capture.insert("roomId", json!(id));
            }
        }
        Some(capture)
    }

    fn insert(&self, field: &str, value: Value) {
        let Some(schema) = record_schema(&self.tool) else {
            return;
        };
        if !schema
            .fields
            .get(field)
            .is_some_and(|kind| kind.validate(&value))
        {
            return;
        }
        if let Ok(mut facts) = self.facts.lock() {
            facts.insert(field.into(), value);
        }
    }

    pub async fn scope<F: std::future::Future>(&self, future: F) -> F::Output {
        CURRENT.scope(self.clone(), future).await
    }

    pub fn finish(mut self, outcome: &subc_client_rs::HandlerOutcome) -> Option<DisplayWrite> {
        use subc_client_rs::HandlerOutcome;
        let code = match outcome {
            HandlerOutcome::Error { code, .. } | HandlerOutcome::ErrorWithDetail { code, .. } => {
                Some(code.as_str())
            }
            _ => None,
        };
        if let Some(code) = code {
            self.error(code);
        }
        self.write.body = self.facts.lock().ok()?.clone();
        self.write.body.entry("outcome").or_insert(json!("success"));
        self.write.body.insert(
            "durationMs".into(),
            json!(self.started.elapsed().as_millis().min(i64::MAX as u128) as i64),
        );
        cortexkit_role_tool_display::schema::validate_record(
            &self.write.body,
            &record_schema(&self.tool)?,
        )
        .ok()?;
        Some(self.write)
    }

    fn error(&self, code: &str) {
        let reason = match code {
            "invalid_argument" | "invalid_arguments" | "invalid_request" | "invalid_params" => {
                "invalid_arguments"
            }
            "not_found" | "unknown_id" | "unknown_work_item" => "not_found",
            "no_route" | "route_gone" | "unknown_module" | "module_unavailable" => "no_route",
            _ => "refused",
        };
        if let Ok(mut facts) = self.facts.lock() {
            facts.insert("outcome".into(), json!("error"));
            facts.insert("reason".into(), json!(reason));
        }
    }
}

pub fn note_error(code: &str) {
    let _ = CURRENT.try_with(|capture| {
        if code == "refused"
            && capture
                .facts
                .lock()
                .ok()
                .is_some_and(|facts| facts.contains_key("outcome"))
        {
            return;
        }
        capture.error(code);
    });
}

fn field(name: &str, value: Value) {
    let _ = CURRENT.try_with(|capture| capture.insert(name, value));
}

pub fn note_peer_send(agent: Option<&str>, message_id: &str, held: bool) {
    let _ = CURRENT.try_with(|capture| {
        if capture.tool != "peer_send" {
            return;
        }
        if let Some(agent) = agent {
            capture.insert("toAgent", json!(agent));
        }
        capture.insert("messageId", json!(message_id));
        capture.insert("state", json!(if held { "held" } else { "sent" }));
    });
}

pub fn ask_completion_call() -> Option<prefrontal_core_store::AskCompletionCall> {
    CURRENT
        .try_with(|capture| {
            Some(prefrontal_core_store::AskCompletionCall {
                options: capture.ask_options.as_ref()?.to_vec(),
                origin: prefrontal_core_store::AskCompletionOrigin {
                    runner_json: serde_json::to_string(&capture.write.runner).ok()?,
                    call_key: capture.write.call_key.clone(),
                    schema_pin: capture.write.schema_pin.clone(),
                },
            })
        })
        .ok()
        .flatten()
}

fn ask_completion_write(
    completion: prefrontal_core_store::AskToolCompletion,
) -> Option<DisplayWrite> {
    let mut body = Map::from_iter([
        ("outcome".into(), json!("success")),
        ("state".into(), json!(completion.state)),
        ("durationMs".into(), json!(0)),
    ]);
    if let Some(option) = completion.option_index {
        body.insert("option".into(), json!(option));
    }
    if let Some(answered) = completion.answered {
        body.insert("answered".into(), json!(answered));
    }
    cortexkit_role_tool_display::schema::validate_record(&body, &record_schema("ask")?).ok()?;
    let origin = completion.origin;
    Some(DisplayWrite::new(
        serde_json::from_str(&origin.runner_json).ok()?,
        origin.call_key,
        DisplayKind::Completion,
        origin.schema_pin,
        body,
    ))
}

pub fn drain_ask_completions(context: &crate::core_context::CoreContext) {
    drain_ask_completions_to(&context.store, || {
        Arc::new(core_port(
            &context.connection_file,
            Arc::clone(&context.catalog_consumer),
        ))
    });
}

/// Claim one batch and schedule its display writes on the local port. An empty
/// batch never opens a port, and a claimed completion is not drained again.
pub fn drain_ask_completions_to(
    store: &prefrontal_core_store::AlfonsoCoreStore,
    open_port: impl FnOnce() -> Arc<dyn DisplayPort>,
) -> usize {
    let completions = match store.claim_ask_tool_completions(64) {
        Ok(completions) => completions,
        Err(_) => {
            eprintln!("[prefrontal-core] tool views: couldn't claim closed asks for their display records; the next ask pass retries");
            return 0;
        }
    };
    let count = completions.len();
    if !completions.is_empty() {
        let port = open_port();
        for completion in completions {
            after_reply(Arc::clone(&port), ask_completion_write(completion));
        }
    }
    count
}

pub fn note_room(room_id: Option<&str>, post_seq: impl FnOnce() -> Option<i64>) {
    let _ = CURRENT.try_with(|capture| {
        if capture.tool != "room" {
            return;
        }
        if let Some(room_id) = room_id {
            capture.insert("roomId", json!(room_id));
        }
        if let Some(seq) = post_seq() {
            capture.insert("seq", json!(seq));
        }
    });
}

pub fn note_ask(input: &Value) {
    let request = &input["request"];
    for id in [
        &request["id"],
        &request["requestID"],
        &input["request_id"],
        &input["result"]["requestID"],
    ] {
        if id.is_string() {
            field("askId", id.clone());
            break;
        }
    }
    if let Some(questions) = request["questions"].as_array() {
        field("formQuestions", json!(questions.len()));
    } else if let Some(rounds) = request["rounds"].as_array() {
        field(
            "formQuestions",
            json!(rounds
                .iter()
                .filter_map(|round| round["questions"].as_array())
                .map(Vec::len)
                .sum::<usize>()),
        );
    }
    if let Some(asks) = input["asks"].as_array() {
        field("listed", json!(asks.len()));
    }
    if let Some(status) = input["status"].as_str() {
        if !matches!(status, "resolved" | "updated" | "unchanged")
            && !(status == "already_resolved" && input["operation"] == "dismiss")
        {
            note_error(status);
        }
    }
}

pub fn note_work(value: &Value) {
    if value["ok"] == false {
        note_error(value["code"].as_str().unwrap_or("refused"));
    }
    for (source, target) in [
        ("workItemId", "workId"),
        ("workItemID", "workId"),
        ("backgroundTaskId", "executionId"),
        ("executionId", "executionId"),
        ("campaignId", "campaignId"),
        ("campaignID", "campaignId"),
        ("serviceTier", "serviceTier"),
        ("iq", "iq"),
        ("eq", "eq"),
        ("score", "score"),
    ] {
        if let Some(value) = value.get(source) {
            field(target, value.clone());
        }
    }
    if let Some(id) = value["id"].as_str() {
        if id.starts_with("wi_") {
            field("workId", json!(id));
        } else if id.starts_with("bg_") {
            field("executionId", json!(id));
        } else if id.starts_with("ct_") {
            field("campaignId", json!(id));
        }
    }
    if let Some(state) = value["state"]
        .as_str()
        .or(value["status"].as_str())
        .or(value["taskState"].as_str())
    {
        let state = match state {
            "starting" | "detached_pending" => "pending",
            "completing" | "detached_running" => "running",
            "completed" => "delivered",
            other => other,
        };
        if [
            "pending",
            "running",
            "paused",
            "delivered",
            "settled",
            "rejected",
            "discarded",
            "cancelled",
        ]
        .contains(&state)
        {
            field("state", json!(state));
        }
    }
    if value["pausedStatus"].is_string() {
        field("state", json!("paused"));
    }
    if let Some(model) = value["model"]
        .as_str()
        .filter(|model| model.contains('/') && model.contains(':'))
    {
        field("model", json!(model));
    } else if let (Some(provider), Some(model), Some(variant)) = (
        value["model"]["provider"].as_str(),
        value["model"]["id"].as_str(),
        value["model"]["variant"].as_str(),
    ) {
        field("model", json!(format!("{provider}/{model}:{variant}")));
    }
    if let (Some(provider), Some(model), Some(variant)) = (
        value["selectedModel"]["providerID"].as_str(),
        value["selectedModel"]["modelID"].as_str(),
        value["selectedModel"]["variant"].as_str(),
    ) {
        field("model", json!(format!("{provider}/{model}:{variant}")));
    }
    for name in ["modelJson", "routingJson"] {
        if let Some(parsed) = value[name]
            .as_str()
            .and_then(|text| serde_json::from_str::<Value>(text).ok())
        {
            if name == "modelJson" {
                note_work(&json!({"model":parsed}));
            } else {
                note_work(&parsed["requirements"]);
            }
        }
    }
    for name in [
        "item",
        "workItem",
        "task",
        "execution",
        "newestExecution",
        "value",
    ] {
        if value[name].is_object() {
            note_work(&value[name]);
        }
    }
    for name in ["items", "workItems", "campaigns"] {
        if let Some(items) = value[name].as_array() {
            field("listed", json!(items.len()));
        }
    }
    if value["waitingOnly"] == true {
        if let Some(rows) = value["waiting_on_you"].as_array() {
            field("listed", json!(rows.len()));
        }
    } else if let (Some(epics), Some(leaves)) = (
        value["epics"].as_array(),
        value["standaloneLeaves"].as_array(),
    ) {
        field("listed", json!(epics.len() + leaves.len()));
    }
}

pub fn note_board(args: &Value, reply: &Value) {
    let operations = args["ops"].as_array();
    for (field_name, key) in [("laneIds", "lane"), ("itemIds", "item")] {
        let mut ids = std::collections::BTreeSet::new();
        for op in operations.into_iter().flatten() {
            if let Some(id) = op[key].as_str() {
                ids.insert(id.to_owned());
            }
        }
        for result in reply["update"]["results"].as_array().into_iter().flatten() {
            if key == "lane" && matches!(result["op"].as_str(), Some("lane" | "item")) {
                if let Some(id) = result["result"]["blockId"].as_str() {
                    ids.insert(id.to_owned());
                }
            }
            if key == "item" {
                for item in result["result"]["items"].as_array().into_iter().flatten() {
                    if let Some(id) = item["id"].as_str() {
                        ids.insert(id.to_owned());
                    }
                }
            }
        }
        if !ids.is_empty() {
            field(
                field_name,
                json!(ids.into_iter().take(64).collect::<Vec<_>>()),
            );
        }
    }
    if reply.get("error").is_some() {
        note_error("refused");
    }
    if let Some(results) = reply["update"]["results"].as_array() {
        let refused = results
            .iter()
            .filter(|result| result.get("refused").is_some())
            .count();
        field("opsApplied", json!(results.len() - refused));
        field("opsRefused", json!(refused));
        if refused > 0 {
            let _ = CURRENT.try_with(|capture| {
                if let Ok(mut facts) = capture.facts.lock() {
                    facts.insert("outcome".into(), json!("partial"));
                    facts.remove("reason");
                }
            });
        }
    }
}

#[async_trait::async_trait]
pub trait DisplayPort: Send + Sync {
    async fn server(&self) -> Option<DisplayServer>;
    async fn request(
        &self,
        module: &str,
        request: Value,
    ) -> Result<Value, subc_client_rs::CallError>;
}

/// A tool display provider and its limits for one catalog snapshot.
#[derive(Clone)]
pub struct DisplayServer {
    module: String,
    limits: Arc<tokio::sync::Mutex<Option<Arc<DisplayLimits>>>>,
}

impl DisplayServer {
    pub fn new(module: String) -> Self {
        Self {
            module,
            limits: Default::default(),
        }
    }

    async fn limits(&self, port: &dyn DisplayPort) -> Option<Arc<DisplayLimits>> {
        // Hold the lock through a cache miss so concurrent writes share one describe.
        let mut cached = self.limits.lock().await;
        if let Some(limits) = cached.as_ref() {
            return Some(limits.clone());
        }
        let describe = port
            .request(&self.module, json!({"name":"role.describe","arguments":{}}))
            .await
            .ok()?;
        let limits = Arc::new(
            serde_json::from_value::<DisplayLimits>(describe.get(DESCRIBE_GROUP)?.clone()).ok()?,
        );
        *cached = Some(limits.clone());
        Some(limits)
    }
}

struct SubcDisplayPort {
    connection_file: std::path::PathBuf,
    catalog_consumer: crate::catalog_follower::CatalogSlot,
}

#[async_trait::async_trait]
impl DisplayPort for SubcDisplayPort {
    async fn server(&self) -> Option<DisplayServer> {
        crate::catalog_follower::tool_display_server(&self.connection_file, &self.catalog_consumer)
            .await
            .ok()
            .flatten()
    }

    async fn request(
        &self,
        module: &str,
        request: Value,
    ) -> Result<Value, subc_client_rs::CallError> {
        crate::catalog_follower::call_display(
            &self.connection_file,
            &self.catalog_consumer,
            module,
            "tool-display",
            request,
            std::time::Duration::from_secs(5),
        )
        .await
    }
}

pub fn new_write(
    kind: DisplayKind,
    runner: &subc_protocol::Principal,
    key: &str,
    pin: &str,
) -> Option<DisplayWrite> {
    subc_protocol::tool_call::validate_call_key(key).ok()?;
    subc_protocol::tool_call::validate_schema_pin(pin).ok()?;
    // Bridge the attested route principal, not the session identity core runs as.
    let runner = crate::inbox::wake::display_principal(runner).ok()?;
    Some(DisplayWrite::new(runner, key, kind, pin, Map::new()))
}

pub fn core_port(
    connection_file: &std::path::Path,
    catalog_consumer: crate::catalog_follower::CatalogSlot,
) -> impl DisplayPort + use<> {
    SubcDisplayPort {
        connection_file: connection_file.to_owned(),
        catalog_consumer,
    }
}

pub fn display_server(modules: &[Value]) -> Option<&str> {
    let mut servers = modules.iter().filter(|module| {
        module
            .pointer("/capabilities/provides")
            .and_then(Value::as_array)
            .is_some_and(|capabilities| {
                capabilities
                    .iter()
                    .any(|value| value == cortexkit_role_tool_display::TOOL_DISPLAY_CAPABILITY)
            })
    });
    let module = servers.next()?;
    if servers.next().is_some() {
        return None;
    }
    module["module_id"].as_str()
}

pub async fn write_record(port: &dyn DisplayPort, write: DisplayWrite) -> Option<()> {
    use cortexkit_role_tool_display::{validate_write, WriteReply};
    let server = port.server().await?;
    let limits = server.limits(port).await?;
    validate_write(&write, &limits).ok()?;
    let request = json!({"name":cortexkit_role_tool_display::DISPLAY_WRITE,"arguments":write});
    let frame = serde_json::to_vec(&request).ok()?;
    if frame.len() + subc_protocol::HEADER_LEN
        >= cortexkit_role_tool_display::MAX_WRITE_FRAME_BYTES as usize
    {
        return None;
    }
    match port.request(&server.module, request).await {
        Ok(reply) => serde_json::from_value::<WriteReply>(reply).ok().map(|_| ()),
        Err(subc_client_rs::CallError::Module(error)) if error.code == "display_too_large" => {
            let mut cached = server.limits.lock().await;
            if cached
                .as_ref()
                .is_some_and(|current| Arc::ptr_eq(current, &limits))
            {
                *cached = None;
            }
            None
        }
        Err(_) => None,
    }
}

pub fn after_reply(port: Arc<dyn DisplayPort>, write: Option<DisplayWrite>) {
    // tool-display 0.1.1 §7 keeps writes off the reply path; it does not require
    // frame ordering. The completed outcome never awaits or depends on this task.
    if let Some(write) = write {
        tokio::spawn(async move {
            let _ = write_record(port.as_ref(), write).await;
        });
    }
}

#[cfg(test)]
mod tests;
