//! A quick session opened from the person's app, against the real service and
//! the real Prefrontal. It's a chat that belongs to no Fonso, which is one of
//! the person's long-lived agents.
//!
//! The runner is a stand-in, but the service launched and attested it, and it
//! does what the real runners do before they accept a chat's first message: it
//! refuses a scope without a folder, then reads every provider the plan names
//! under the chat's scope, with its own identity. So a scope that names no
//! carrier or no folder, or a refusal of the runner inside Prefrontal, stops
//! the chat here as it does on a person's computer.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use cortexkit_role_compaction::{COMPACTION_PROVIDES, COMPACTION_RUNNER_PROVIDES};
use cortexkit_role_llm_runner::baseline::PendingChange;
use cortexkit_role_llm_runner::delivery_order::{
    self, plan_senders, template_digest, Mode, PlanSender, Template, TemplateUse,
};
use cortexkit_role_llm_runner::session_change::{RefreshReply, RefreshRequest};
use cortexkit_role_tool_provider::SESSION_NOTICES_V1;
use prefrontal_core_module::persona_selection_test_support::package_pin;
use serde_json::{json, Value};
use subc_protocol::manifest::{
    CapabilityDeclarations, Concurrency, ExecutionMode, ManagementOperation,
    ManagementOperationKind, ModuleManifest, ProviderRole, Tool, TrustTier,
};
use subc_protocol::scope::ScopeStamp;
use subc_protocol::session::{ModuleControlRequest, ModuleControlResponse};
use subc_protocol::{
    BindIdentity, Flags, Frame, FrameType, Principal, Priority, RouteTarget, PROTOCOL_VERSION,
};
use subc_transport::{read_frame, write_frame};
use tokio::net::TcpStream;
use tokio::sync::{oneshot, Mutex as AsyncMutex};
use tokio::time::Instant;

use crate::common::host_rig::{
    hello_supervised_stand_in, llm_runner_manifest_for, spawn_single_root_entorhinal_with_packages,
    tool_role_catalog_reply, HostState, Rig, RoutedCatalogRequest, SupervisedIdentity,
    E2E_SINGLE_ROOT_PROJECT_ID, ROUTING_PROVIDER_MODULE_ID,
};
use crate::common::{
    connect_consumer, control_rpc, head_runner, raw_route_frame_with_read_timeout,
    setup_route_open_with_identity, wait_for_catalog, TestRoute, MODULE_ID, OPERATOR_APP_HARNESS,
    ROUTE_SESSION, SETUP_TIMEOUT,
};

const CONTEXT: &str = "magic-context";
const CODE_TOOLS: &str = "aft";
/// The module that serves the person's apps.
const APP_SERVER: &str = "occipital";

const SESSION_ROOT: &str = "@cortexkit/persona-session";
const CHAT: &str = "@cortexkit/persona-session-chat";
const CODE: &str = "@cortexkit/persona-session-code";
const CODE_WEB: &str = "@cortexkit/persona-session-code-web";
const CHAT_TEXT: &str = "Fixture text of the Chat persona.";
const CODE_TEXT: &str = "Fixture text of the Code persona.";
const WEB_TEXT: &str = "Fixture text of the Code and web persona.";

/// The tools of the fake Agent Foundational Toolkit module: exactly what the Code persona asks
/// for, one tool for each capability.
const REPOSITORY_TOOLS: &[(&str, &[&str])] = &[
    ("bash", &["shell.exec/v1"]),
    ("edit", &["code.edit/v1"]),
    ("glob", &["code.files/v1"]),
    ("inspect", &["code.diagnostics/v1"]),
    ("outline", &["code.outline/v1"]),
    ("read", &["code.read/v1"]),
    ("search", &["code.search/v1"]),
];
/// What Magic Context writes into a chat that is nearly full.
const FULL_CHAT_TEMPLATE: &str = "context.full.v1";
const FULL_CHAT_TEXT: &str = "This chat is nearly full.";
const CONTEXT_TOOLS: [&str; 3] = ["ctx_expand", "ctx_keep", "ctx_reduce"];

/// Opening a chat reads each provider twice, once for the plan and once by the
/// runner, on a debug build that shares its computer with other tests.
const OPEN_WAIT: Duration = Duration::from_secs(60);

type Reply = Result<Value, Value>;
type Serving = Pin<Box<dyn Future<Output = Reply> + Send>>;

fn refusal(code: &str, message: impl Into<String>) -> Value {
    json!({"code": code, "message": message.into()})
}

/// A route as the service bound it to a stand-in.
#[derive(Clone)]
struct BoundRoute {
    identity: BindIdentity,
    /// Who opened the route, as the service attests it.
    principal: Option<Principal>,
    scope: Option<ScopeStamp>,
}

/// Serve a registered module's wire. Each request runs in its own task,
/// because the runner calls other modules before it answers.
fn serve(
    stream: TcpStream,
    answer: impl Fn(BoundRoute, Value) -> Serving + Send + Sync + 'static,
) -> oneshot::Sender<()> {
    let (mut reader, writer) = stream.into_split();
    let writer = Arc::new(AsyncMutex::new(writer));
    let answer = Arc::new(answer);
    let (stop, mut stopped) = oneshot::channel();
    tokio::spawn(async move {
        let mut routes = BTreeMap::new();
        loop {
            let frame = tokio::select! {
                _ = &mut stopped => return,
                frame = read_frame(&mut reader) => match frame {
                    Ok(Some(frame)) => frame,
                    _ => return,
                },
            };
            let respond = move |ty, body| {
                Frame::build_with_version(
                    frame.header.ver,
                    ty,
                    Flags::new(false, Priority::Interactive, false),
                    frame.header.channel,
                    frame.header.epoch,
                    frame.header.corr,
                    body,
                )
                .unwrap()
            };
            match frame.header.ty {
                FrameType::Ping => {
                    let pong = respond(FrameType::Pong, Vec::new());
                    if write_frame(&mut *writer.lock().await, &pong).await.is_err() {
                        return;
                    }
                }
                FrameType::Request if frame.header.channel == 0 => {
                    let Ok(control) = serde_json::from_slice(&frame.body) else {
                        continue;
                    };
                    if let ModuleControlRequest::RouteBind {
                        route_channel,
                        epoch,
                        identity,
                        principal,
                        scope,
                        ..
                    } = control
                    {
                        routes.insert(
                            (route_channel, epoch),
                            BoundRoute {
                                identity,
                                principal,
                                scope,
                            },
                        );
                    }
                    let ack = serde_json::to_vec(&ModuleControlResponse::RouteBindAck {}).unwrap();
                    let ack = respond(FrameType::Response, ack);
                    if write_frame(&mut *writer.lock().await, &ack).await.is_err() {
                        return;
                    }
                }
                FrameType::Request => {
                    let route = routes[&(frame.header.channel, frame.header.epoch)].clone();
                    let request = serde_json::from_slice(&frame.body).unwrap();
                    let writer = Arc::clone(&writer);
                    let answer = Arc::clone(&answer);
                    tokio::spawn(async move {
                        let (ty, body) = match answer(route, request).await {
                            Ok(body) => (FrameType::Response, body),
                            Err(body) => (FrameType::Error, body),
                        };
                        let frame = respond(ty, serde_json::to_vec(&body).unwrap());
                        // A closed connection only means that the test ended.
                        let _ = write_frame(&mut *writer.lock().await, &frame).await;
                    });
                }
                _ => {}
            }
        }
    });
    stop
}

fn management(operations: &[&str]) -> ProviderRole {
    ProviderRole::ManagementSurface {
        concurrency: Concurrency::ModuleManaged,
        operations: operations
            .iter()
            .map(|name| ManagementOperation {
                name: (*name).into(),
                kind: ManagementOperationKind::Mutate,
                description: None,
            })
            .collect(),
        config_schema: json!({"type": "object"}),
        observability: Vec::new(),
        identity_scope: Vec::new(),
    }
}

fn manifest(module: &str, capabilities: &[&str], roles: Vec<ProviderRole>) -> ModuleManifest {
    ModuleManifest::builder(module, "0.0.0")
        .trust_tier(Some(TrustTier::FirstParty))
        .protocol_ver(PROTOCOL_VERSION)
        .capabilities(Some(CapabilityDeclarations {
            provides: capabilities.iter().map(|name| (*name).into()).collect(),
            requires: Vec::new(),
            must_never_reach: Vec::new(),
        }))
        .provides(roles)
        .build()
}

fn tool_module_manifest(
    module: &str,
    tools: &[&str],
    capabilities: &[&str],
    operations: &[&str],
) -> ModuleManifest {
    let tools = tools
        .iter()
        .map(|name| Tool {
            name: (*name).into(),
            description: Some(format!("Fixture {name}")),
            execution_mode: ExecutionMode::Pure,
            schema: json!({"type": "object"}),
        })
        .collect();
    let mut provides = vec!["tool-provider/v1", "scope-workdir/v1", "bind-no-project/v1"];
    provides.extend(capabilities);
    manifest(
        module,
        &provides,
        vec![
            ProviderRole::ToolProvider {
                tools,
                identity_scope: Vec::new(),
                concurrency: Concurrency::ModuleManaged,
                emits_push: false,
                sub_supervises: false,
            },
            management(operations),
        ],
    )
}

/// Every module beside Prefrontal that a quick session needs. The service
/// launches a stand-in for each, so it can vouch for all of them.
fn stand_in_manifests(runner: &str, chat_views_can_forget: bool) -> Vec<ModuleManifest> {
    let repository: Vec<_> = REPOSITORY_TOOLS.iter().map(|(name, _)| *name).collect();
    let mut host = llm_runner_manifest_for(runner);
    let declared = host.capabilities.as_mut().unwrap();
    declared.provides.push(COMPACTION_RUNNER_PROVIDES.into());
    vec![
        host,
        tool_module_manifest(
            CONTEXT,
            &CONTEXT_TOOLS,
            &[COMPACTION_PROVIDES],
            &["chat.erase"],
        ),
        tool_module_manifest(CODE_TOOLS, &repository, &[SESSION_NOTICES_V1], &[]),
        manifest(
            APP_SERVER,
            &["app-server/v1"],
            vec![management(if chat_views_can_forget {
                &["chats.forget"]
            } else {
                &["session.head"]
            })],
        ),
        manifest(
            ROUTING_PROVIDER_MODULE_ID,
            &["routing/v1"],
            vec![management(&["route.head_choices"])],
        ),
    ]
}

fn describe_tools() -> Value {
    json!({
        "majors": [{"version": "tool-provider/v1", "ops": ["role.describe", "tool.catalog"], "stability": "alpha"}],
        "implementation_version": "0.0.0",
        "capabilities": [],
    })
}

fn full_chat_template() -> Template {
    Template::new(FULL_CHAT_TEMPLATE, FULL_CHAT_TEXT, BTreeMap::new())
}

/// The parameters that Magic Context takes for its instructions. The tool
/// selection isn't one of them.
const TEXT_PARAMS: [&str; 3] = ["surface", "model", "compacting"];

fn refused_field(code: &str, field: &str, message: impl Into<String>) -> Value {
    let mut refused = refusal(code, message);
    refused["detail"] = json!({"field": field});
    refused
}

fn invalid_request(field: &str, message: impl Into<String>) -> Value {
    refused_field("invalid_request", field, message)
}

fn sorted_names<'a>(names: impl IntoIterator<Item = &'a Value>) -> Vec<&'a str> {
    let mut names: Vec<_> = names.into_iter().filter_map(Value::as_str).collect();
    names.sort_unstable();
    names
}

/// The tools that a plan's composition lists for `provider`.
fn composed_names<'a>(composition: &'a Value, provider: &str) -> Vec<&'a str> {
    let providers = composition["providers"].as_array().into_iter().flatten();
    let own = providers.filter(|entry| entry["provider"] == provider);
    sorted_names(
        own.flat_map(|entry| entry["tools"].as_array().into_iter().flatten())
            .map(|tool| &tool["name"]),
    )
}

/// Magic Context serves a quick session its own preset, only under that
/// session's scope. It refuses a request as strictly as the real module does:
/// a stand-in that accepts everything lets a plan pass that no computer runs.
fn context_answer(route: &BoundRoute, request: &Value) -> Reply {
    if request["method"] == "chat.erase" {
        return Ok(json!({"result": {"erased": true}}));
    }
    if request["name"] == "role.describe" {
        let template = full_chat_template();
        let mut description = describe_tools();
        description["reminder_templates"] = json!({
            "templates": [{
                "id": template.id, "digest": template_digest(&template), "delivery": ["tool_result"],
            }],
            "sender": PlanSender::new(CONTEXT).with_templates(vec![template]),
        });
        return Ok(description);
    }
    if request["name"] != "tool.catalog" {
        return Err(refusal("unknown_operation", request.to_string()));
    }
    if route.scope.is_none() {
        return Err(refusal("scope_required", "a catalog is read under a scope"));
    }
    let arguments = &request["arguments"];
    let text = &arguments["system_text"];
    let params = &arguments["params"];
    if arguments["preset"] != "session" {
        return Err(invalid_request("preset", arguments["preset"].to_string()));
    }
    if !text.is_null() && text["preset"] != "session" {
        return Err(invalid_request(
            "system_text.preset",
            text["preset"].to_string(),
        ));
    }
    // Only a module that declares `tool-catalog-tools-omit/v1` takes this
    // parameter, and this one declares no capability.
    if params.get("tools_missing").is_some() {
        return Err(invalid_request(
            "params.tools_missing",
            "unknown param \"tools_missing\"",
        ));
    }
    let text_params = text["params"].as_object().into_iter().flatten();
    for (key, _) in text_params {
        if !TEXT_PARAMS.contains(&key.as_str()) {
            return Err(invalid_request(
                &format!("system_text.params.{key}"),
                format!("unknown text param {key:?}; Magic Context accepts {TEXT_PARAMS:?}"),
            ));
        }
    }
    let asked = sorted_names(params["tools"].as_array().into_iter().flatten());
    if let Some(unknown) = asked.iter().find(|name| !CONTEXT_TOOLS.contains(name)) {
        return Err(invalid_request("params.tools", *unknown));
    }
    let composition = &arguments["composition"];
    let mut own = asked.clone();
    if !composition.is_null() {
        let compacting = params["compacting"] == true || text["params"]["compacting"] == true;
        if compacting && composition["compaction"]["provider"] != CONTEXT {
            return Err(invalid_request(
                "composition",
                "the plan names another module, or none, for compaction",
            ));
        }
        own = composed_names(composition, CONTEXT);
        if own != asked {
            return Err(invalid_request(
                "composition",
                format!("the plan lists the tools {own:?}, but the request asks for {asked:?}"),
            ));
        }
    }
    let tools: Vec<_> = asked
        .iter()
        .map(|name| json!({"name": name, "schema": {"type": "object"}}))
        .collect();
    let mut answer = json!({"generation": "1", "preset": "session", "tools": tools});
    if !text.is_null() {
        answer["system_text"] = json!({
            "text": "Fixture instructions of Magic Context.",
            "tool_names": own,
        });
    }
    let digest = prefrontal_core::rfc8785::canonical_digest(&answer).unwrap();
    answer["catalog_digest"] = json!(digest);
    Ok(answer)
}

/// The fake Agent Foundational Toolkit module: the repository tools, and a record of each
/// catalog request with the scope it came under.
fn repository_answer(
    route: &BoundRoute,
    request: &Value,
    catalogs: &Mutex<Vec<RoutedCatalogRequest>>,
) -> Reply {
    match request["name"].as_str() {
        Some("role.describe") => Ok(describe_tools()),
        Some("tool.catalog") => {
            let arguments = request["arguments"].clone();
            let tools: Vec<_> = REPOSITORY_TOOLS
                .iter()
                .map(|(name, tags)| {
                    let tags = tags.iter().map(|tag| (*tag).to_owned()).collect();
                    ((*name).to_owned(), tags)
                })
                .collect();
            let answer = tool_role_catalog_reply(&tools, &arguments);
            catalogs.lock().unwrap().push(RoutedCatalogRequest {
                arguments,
                scope: route.scope.as_ref().map(|scope| json!(scope)),
            });
            Ok(answer)
        }
        _ => Err(refusal("unknown_operation", request.to_string())),
    }
}

/// A module the service launched, with the proof of it that the service
/// checks when the module opens a route.
#[derive(Clone)]
struct Attested {
    module: String,
    nonce: String,
}

/// A connection that opens routes and sends requests, one at a time.
struct Client {
    stream: TcpStream,
    corr: u64,
}

impl Client {
    async fn connect(connection_file: &Path) -> Self {
        Self {
            stream: connect_consumer(connection_file).await,
            corr: 1,
        }
    }

    fn next(&mut self) -> u64 {
        self.corr += 1;
        self.corr
    }

    /// Open a route to `target` as `caller`, under `scope` if there is one.
    async fn open(
        &mut self,
        caller: &Attested,
        scope: Option<&ScopeStamp>,
        identity: &BindIdentity,
        target: RouteTarget,
    ) -> Result<TestRoute, Value> {
        let corr = self.next();
        let mut request = json!({
            "op": "route.open",
            "target": target,
            "identity": identity,
            "consumer_identity": {"module_id": caller.module, "launch_nonce": caller.nonce},
        });
        if let Some(scope) = scope {
            request["scope"] = json!({
                "owner": scope.owner, "ref": scope.scope_ref, "scope_epoch": scope.scope_epoch,
            });
        }
        let frame = control_rpc(&mut self.stream, corr, request).await;
        let body: Value = serde_json::from_slice(&frame.body).unwrap();
        if frame.header.ty != FrameType::Response {
            return Err(body);
        }
        Ok(TestRoute {
            channel: body["route_channel"].as_u64().unwrap() as u16,
            epoch: body["route_epoch"].as_u64().unwrap() as u32,
        })
    }

    async fn open_tools(
        &mut self,
        caller: &Attested,
        scope: &ScopeStamp,
        identity: &BindIdentity,
        provider: &str,
    ) -> Result<TestRoute, Value> {
        let target = RouteTarget::ToolProvider {
            module_id: provider.into(),
        };
        self.open(caller, Some(scope), identity, target).await
    }

    async fn request(&mut self, route: TestRoute, body: Value) -> Reply {
        let corr = self.next();
        let frame =
            raw_route_frame_with_read_timeout(&mut self.stream, route, corr, body, OPEN_WAIT).await;
        let body = serde_json::from_slice(&frame.body).unwrap();
        match frame.header.ty {
            FrameType::Response => Ok(body),
            _ => Err(body),
        }
    }

    async fn tool(&mut self, route: TestRoute, name: &str, arguments: Value) -> Reply {
        let call = format!("quick-session-{}", self.corr);
        self.request(
            route,
            json!({"name": name, "tool_call_id": call, "arguments": arguments}),
        )
        .await
    }
}

/// What the runner had when it accepted a chat's first message.
#[derive(Clone)]
struct Admission {
    identity: BindIdentity,
    scope: ScopeStamp,
    plan: Value,
    /// Each provider's answer to its one catalog request.
    catalogs: BTreeMap<String, Value>,
}

struct Runner {
    chat_views_can_forget: bool,
    forgotten_sessions: Mutex<BTreeSet<String>>,
    module: String,
    /// The proof the service gave to the runner's current launch.
    nonce: Mutex<String>,
    connection_file: PathBuf,
    admissions: Mutex<Vec<Admission>>,
    refusals: Mutex<Vec<Value>>,
    /// The later messages that reached a chat: the sending module and the text.
    messages: Mutex<Vec<(String, String)>>,
}

impl Runner {
    fn attested(&self) -> Attested {
        Attested {
            module: self.module.clone(),
            nonce: self.nonce.lock().unwrap().clone(),
        }
    }

    async fn start(&self, route: BoundRoute, plan: &Value) -> Reply {
        let scope = route
            .scope
            .ok_or_else(|| refusal("scope_required", "a chat starts under its scope"))?;
        if scope.workdir.is_none() {
            return Err(refusal("workdir_required", "the scope names no folder"));
        }
        let catalogs = self.read_providers(&scope, &route.identity, plan).await?;
        self.admissions.lock().unwrap().push(Admission {
            identity: route.identity,
            scope,
            plan: plan.clone(),
            catalogs,
        });
        Ok(json!({"result": {"state": "active", "run_id": "run-quick-session"}}))
    }

    /// A later message. The plan that the chat started with says which modules
    /// may write into it, and the runner keeps working under the chat's own
    /// scope, whoever wrote.
    async fn go_on(&self, route: BoundRoute, message: &Value) -> Reply {
        let session = &route.identity.session;
        let admission = self
            .admissions
            .lock()
            .unwrap()
            .iter()
            .find(|admission| admission.identity.session == *session)
            .cloned()
            .ok_or_else(|| refusal("session_not_found", session))?;
        let Some(Principal::Reserved { module_id }) = route.principal else {
            return Err(refusal("scope_owner_mismatch", "the sender isn't a module"));
        };
        let senders = plan_senders(admission.plan.as_object().unwrap())
            .map_err(|field| refused_field("invalid_params", field, "the plan's senders"))?;
        let modes: Vec<Mode> = serde_json::from_value(message["delivery"].clone())
            .map_err(|error| refused_field("invalid_params", "delivery", error.to_string()))?;
        delivery_order::admit(&module_id, Some(MODULE_ID), &senders, &modes).map_err(
            |(code, field)| {
                let text = format!("the plan doesn't let {module_id} send this");
                match field {
                    Some(field) => refused_field(code, field, text),
                    None => refusal(code, text),
                }
            },
        )?;
        let text = match message.get("template") {
            Some(template) => {
                let template: TemplateUse = serde_json::from_value(template.clone()).unwrap();
                let known = senders
                    .iter()
                    .find(|sender| sender.module == module_id)
                    .map_or(&[][..], |sender| &sender.templates);
                delivery_order::render(known, &template, |_| None).map_err(|problem| {
                    refused_field("invalid_params", "template", format!("{problem:?}"))
                })?
            }
            None => message["prompt"].as_str().unwrap().to_owned(),
        };
        self.read_providers(&admission.scope, &admission.identity, &admission.plan)
            .await?;
        self.messages.lock().unwrap().push((module_id, text));
        Ok(json!({"result": {"state": "active", "run_id": "run-quick-session-2"}}))
    }

    /// Another plan for a chat that runs. Like a real runner, it takes this only
    /// from the chat's owner, and reads the new plan's providers first.
    async fn change(&self, route: BoundRoute, params: &Value) -> Reply {
        if !matches!(&route.principal, Some(Principal::Reserved { module_id }) if module_id == MODULE_ID)
        {
            return Err(refusal(
                "scope_owner_mismatch",
                "only the owner may do this",
            ));
        }
        let request: RefreshRequest = serde_json::from_value(params.clone())
            .map_err(|error| refused_field("invalid_params", "plan", error.to_string()))?;
        let scope = route
            .scope
            .ok_or_else(|| refusal("scope_required", "a chat changes under its scope"))?;
        let plan = json!(request.plan);
        let catalogs = self.read_providers(&scope, &route.identity, &plan).await?;
        let mut admissions = self.admissions.lock().unwrap();
        let admission = admissions
            .iter_mut()
            .find(|admission| admission.identity.session == route.identity.session)
            .ok_or_else(|| refusal("session_not_found", &route.identity.session))?;
        admission.plan = plan;
        admission.catalogs = catalogs;
        let pending = PendingChange {
            generation: request.generation,
            policy: request.policy,
        };
        Ok(json!({"result": RefreshReply::new(pending, false, true)}))
    }

    async fn answer(self: Arc<Self>, route: BoundRoute, request: Value) -> Reply {
        match request["method"].as_str() {
            Some("role.describe") => Ok(json!({"result": {
                "majors": [{
                    "version": "llm-runner/v1",
                    "ops": ["role.describe", "session.baseline", "session.send", "session.refresh", "session.release"],
                    "stability": "alpha",
                }],
                "implementation_version": "0.0.0",
                "capabilities": ["plans", "delivery_order", "app_readers", "call_yield", "session_retention",
                    "head_selection", "session_change"],
                "session_retention": {"max_days": 3650, "max_unreleased_hold_ms": 60_000, "required": false},
            }})),
            Some("session.send") => {
                let reply = match request["params"].get("plan") {
                    Some(plan) => self.start(route, plan).await,
                    None => self.go_on(route, &request["params"]).await,
                };
                if let Err(refused) = &reply {
                    self.refusals.lock().unwrap().push(refused.clone());
                }
                reply
            }
            Some("session.refresh") => self.change(route, &request["params"]).await,
            Some("session.release") => {
                assert_eq!(
                    self.forgotten_sessions.lock().unwrap().contains(&route.identity.session),
                    self.chat_views_can_forget,
                    "Chat Views must forget the chat before the runner releases it when it supports that operation"
                );
                Ok(json!({"result": {"state": "deleted"}}))
            }
            _ => Err(refusal("unknown_operation", request.to_string())),
        }
    }

    /// Read everything the plan names before accepting a message. The first
    /// refusal refuses the message, with the refusing side's own code.
    async fn read_providers(
        &self,
        scope: &ScopeStamp,
        identity: &BindIdentity,
        plan: &Value,
    ) -> Result<BTreeMap<String, Value>, Value> {
        // A runner sends each provider one request, with everything the plan
        // asks of it: its tools, its text or both.
        let mut requests: BTreeMap<&str, Value> = BTreeMap::new();
        for (list, text) in [("tool_items", false), ("system_text_items", true)] {
            for item in plan[list].as_array().into_iter().flatten() {
                let request = requests
                    .entry(item["provider"].as_str().unwrap())
                    .or_insert_with(
                        || json!({"params": {}, "composition": plan["composition"].clone()}),
                    );
                let part = if text {
                    request["system_text"] = json!({});
                    &mut request["system_text"]
                } else {
                    request
                };
                for field in ["preset", "params"] {
                    if let Some(value) = item.get(field) {
                        part[field] = value.clone();
                    }
                }
            }
        }
        let attested = self.attested();
        let mut client = Client::connect(&self.connection_file).await;
        let mut catalogs = BTreeMap::new();
        for (provider, request) in requests {
            let at = |mut refused: Value| {
                refused["message"] = json!(format!("{provider}: {}", refused["message"]));
                refused
            };
            let route = client
                .open_tools(&attested, scope, identity, provider)
                .await
                .map_err(at)?;
            client
                .tool(route, "role.describe", json!({}))
                .await
                .map_err(at)?;
            let answer = client
                .tool(route, "tool.catalog", request)
                .await
                .map_err(at)?;
            catalogs.insert(provider.to_owned(), answer);
        }
        Ok(catalogs)
    }
}

fn tool_names(catalog: &Value) -> Vec<&str> {
    let tools = catalog["tools"].as_array().unwrap();
    sorted_names(tools.iter().map(|tool| &tool["name"]))
}

/// Write the session personas' packages beside Prefrontal's store and answer
/// the install set that Entorhinal reports for them.
fn install_session_personas(store: &Path) -> Value {
    let root = store.parent().unwrap();
    let code_tags: Vec<&str> = REPOSITORY_TOOLS
        .iter()
        .flat_map(|(_, tags)| tags.iter().copied())
        .collect();
    let web_tags = vec!["web.search/v1", "code.search.public/v1"];
    let pins: Vec<Value> = [
        (SESSION_ROOT, None, "Fixture root of the session personas.", vec![]),
        (CHAT, Some(SESSION_ROOT), CHAT_TEXT, vec![]),
        (CODE, Some(SESSION_ROOT), CODE_TEXT, code_tags),
        (CODE_WEB, Some(CODE), WEB_TEXT, web_tags),
    ]
    .into_iter()
    .map(|(name, base, prompt, tags)| {
        let capabilities: Vec<_> = tags
            .iter()
            .map(|tag| json!({"capability": tag, "need": "recommended", "delivery": "direct"}))
            .collect();
        let packages = base.map_or_else(|| json!({}), |base| json!({(base): "=1.0.0"}));
        let package = json!({
            "schema": "ck-package/v1", "name": name, "version": "1.0.0", "kind": "persona",
            "summary": "A quick-session persona for tests.", "license": "MIT",
            "source": "https://example.test/personas",
            "requires": {"capabilities": [], "packages": packages},
            "body": {"prompt": "PROMPT.md", "capabilities": capabilities, "skills": [], "flows": []},
        });
        package_pin(root, package, base, &format!("{prompt}\n"), base.is_some())
    })
    .collect();
    let locked: Vec<_> = pins
        .iter()
        .map(|pin| json!({"name": pin["name"], "incarnation": pin["incarnation"]}))
        .collect();
    json!({"result": {
        "generation": 1, "locked": locked, "ready": [],
        "active": {
            "generation_id": "gen:session-personas:1", "target": "install", "state": "active",
            "closure": pins, "pin_digest": "0".repeat(64), "created_at_ms": 1, "activated_at_ms": 2,
        },
    }})
}

/// Connect as the person's desktop app, as soon as Prefrontal serves. The
/// service marks a route with this name as the app's.
async fn connect_app(rig: &Rig) -> (Client, TestRoute) {
    let mut app = Client::connect(&rig.daemon.connection_file).await;
    let corr = app.next();
    let route = setup_route_open_with_identity(
        &mut app.stream,
        &rig.project_root,
        corr,
        OPERATOR_APP_HARNESS,
        ROUTE_SESSION,
    )
    .await;
    (app, route)
}

struct QuickRig {
    rig: Rig,
    runner: Arc<Runner>,
    harness: &'static str,
    app: Client,
    app_route: TestRoute,
    identities: HashMap<String, SupervisedIdentity>,
    repository_catalogs: Arc<Mutex<Vec<RoutedCatalogRequest>>>,
    installed: Value,
    stops: Vec<oneshot::Sender<()>>,
}

impl QuickRig {
    async fn start(label: &str, runner: &str, harness: &'static str) -> Self {
        Self::start_with_chat_views(label, runner, harness, true).await
    }

    async fn start_with_chat_views(
        label: &str,
        runner: &str,
        harness: &'static str,
        chat_views_can_forget: bool,
    ) -> Self {
        let mut installed = Value::Null;
        let (rig, identities) = Rig::start_with_projects_registry_stand_ins_and_packages(
            label,
            "unused-host",
            HostState::default(),
            |root| {
                let output = std::process::Command::new("git")
                    .args(["init", "-q"])
                    .current_dir(root)
                    .output()
                    .unwrap();
                assert!(output.status.success());
            },
            &stand_in_manifests(runner, chat_views_can_forget),
            // The service asks the person to approve each update in place, and
            // it can ask before it changes a module's settings.
            Some(&["approve"; 40].join("\n")),
            None,
            |store| {
                installed = install_session_personas(store);
                Some(installed.clone())
            },
            true,
        )
        .await;
        let runner = Arc::new(Runner {
            chat_views_can_forget,
            forgotten_sessions: Mutex::default(),
            module: runner.into(),
            nonce: Mutex::new(identities[runner].nonce.clone()),
            connection_file: rig.daemon.connection_file.clone(),
            admissions: Mutex::default(),
            refusals: Mutex::default(),
            messages: Mutex::default(),
        });
        let repository_catalogs = Arc::default();
        let stops = Self::serve_stand_ins(&rig, &identities, &runner, &repository_catalogs).await;
        let (app, app_route) = connect_app(&rig).await;
        let mut quick = Self {
            rig,
            runner,
            harness,
            app,
            app_route,
            identities,
            repository_catalogs,
            installed,
            stops,
        };
        quick.wait_for_personas().await;
        quick
    }

    /// Register every stand-in module and serve it until the returned senders
    /// are dropped.
    async fn serve_stand_ins(
        rig: &Rig,
        identities: &HashMap<String, SupervisedIdentity>,
        runner: &Arc<Runner>,
        repository_catalogs: &Arc<Mutex<Vec<RoutedCatalogRequest>>>,
    ) -> Vec<oneshot::Sender<()>> {
        let connection_file = &rig.daemon.connection_file;
        let mut consumer = connect_consumer(connection_file).await;
        let mut stops = Vec::new();
        for manifest in stand_in_manifests(&runner.module, runner.chat_views_can_forget) {
            let module = manifest.module_id.clone();
            let nonce = &identities[&module].nonce;
            let stream = hello_supervised_stand_in(connection_file, manifest, nonce).await;
            let runner = Arc::clone(runner);
            let catalogs = Arc::clone(repository_catalogs);
            let serving = module.clone();
            stops.push(serve(stream, move |route, request| {
                if serving == runner.module {
                    return Box::pin(Arc::clone(&runner).answer(route, request));
                }
                let answer = match serving.as_str() {
                    CONTEXT => context_answer(&route, &request),
                    CODE_TOOLS => repository_answer(&route, &request, &catalogs),
                    // Chat Views must settle forgetting the tool output before
                    // the runner removes the messages that identify that output.
                    APP_SERVER if runner.chat_views_can_forget && request["method"] == "chats.forget" => {
                        assert!(matches!(&route.principal, Some(Principal::Reserved { module_id }) if module_id == MODULE_ID));
                        let chat = json!({
                            "runner": runner.module,
                            "harness": route.identity.harness,
                            "session": route.identity.session,
                        });
                        assert_eq!(request["params"]["chats"], json!([chat]), "{request}");
                        runner.forgotten_sessions.lock().unwrap().insert(route.identity.session);
                        let mut forgotten = chat;
                        forgotten["outcome"] = json!("already_gone");
                        Ok(json!({"result": {"forgotten": [forgotten]}}))
                    }
                    // Prefrontal asks routing whether the chosen runner offers
                    // the model.
                    ROUTING_PROVIDER_MODULE_ID if request["method"] == "route.head_choices" => {
                        Ok(json!({"result": {"models": [
                            {"provider": "anthropic", "model": "claude-fixture", "variants": []},
                            {"provider": "openai", "model": "gpt-fixture", "variants": ["high"]},
                        ]}}))
                    }
                    _ => Err(refusal("unknown_operation", request.to_string())),
                };
                Box::pin(async move { answer })
            }));
            wait_for_catalog(&mut consumer, &module, SETUP_TIMEOUT).await;
        }
        stops
    }

    fn attested(&self, module: &str) -> Attested {
        Attested {
            module: module.into(),
            nonce: self.identities[module].nonce.clone(),
        }
    }

    async fn call(&mut self, method: &str, params: Value) -> Reply {
        self.app
            .request(self.app_route, json!({"method": method, "params": params}))
            .await
    }

    /// Prefrontal reads the install set in the background after it starts.
    async fn wait_for_personas(&mut self) {
        let deadline = Instant::now() + SETUP_TIMEOUT;
        loop {
            let reply = self.call("session.personas", json!({})).await;
            let slots = reply
                .as_ref()
                .ok()
                .and_then(|reply| reply["result"]["slots"].as_array());
            if slots.is_some_and(|slots| {
                slots.len() == 3 && slots.iter().all(|slot| slot["state"] == "ready")
            }) {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "the session personas never became ready: {reply:?}"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Open a chat from the app and return its row with what the runner read
    /// before it accepted the first message.
    async fn open(&mut self, persona: &str) -> (Value, Admission) {
        let host = json!({"runner": self.runner.module, "harness": self.harness});
        let reply = self
            .call(
                "session.open",
                json!({
                    "request_key": format!("open {persona}"),
                    "project_id": E2E_SINGLE_ROOT_PROJECT_ID,
                    "persona": persona,
                    "model": {"provider": "anthropic", "model": "claude-fixture"},
                    "host": host,
                    "message": {"text": "Hello", "client_message_id": "message-1"},
                }),
            )
            .await;
        let session = match reply {
            Ok(reply) => reply["result"]["session"].clone(),
            Err(error) => panic!(
                "{persona} didn't open: {error}; the runner refused: {:?}",
                self.runner.refusals.lock().unwrap()
            ),
        };
        assert_eq!(session["persona"], persona, "{session}");
        assert_eq!(session["runner"], host["runner"], "{session}");
        assert_eq!(session["harness"], host["harness"], "{session}");
        let admission = self
            .runner
            .admissions
            .lock()
            .unwrap()
            .last()
            .cloned()
            .expect("the runner accepted the first message");
        assert_eq!(session["session"], admission.identity.session, "{session}");
        (session, admission)
    }

    /// Let the service replace itself in place, and bring back what doesn't
    /// survive that: every connection of this test, and the stand-ins, whose
    /// processes don't support such an update and are launched anew.
    async fn update_service_in_place(&mut self) {
        self.rig.daemon.replace_in_place().await;
        let mut consumer = connect_consumer(&self.rig.daemon.connection_file).await;
        wait_for_catalog(&mut consumer, MODULE_ID, SETUP_TIMEOUT).await;
        for identity in self.identities.values_mut() {
            identity.wait_for_next_launch().await;
        }
        *self.runner.nonce.lock().unwrap() = self.identities[&self.runner.module].nonce.clone();
        let (projects, _) = spawn_single_root_entorhinal_with_packages(
            &self.rig.daemon.connection_file,
            &self.rig.project_root,
            Some(self.installed.clone()),
        )
        .await;
        self.stops = Self::serve_stand_ins(
            &self.rig,
            &self.identities,
            &self.runner,
            &self.repository_catalogs,
        )
        .await;
        self.stops.push(projects);
        (self.app, self.app_route) = connect_app(&self.rig).await;
        self.wait_for_personas().await;
    }

    /// Send a later message into a chat as `sender`: straight to its runner,
    /// and under the chat's scope if `scoped`.
    async fn message(
        &self,
        sender: &Attested,
        scoped: bool,
        chat: &Admission,
        params: Value,
    ) -> Reply {
        let mut client = Client::connect(&self.rig.daemon.connection_file).await;
        let target = RouteTarget::ManagementSurface {
            module_id: self.runner.module.clone(),
        };
        let route = client
            .open(
                sender,
                scoped.then_some(&chat.scope),
                &chat.identity,
                target,
            )
            .await?;
        client
            .request(route, json!({"method": "session.send", "params": params}))
            .await
    }

    /// Send one more message of the person's, as the apps' server does.
    async fn send_again(&self, chat: &Admission) {
        let message = json!({
            "send_id": "second-message", "client_message_id": "message-2",
            "prompt": "Go on", "delivery": ["idle_start"],
        });
        let reply = self
            .message(&self.attested(APP_SERVER), false, chat, message)
            .await;
        assert!(
            reply
                .as_ref()
                .is_ok_and(|reply| reply["result"]["state"] == "active"),
            "the chat didn't take a second message: {reply:?}"
        );
    }

    /// Open `persona`, check what its runner could read, then delete the chat
    /// and check that its scope ended with it.
    async fn open_check_and_delete(&mut self, persona: &str, text: &str, context_tools: &[&str]) {
        let (session, admission) = self.open(persona).await;
        let scope = &admission.scope;
        assert_eq!(
            scope.workdir.as_deref(),
            self.rig.project_root.to_str(),
            "{scope:?}"
        );
        assert_eq!(
            scope.project_id.as_deref(),
            Some(E2E_SINGLE_ROOT_PROJECT_ID)
        );
        assert_eq!(scope.attributes.agent_id, None, "{scope:?}");

        // The persona's text reaches the runner only through Prefrontal's own
        // catalog: the plan names the item, not its text.
        let plan = &admission.plan;
        let own = &admission.catalogs[MODULE_ID];
        let served = own["system_text"]["text"].as_str().unwrap_or_default();
        assert!(served.contains(text), "{own}");
        assert!(tool_names(own).is_empty(), "{own}");
        assert!(!plan.to_string().contains(text), "{plan}");

        assert_eq!(plan["readers"], json!([APP_SERVER]), "{plan}");
        let mut expected = vec![APP_SERVER, CONTEXT];
        if persona == CODE {
            expected.push(CODE_TOOLS);
        }
        let senders = plan["senders"].as_array().unwrap();
        let senders: Vec<_> = senders.iter().map(|sender| &sender["module"]).collect();
        assert_eq!(senders, expected, "{plan}");

        let context = &admission.catalogs[CONTEXT];
        assert_eq!(tool_names(context), context_tools, "{context}");
        assert_eq!(
            context["system_text"]["tool_names"],
            json!(context_tools),
            "{context}"
        );
        let mut providers = vec![CONTEXT, MODULE_ID];
        if persona == CODE {
            providers.push(CODE_TOOLS);
            let expected: Vec<_> = REPOSITORY_TOOLS.iter().map(|(name, _)| *name).collect();
            let catalog = &admission.catalogs[CODE_TOOLS];
            assert_eq!(tool_names(catalog), expected, "{catalog}");
            let read_under_scope = self.repository_catalogs.lock().unwrap().iter().any(|read| {
                read.arguments.get("composition").is_some()
                    && read
                        .scope
                        .as_ref()
                        .is_some_and(|stamp| stamp["ref"] == scope.scope_ref)
            });
            assert!(
                read_under_scope,
                "the runner read the tools under the scope"
            );
        }
        providers.sort_unstable();
        assert_eq!(
            admission.catalogs.keys().collect::<Vec<_>>(),
            providers,
            "{plan}"
        );

        let connection_file = self.rig.daemon.connection_file.clone();
        let mut client = Client::connect(&connection_file).await;
        // Another runner that the service launched and attests. The chat's
        // scope lists only the chat's own runner, so the service refuses the
        // route before Prefrontal sees it.
        let stranger = Attested {
            module: head_runner::MODULE.into(),
            nonce: head_runner::launch_nonce(self.rig.daemon.rig_dir(), head_runner::MODULE).await,
        };
        let refused = client
            .open_tools(&stranger, scope, &admission.identity, MODULE_ID)
            .await
            .expect_err("a runner that doesn't host the chat reached Prefrontal under its scope");
        assert_eq!(refused["code"], "scope_not_carrier", "{refused}");

        // The chat has no Fonso, so nobody could answer an ask from it.
        let route = client
            .open_tools(
                &self.runner.attested(),
                scope,
                &admission.identity,
                MODULE_ID,
            )
            .await
            .expect("the chat's own runner opens Prefrontal under its scope");
        let refused = client
            .tool(route, "ask", json!({"question": "Which folder?"}))
            .await
            .expect_err("Prefrontal took an ask from a chat without a Fonso");
        assert_eq!(refused["code"], "session_scope_not_owned", "{refused}");

        let deleted = self
            .call(
                "session.delete",
                json!({"request_key": format!("delete {persona}"), "id": session["id"]}),
            )
            .await;
        assert_eq!(deleted, Ok(json!({"result": {"deleted": true}})));
        // The answer comes once the runner released the chat. Prefrontal then
        // ends the scope in the background.
        let deadline = Instant::now() + SETUP_TIMEOUT;
        let refused = loop {
            let mut client = Client::connect(&connection_file).await;
            let opened = client
                .open_tools(
                    &self.runner.attested(),
                    scope,
                    &admission.identity,
                    MODULE_ID,
                )
                .await;
            match opened {
                // The scope ended while the service was opening this route.
                // The next route names a scope that is already gone.
                Err(refused) if refused["code"] == "scope_ended" => {}
                Err(refused) => break refused,
                Ok(_) => {}
            }
            assert!(
                Instant::now() < deadline,
                "the deleted chat's scope never went away"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        };
        assert_eq!(refused["code"], "scope_not_live", "{refused}");
    }
}

#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn chat_and_code_start_on_model_runner_and_end_with_their_scope() {
    let mut quick = QuickRig::start("quick-session-broca", "broca", "broca").await;
    quick
        .open_check_and_delete(CHAT, CHAT_TEXT, &["ctx_keep"])
        .await;
    quick
        .open_check_and_delete(CODE, CODE_TEXT, &CONTEXT_TOOLS)
        .await;
}

/// The change goes to the runner under the chat's own scope, and the runner then
/// reads Prefrontal and the chat's other providers for the new plan.
#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn the_person_changes_the_model_of_a_running_session() {
    let mut quick = QuickRig::start("quick-session-model", "broca", "broca").await;
    let (session, chat) = quick.open(CODE).await;
    let model = json!({"provider": "openai", "model": "gpt-fixture", "variant": "high"});
    let reply = quick
        .call(
            "session.set_model",
            json!({"id": session["id"], "model": model}),
        )
        .await
        .unwrap();
    assert_eq!(reply["result"]["changed"], true, "{reply}");
    assert_eq!(reply["result"]["session"]["model"], model, "{reply}");
    let listed = quick.call("session.list", json!({})).await.unwrap();
    assert_eq!(listed["result"]["sessions"][0]["model"], model, "{listed}");

    let after = quick.runner.admissions.lock().unwrap()[0].clone();
    // A plan always names the tier, also when the person chose none.
    let mut planned = model.clone();
    planned["service_tier"] = json!("standard");
    assert_eq!(after.plan["model"], planned, "{}", after.plan);
    let text = &after.catalogs[MODULE_ID]["system_text"]["text"];
    assert!(text.as_str().unwrap().contains(CODE_TEXT), "{text}");
    let names = |plan: &Value| {
        let mut tools = composed_names(&plan["composition"], CODE_TOOLS)
            .into_iter()
            .map(str::to_owned)
            .collect::<Vec<_>>();
        tools.sort();
        tools
    };
    assert_eq!(names(&after.plan), names(&chat.plan));
    quick.send_again(&chat).await;
}

/// Every Fonso's scope lists the external harness module as a carrier that
/// reaches Magic Context only. A quick session's scope has to name it as the
/// chat's own runner instead, or it reaches neither Prefrontal nor Agent Foundational Toolkit.
#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn a_code_session_starts_on_claude_code_and_ends_with_its_scope() {
    // Older Chat Views versions don't offer chats.forget. They must not block
    // the runner from releasing the chat or the service from retiring its scope.
    let mut quick = QuickRig::start_with_chat_views(
        "quick-session-claude",
        "thalamus-harness",
        "claude-code",
        false,
    )
    .await;
    quick
        .open_check_and_delete(CODE, CODE_TEXT, &CONTEXT_TOOLS)
        .await;
}

/// The service can replace itself while Prefrontal keeps running. Prefrontal
/// then checks each scope against the ones it knows to be live, and the new
/// service knows only the scopes that Prefrontal publishes to it again.
#[cfg(any(target_os = "linux", target_os = "macos"))]
#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn quick_sessions_start_and_go_on_after_the_service_was_updated_in_place() {
    let mut quick = QuickRig::start("quick-session-update", "broca", "broca").await;
    let (_, first) = quick.open(CODE).await;
    quick.send_again(&first).await;
    let core = quick.rig.daemon.core_pid();
    assert!(core.is_some(), "the service lists no running Prefrontal");
    quick.update_service_in_place().await;
    quick.send_again(&first).await;
    let (_, second) = quick.open(CHAT).await;
    quick.send_again(&second).await;
    // A Prefrontal that was started anew reads everything from its store again,
    // so it would hide what goes wrong in one that kept running.
    assert_eq!(
        quick.rig.daemon.core_pid(),
        core,
        "Prefrontal didn't stay up through the update\n{}",
        quick.rig.daemon.daemon_log()
    );
}

/// The model hears of a finished background command, and of a chat that is
/// nearly full, only through a message that its tool module or Magic Context
/// writes into the chat. The runner refuses every module that the chat's plan
/// doesn't list.
#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn only_modules_that_the_plan_lists_write_into_a_quick_session() {
    let mut quick = QuickRig::start("quick-session-senders", "broca", "broca").await;
    let (_, chat) = quick.open(CODE).await;

    // Agent Foundational Toolkit reports under the scope of the call that started the command.
    let finished = "The background command finished.";
    let report = json!({
        "send_id": "aft:bash:fixture", "prompt": finished, "notice": true,
        "delivery": ["tool_result", "steer", "idle_start"],
    });
    let reply = quick
        .message(&quick.attested(CODE_TOOLS), true, &chat, report.clone())
        .await;
    assert!(reply.is_ok(), "{reply:?}");

    let warning = |template: &Template| {
        json!({
            "send_id": template.id, "delivery": ["tool_result"],
            "template": TemplateUse::new(&*template.id, template_digest(template), Default::default()),
        })
    };
    let context = quick.attested(CONTEXT);
    let reply = quick
        .message(&context, false, &chat, warning(&full_chat_template()))
        .await;
    assert!(reply.is_ok(), "{reply:?}");
    let unlisted = Template::new("context.other.v1", "Another text.", BTreeMap::new());
    let refused = quick
        .message(&context, false, &chat, warning(&unlisted))
        .await
        .expect_err("the chat took a template that the plan doesn't list");
    assert_eq!(refused["code"], "invalid_params", "{refused}");
    assert_eq!(refused["detail"]["field"], "template", "{refused}");

    let stranger = Attested {
        module: head_runner::MODULE.into(),
        nonce: head_runner::launch_nonce(quick.rig.daemon.rig_dir(), head_runner::MODULE).await,
    };
    let refused = quick
        .message(&stranger, false, &chat, report)
        .await
        .expect_err("the chat took a message from a module that the plan doesn't list");
    assert_eq!(refused["code"], "scope_owner_mismatch", "{refused}");

    let arrived = quick.runner.messages.lock().unwrap().clone();
    assert_eq!(
        arrived,
        [
            (CODE_TOOLS.to_owned(), finished.to_owned()),
            (CONTEXT.to_owned(), FULL_CHAT_TEXT.to_owned()),
        ]
    );
}
