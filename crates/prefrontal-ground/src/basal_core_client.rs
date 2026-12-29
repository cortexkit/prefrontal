//! Core-owned package and instance calls to basal, on a route with no head scope.
//!
//! Wire shapes and generation semantics are specified by
//! `test-vectors/flow-packages-v1/packages.md`. The reconciler assigns and persists
//! generations; this client transports them unchanged on a resend. A lost reply
//! permits replay only when the operation's contract makes it safe.

use prefrontal_core::held_memory::HeldBytes;
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde::{de::DeserializeOwned, Deserialize, Serialize};
#[cfg(test)]
use subc_protocol::error_codes::MODULE_RELOADING;
use subc_protocol::ErrorBody;
use tokio::sync::Mutex;

use crate::flow_relay::{FlowCallFailure, FlowRoute, RESENDS_AFTER_ROUTE_LOSS};
use crate::route_open::RouteOpenFailure;
use crate::upgrade_readiness::ReadinessOwner;
use crate::upgrade_readiness::{
    current_readiness_owner, is_upgrade_refusal, wait_to_resend, RunScopeReadiness, Turn,
};
use crate::BoxFuture;

mod catalog_templates;
mod persona_approval;
mod templates;
pub use templates::{TemplateChoice, TemplateChoices};

/// Deliberately separate from the head dialer: there is no scope or head session
/// argument that could accidentally lend head authority to a package mutation.
pub trait BasalCoreDialer: Send + Sync {
    fn open_core(&self) -> BoxFuture<'_, Result<Arc<dyn FlowRoute>, RouteOpenFailure>>;
}

/// Unit-level basal provider, shared by client and reconciler tests. It models
/// the package contract, not approvals or core's desired-state decisions.
#[cfg(any(test, feature = "test-support"))]
pub mod stand_in {
    use super::*;
    use serde_json::{json, Value};
    use std::collections::{HashMap, HashSet, VecDeque};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Mutex as StdMutex;
    use std::time::Duration;
    use tokio::sync::Notify;

    fn registration_modules<'a>(
        manifest: &'a Value,
        module: &'a str,
    ) -> Result<Vec<&'a str>, ErrorBody> {
        let Some(parameter) = module.strip_prefix("$params.") else {
            return Ok(vec![module]);
        };
        let declaration = &manifest["params"][parameter];
        let values = declaration["values"]
            .as_array()
            .filter(|values| !values.is_empty());
        if declaration["type"] != "enum" || values.is_none() {
            return Err(ErrorBody::new(
                "module_enum_required",
                "module parameter must be an enum",
            ));
        }
        values
            .unwrap()
            .iter()
            .map(|value| {
                value.as_str().ok_or_else(|| {
                    ErrorBody::new("module_enum_required", "module enum values must be strings")
                })
            })
            .collect()
    }

    // Opt-in catalog validation keeps transport-only fixtures small while
    // registration tests enforce the publisher and grant contract for every choice.
    fn validate_registration(
        manifest: &Value,
        catalog: &HashMap<String, FlowModule>,
    ) -> Result<(), ErrorBody> {
        let trigger = &manifest["trigger"];
        if trigger.get("events").is_some() && trigger["schedule"].get("at").is_some() {
            return Err(ErrorBody::new(
                "trigger_combined_at",
                "combined triggers cannot use at",
            ));
        }
        let grants = manifest["ops"].as_array().cloned().unwrap_or_default();
        for grant in &grants {
            let selector = grant["module"].as_str().unwrap_or_default();
            let op = grant["op"].as_str().unwrap_or_default();
            for module in registration_modules(manifest, selector)? {
                if !catalog
                    .get(module)
                    .is_some_and(|entry| entry.flow_ops.contains(op))
                {
                    return Err(ErrorBody::new(
                        "op_not_served_to_flows",
                        "op must be served to flows",
                    ));
                }
            }
        }
        for event in trigger["events"].as_array().into_iter().flatten() {
            let selector = event["module"].as_str().unwrap_or_default();
            let name = event["name"].as_str().unwrap_or_default();
            let version = event["version"].as_u64().unwrap_or_default();
            for module in registration_modules(manifest, selector)? {
                let entry = catalog.get(module).ok_or_else(|| {
                    ErrorBody::new("event_not_declared", "module must declare the event")
                })?;
                let resolver = entry
                    .events
                    .get(&(name.to_owned(), version))
                    .ok_or_else(|| {
                        ErrorBody::new(
                            "event_not_declared",
                            "module must declare the event version",
                        )
                    })?;
                if !entry.queries.contains(resolver) {
                    return Err(ErrorBody::new(
                        "event_resolver_not_query",
                        "event resolver must be a query",
                    ));
                }
                if !grants.iter().any(|grant| {
                    grant["module"] == selector && grant["op"].as_str() == Some(resolver)
                }) {
                    return Err(ErrorBody::new(
                        "event_grant_missing",
                        "event resolver needs a grant with the same module selector",
                    ));
                }
            }
        }
        Ok(())
    }

    #[derive(Default)]
    pub struct Pause {
        pub entered: Notify,
        pub release: Notify,
    }

    pub enum Control {
        NotSent,
        PauseBefore(Arc<Pause>),
        PauseReply(Arc<Pause>),
        PauseLostReply(Arc<Pause>),
        DelayReply(Duration),
        DropReply,
        UpgradeCut,
        Refuse(&'static str),
        RefuseBody(ErrorBody),
        #[cfg(any(test, feature = "test-support"))]
        ReplyPersona(Value),
        #[cfg(any(test, feature = "test-support"))]
        RefuseEnsureFor(&'static str, ErrorBody),
    }

    #[derive(Clone)]
    struct Mutation {
        generation: u64,
        version: Option<u64>,
        reply: Value,
    }

    #[derive(Default)]
    pub struct FlowModule {
        pub events: HashMap<(String, u64), String>,
        pub queries: HashSet<String>,
        pub flow_ops: HashSet<String>,
    }

    #[derive(Default)]
    struct State {
        registration_catalog: Option<HashMap<String, FlowModule>>,
        packages: HashMap<(String, u64), PackageGetReply>,
        agents: HashSet<String>,
        mutations: HashMap<(String, String), Mutation>,
        // Removal retains the instance's version and state, rather than
        // deleting it. A no-instance removal only creates a generation record.
        instances: HashMap<(String, String), (u64, bool)>,
        template_instances: HashMap<String, (i64, bool)>,
        catalog_templates: Option<HashMap<String, u64>>,
        superseded: HashMap<String, String>,
        #[cfg(any(test, feature = "test-support"))]
        pending_packages: HashSet<(String, u64)>,
        #[cfg(any(test, feature = "test-support"))]
        install_status: HashMap<(String, u64), String>,
    }

    #[derive(Default)]
    pub struct Basal {
        state: StdMutex<State>,
        controls: StdMutex<VecDeque<Control>>,
        connection_generation: AtomicUsize,
        #[cfg(any(test, feature = "test-support"))]
        pub attempts: StdMutex<Vec<(usize, Vec<u8>)>>,
        pub sends: StdMutex<Vec<Value>>,
        pub opens: AtomicUsize,
        pub template_now: std::sync::atomic::AtomicI64,
    }

    impl Basal {
        #[cfg(any(test, feature = "test-support"))]
        pub fn observe_catalog_templates(&self) {
            self.state
                .lock()
                .unwrap()
                .catalog_templates
                .get_or_insert_with(HashMap::new);
        }

        #[cfg(any(test, feature = "test-support"))]
        pub fn install_catalog_template(&self, package: &str, version: u64) {
            self.state
                .lock()
                .unwrap()
                .catalog_templates
                .get_or_insert_with(HashMap::new)
                .insert(package.into(), version);
        }

        #[cfg(any(test, feature = "test-support"))]
        pub fn set_package_pending(&self, package: &str, version: u64, pending: bool) {
            let mut state = self.state.lock().unwrap();
            let key = (package.to_owned(), version);
            if pending {
                state.pending_packages.insert(key);
            } else {
                state.pending_packages.remove(&key);
            }
        }

        #[cfg(any(test, feature = "test-support"))]
        pub fn set_install_status(&self, package: &str, version: u64, status: &str) {
            self.state
                .lock()
                .unwrap()
                .install_status
                .insert((package.to_owned(), version), status.to_owned());
        }

        pub fn flow_catalog(&self, catalog: HashMap<String, FlowModule>) {
            self.state.lock().unwrap().registration_catalog = Some(catalog);
        }

        pub fn agent(&self, id: &str) {
            self.state.lock().unwrap().agents.insert(id.to_owned());
        }

        pub fn control(&self, control: Control) {
            self.controls.lock().unwrap().push_back(control);
        }

        pub fn current(&self, package: &str, agent: &str) -> Option<u64> {
            self.state
                .lock()
                .unwrap()
                .mutations
                .get(&(package.to_owned(), agent.to_owned()))
                .map(|m| m.generation)
        }

        pub fn instance(&self, package: &str, agent: &str) -> Option<(u64, bool)> {
            self.state
                .lock()
                .unwrap()
                .instances
                .get(&(package.to_owned(), agent.to_owned()))
                .copied()
        }

        #[cfg(any(test, feature = "test-support"))]
        pub fn template_instance_ids(&self) -> HashSet<String> {
            self.state
                .lock()
                .unwrap()
                .template_instances
                .keys()
                .cloned()
                .collect()
        }

        pub fn apply(&self, request: Value) -> Result<Value, ErrorBody> {
            self.sends.lock().unwrap().push(request.clone());
            let mut state = self.state.lock().unwrap();
            let params = request["params"].clone();
            match request["method"].as_str().unwrap() {
                "package.supersede" => {
                    let package = params["package"].as_str().unwrap();
                    let by = params["by"].as_str().unwrap();
                    if !state
                        .catalog_templates
                        .as_ref()
                        .is_some_and(|templates| templates.contains_key(by))
                    {
                        return Err(ErrorBody::new(
                            "supersede_target_not_installed",
                            "supersede_target_not_installed",
                        ));
                    }
                    if !state.packages.keys().any(|(id, _)| id == package) {
                        return Err(ErrorBody::new(
                            "package_unregistered",
                            "package_unregistered",
                        ));
                    }
                    state.superseded.insert(package.into(), by.into());
                    Ok(json!({"package":package,"by":by}))
                }
                "package.register" => {
                    #[cfg(any(test, feature = "test-support"))]
                    let with_persona = params["persona"].is_object();
                    let params: PackageRegisterParams = serde_json::from_value(params).unwrap();
                    let manifest: Value = serde_json::from_str(&params.manifest).unwrap();
                    if let Some(catalog) = &state.registration_catalog {
                        validate_registration(&manifest, catalog)?;
                    }
                    let package = manifest["id"].as_str().unwrap().to_owned();
                    let version = manifest["version"].as_u64().unwrap();
                    let code_hash = prefrontal_core_store::flow_install::code_hash(
                        &params.script,
                        &params.manifest,
                    );
                    let key = (package.clone(), version);
                    #[cfg(any(test, feature = "test-support"))]
                    let card_pending = with_persona && state.pending_packages.contains(&key);
                    let new = !state.packages.contains_key(&key);
                    if let Some(old) = state.packages.get(&key) {
                        if old.code_hash != code_hash {
                            return Err(ErrorBody::new(
                                "package_version_conflict",
                                "registered bytes differ",
                            ));
                        }
                    } else {
                        state.packages.insert(
                            key,
                            PackageGetReply {
                                package: package.clone(),
                                version,
                                code_hash: code_hash.clone(),
                                script: params.script,
                                manifest: params.manifest,
                            },
                        );
                    }
                    let mut reply = json!({"package": package, "version": version, "code_hash": code_hash, "new": new});
                    if request["params"]["catalog"].is_object() {
                        reply["state"] = json!("approved");
                        reply["outcome"] = json!("approved");
                    }
                    #[cfg(any(test, feature = "test-support"))]
                    if card_pending {
                        let mut reply = reply;
                        reply["persona"] =
                            json!({"approved": false, "card": "filed", "reason": "bound_template"});
                        return Ok(reply);
                    }
                    Ok(reply)
                }
                "package.get" => {
                    let params: PackageGetParams = serde_json::from_value(params).unwrap();
                    state
                        .packages
                        .get(&(params.package, params.version))
                        .map(|p| serde_json::to_value(p).unwrap())
                        .ok_or_else(|| ErrorBody::new("package_unknown", "version not registered"))
                }
                "package.catalog_status" => Ok(json!({"applied": true})),
                #[cfg(any(test, feature = "test-support"))]
                "flow.install_status" => {
                    let key = (
                        params["flow_id"].as_str().unwrap().to_owned(),
                        params["version"].as_u64().unwrap(),
                    );
                    let status = state
                        .install_status
                        .get(&key)
                        .map(String::as_str)
                        .unwrap_or_else(|| {
                            if state.pending_packages.contains(&key) {
                                "pending"
                            } else if state.packages.contains_key(&key) {
                                "active"
                            } else {
                                "unknown"
                            }
                        });
                    Ok(
                        json!({"state": status, "code_hash": state.packages.get(&key).map(|p| &p.code_hash)}),
                    )
                }
                method @ ("flow.instance.ensure" | "flow.instance.remove") => {
                    let package = params["package"].as_str().unwrap().to_owned();
                    let agent = params["agent_id"].as_str().unwrap().to_owned();
                    let generation = params["generation"].as_u64().unwrap();
                    let version = if method == "flow.instance.ensure" {
                        Some(params["version"].as_u64().unwrap())
                    } else {
                        None
                    };
                    let key = (package.clone(), agent.clone());
                    if let Some(old) = state.mutations.get(&key) {
                        if generation < old.generation {
                            let mut error =
                                ErrorBody::new("generation_stale", "a later generation applied");
                            error.detail = Some(json!({"current": old.generation}));
                            return Err(error);
                        }
                        if generation == old.generation {
                            return if version == old.version {
                                Ok(old.reply.clone())
                            } else {
                                Err(ErrorBody::new(
                                    "generation_conflict",
                                    "operation or version differs",
                                ))
                            };
                        }
                    }
                    let flow_id = instance_id(&package, &agent);
                    let reply = if let Some(version) = version {
                        #[cfg(any(test, feature = "test-support"))]
                        if state.pending_packages.contains(&(package.clone(), version)) {
                            return Err(ErrorBody::new(
                                "version_pending",
                                "fixture package awaits Basal approval",
                            ));
                        }
                        if !state.packages.contains_key(&(package, version)) {
                            return Err(ErrorBody::new(
                                "package_unknown",
                                "version not registered",
                            ));
                        }
                        if !state.agents.contains(&agent) {
                            return Err(ErrorBody::new("agent_unknown", "agent not known"));
                        }
                        let previous = state.instances.insert(key.clone(), (version, false));
                        json!({"flow_id": flow_id, "generation": generation, "new": previous.is_none(),
                            "previous_version": previous.map(|(v, _)| v)})
                    } else {
                        let removed = if let Some((_, removed)) = state.instances.get_mut(&key) {
                            let changed = !*removed;
                            *removed = true;
                            changed
                        } else {
                            false
                        };
                        json!({"flow_id": flow_id, "generation": generation, "removed": removed})
                    };
                    state.mutations.insert(
                        key,
                        Mutation {
                            generation,
                            version,
                            reply: reply.clone(),
                        },
                    );
                    Ok(reply)
                }
                "flow.instantiate" => {
                    let mut params = params;
                    let template = params["template"].as_str().unwrap();
                    if let Some(by) = state.superseded.get(template) {
                        let mut error = ErrorBody::new("template_moved", "this template moved to a catalog package; start copies from detail.use");
                        error.detail = Some(json!({"use":by}));
                        return Err(error);
                    }
                    let catalog_version = state
                        .catalog_templates
                        .as_ref()
                        .and_then(|templates| templates.get(template))
                        .copied();
                    if let Some(version) = catalog_version {
                        assert!(params.get("version").is_none());
                        params["version"] = json!(version);
                    }
                    let p: InstantiateParams = serde_json::from_value(params).unwrap();
                    let key = (p.template.clone(), p.version);
                    #[cfg(any(test, feature = "test-support"))]
                    if state.pending_packages.contains(&key) {
                        return Err(ErrorBody::new(
                            "version_pending",
                            "fixture package awaits Basal approval",
                        ));
                    }
                    if (catalog_version.is_none() && !state.packages.contains_key(&key))
                        || !state.agents.contains(&p.agent_id)
                    {
                        return Err(ErrorBody::new(
                            "agent_unknown",
                            "fixture agent or package is unknown",
                        ));
                    }
                    let identity =
                        serde_json::to_vec(&json!([p.template, p.agent_id, p.params])).unwrap();
                    let hash = blake3::hash(&identity).to_hex();
                    let flow_id = format!("{}_{}", p.template, &hash[..16]);
                    let now = self.template_now.load(Ordering::SeqCst);
                    let days = p
                        .expires_in
                        .strip_suffix('d')
                        .unwrap()
                        .parse::<i64>()
                        .unwrap();
                    let requested = now + days * 86_400_000;
                    let new = !state.template_instances.contains_key(&flow_id);
                    let (expiry, ended) = state
                        .template_instances
                        .entry(flow_id.clone())
                        .or_insert((0, false));
                    *expiry = (*expiry).max(requested);
                    *ended = false;
                    Ok(
                        json!({"flow_id":flow_id,"agent_id":p.agent_id,"template":p.template,"version":p.version,
                        "params":p.params,"expires_at":*expiry,"new":new,"next_fire_at_ms":null,"fire_is_due":false}),
                    )
                }
                "flow.instance.end" => {
                    let p: InstanceEndParams = serde_json::from_value(params).unwrap();
                    let (_, ended) = state
                        .template_instances
                        .get_mut(&p.flow_id)
                        .ok_or_else(|| ErrorBody::new("not_found", "fixture flow is unknown"))?;
                    let was_live = !*ended;
                    *ended = true;
                    Ok(json!({"flow_id":p.flow_id,"ended":was_live}))
                }
                "flow.instance.live" => Ok(json!({"instances": []})),
                "events_get" => Ok(json!({
                    "body": "fixture body", "digest": "fixture digest",
                    "event_key": params["event_key"], "event_name": params["event_name"],
                })),
                "flow.revoked_install_ids" => Ok(json!({"install_ids": [], "next": null})),
                "flow.list" => Ok(json!({"as_of": 1, "flows": []})),
                other => panic!("unexpected stand-in op: {other}"),
            }
        }
    }

    fn instance_id(package: &str, agent: &str) -> String {
        let mut hash = blake3::Hasher::new();
        hash.update(b"basal-instance-id-v1\0");
        for part in [package, agent] {
            hash.update(&(part.len() as u64).to_le_bytes());
            hash.update(part.as_bytes());
        }
        format!("{package}_{}", &hash.finalize().to_hex()[..16])
    }

    pub struct Dialer(pub Arc<Basal>);

    impl BasalCoreDialer for Dialer {
        fn open_core(&self) -> BoxFuture<'_, Result<Arc<dyn FlowRoute>, RouteOpenFailure>> {
            Box::pin(async move {
                let _id = self.0.opens.fetch_add(1, Ordering::SeqCst);
                Ok(Arc::new(Route {
                    basal: Arc::clone(&self.0),
                    generation: self.0.connection_generation.load(Ordering::SeqCst),
                    #[cfg(any(test, feature = "test-support"))]
                    id: _id,
                }) as Arc<dyn FlowRoute>)
            })
        }
    }

    struct Route {
        basal: Arc<Basal>,
        generation: usize,
        #[cfg(any(test, feature = "test-support"))]
        id: usize,
    }

    impl FlowRoute for Route {
        fn call(&self, body: Vec<u8>) -> BoxFuture<'_, Result<Vec<u8>, FlowCallFailure>> {
            Box::pin(async move {
                let request: Value = serde_json::from_slice(&body).unwrap();
                if request["method"] == "package.supersede"
                    && self.basal.state.lock().unwrap().catalog_templates.is_none()
                {
                    return Err(FlowCallFailure::Refused(ErrorBody::new(
                        "unknown_method",
                        "unknown_method",
                    )));
                }
                #[cfg(any(test, feature = "test-support"))]
                self.basal
                    .attempts
                    .lock()
                    .unwrap()
                    .push((self.id, body.clone()));
                if self.generation != self.basal.connection_generation.load(Ordering::SeqCst) {
                    return Err(FlowCallFailure::NotSent("connection was retired".into()));
                }
                let control = {
                    let mut controls = self.basal.controls.lock().unwrap();
                    match controls.front() {
                        #[cfg(any(test, feature = "test-support"))]
                        Some(Control::RefuseEnsureFor(package, error)) => {
                            let request: Value = serde_json::from_slice(&body).unwrap();
                            if request["method"] == "flow.instance.ensure"
                                && request["params"]["package"] == *package
                            {
                                let refusal = Control::RefuseBody(error.clone());
                                controls.pop_front();
                                Some(refusal)
                            } else {
                                None
                            }
                        }
                        _ => controls.pop_front(),
                    }
                };
                if matches!(control, Some(Control::NotSent)) {
                    return Err(FlowCallFailure::NotSent(
                        "request did not leave core".into(),
                    ));
                }
                if let Some(Control::PauseBefore(pause)) = &control {
                    pause.entered.notify_one();
                    pause.release.notified().await;
                }
                if let Some(Control::Refuse(code)) = &control {
                    self.basal
                        .sends
                        .lock()
                        .unwrap()
                        .push(serde_json::from_slice(&body).unwrap());
                    return Err(FlowCallFailure::Refused(ErrorBody::new(
                        *code,
                        "fixture refusal",
                    )));
                }
                if let Some(Control::RefuseBody(error)) = &control {
                    self.basal
                        .sends
                        .lock()
                        .unwrap()
                        .push(serde_json::from_slice(&body).unwrap());
                    return Err(FlowCallFailure::Refused(error.clone()));
                }
                let result = self
                    .basal
                    .apply(request)
                    .map_err(FlowCallFailure::Refused)?;
                #[cfg(any(test, feature = "test-support"))]
                let result = if let Some(Control::ReplyPersona(ref persona)) = control {
                    let mut result = result;
                    result["persona"] = persona.clone();
                    result
                } else {
                    result
                };
                match control {
                    Some(Control::PauseReply(pause)) => {
                        pause.entered.notify_one();
                        pause.release.notified().await;
                    }
                    Some(Control::PauseLostReply(pause)) => {
                        pause.entered.notify_one();
                        pause.release.notified().await;
                        return Err(FlowCallFailure::RouteLost("applied, reply dropped".into()));
                    }
                    Some(Control::DelayReply(delay)) => tokio::time::sleep(delay).await,
                    Some(Control::DropReply) => {
                        return Err(FlowCallFailure::RouteLost("applied, reply dropped".into()))
                    }
                    Some(Control::UpgradeCut) => {
                        self.basal
                            .connection_generation
                            .fetch_add(1, Ordering::SeqCst);
                        return Err(FlowCallFailure::RouteLost(
                            "connection cut after apply".into(),
                        ));
                    }
                    _ => {}
                }
                Ok(serde_json::to_vec(&json!({"result": result})).unwrap())
            })
        }

        fn close(&self) -> BoxFuture<'_, ()> {
            Box::pin(async {})
        }
    }
}

#[cfg(test)]
mod tests {
    use super::stand_in::{Basal, Control, Dialer, Pause};
    use super::*;
    use serde_json::{json, Value};
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    pub const AGENT: &str = "agent_0000000000000101";
    // Exact bytes from test-vectors/flow-packages-v1/packages.md, code-hash vector.
    pub const MANIFEST: &str = r#"{"format":1,"id":"dark-wake","version":4,"purpose":"Nudge this agent when its session goes quiet.","trigger":{"schedule":{"interval":"15m"}},"sinks":[{"agent":"$self","digest_max":"wake"}],"status":["$self"],"facts":{"targets":["$self"]}}"#;

    fn fixture() -> (Arc<Basal>, Arc<BasalCoreClient>) {
        let basal = Arc::new(Basal::default());
        basal.agent(AGENT);
        let client = Arc::new(BasalCoreClient::new(Arc::new(Dialer(basal.clone()))));
        (basal, client)
    }

    async fn register(client: &BasalCoreClient, version: u64) -> PackageRegisterReply {
        client
            .package_register(&PackageRegisterParams {
                script: "// package script bytes\n".into(),
                manifest: MANIFEST.replace("\"version\":4", &format!("\"version\":{version}")),
            })
            .await
            .unwrap()
    }

    fn ensure(version: u64, generation: u64) -> InstanceEnsureParams {
        InstanceEnsureParams {
            package: "dark-wake".into(),
            version,
            agent_id: AGENT.into(),
            generation,
        }
    }

    fn remove(generation: u64) -> InstanceRemoveParams {
        InstanceRemoveParams {
            package: "dark-wake".into(),
            agent_id: AGENT.into(),
            generation,
        }
    }

    fn refused<T: std::fmt::Debug>(result: Result<T, BasalCoreError>, code: &str) -> ErrorBody {
        let BasalCoreError::Refused(error) = result.unwrap_err() else {
            panic!("expected basal refusal");
        };
        assert_eq!(error.code, code);
        error
    }

    #[cfg(test)]
    #[tokio::test]
    async fn typed_package_calls_preserve_exact_bytes_and_contract_hash() {
        let (_, client) = fixture();
        let first = register(&client, 4).await;
        assert_eq!(
            first,
            PackageRegisterReply {
                package: "dark-wake".into(),
                version: 4,
                code_hash: "443a9c90ca55ba548bfb2fc5b496916ac46e96605be0b2be9469de40bd09743c"
                    .into(),
                new: true,
                outcome: None,
                state: None,
                card_id: None,
            }
        );
        assert!(!register(&client, 4).await.new);
        let get = PackageGetParams {
            package: "dark-wake".into(),
            version: 4,
        };
        let bytes = client.package_get(&get).await.unwrap();
        assert_eq!(bytes.script, "// package script bytes\n");
        assert_eq!(bytes.manifest, MANIFEST);
        assert_eq!(
            (bytes.package, bytes.version, bytes.code_hash),
            (first.package, first.version, first.code_hash)
        );
        refused(
            client
                .package_register(&PackageRegisterParams {
                    script: "changed".into(),
                    manifest: MANIFEST.into(),
                })
                .await,
            "package_version_conflict",
        );
        refused(
            client
                .package_get(&PackageGetParams { version: 5, ..get })
                .await,
            "package_unknown",
        );
    }

    #[cfg(test)]
    #[tokio::test]
    async fn refused_bytes_are_not_sent_to_basal_again_until_the_recheck_but_new_bytes_are() {
        let (basal, client) = fixture();
        let registers = || {
            basal
                .sends
                .lock()
                .unwrap()
                .iter()
                .filter(|request| request["method"] == "package.register")
                .count()
        };
        let params = PackageRegisterParams {
            script: "// package script bytes\n".into(),
            manifest: MANIFEST.into(),
        };
        basal.control(Control::Refuse("explanation_required"));
        refused(
            client.package_register(&params).await,
            "explanation_required",
        );
        for _ in 0..5 {
            refused(
                client.package_register(&params).await,
                "explanation_required",
            );
        }
        assert_eq!(registers(), 1, "refused bytes went to basal again");
        let changed = PackageRegisterParams {
            script: "// changed package script bytes\n".into(),
            ..params
        };
        client.package_register(&changed).await.unwrap();
        assert_eq!(registers(), 2, "changed bytes must be sent at once");
    }

    #[tokio::test]
    async fn only_the_structured_daemon_upgrade_refusal_bypasses_registration_cache() {
        let (basal, client) = fixture();
        let params = PackageRegisterParams {
            script: "// package script bytes\n".into(),
            manifest: MANIFEST.into(),
        };
        let mut upgrade = ErrorBody::new(MODULE_RELOADING, "upgrade fence");
        upgrade.detail = Some(json!({"reason": "daemon_upgrade"}));
        basal.control(Control::RefuseBody(upgrade.clone()));
        assert_eq!(
            refused(client.package_register(&params).await, MODULE_RELOADING),
            upgrade
        );
        assert_eq!(basal.sends.lock().unwrap().len(), 1);

        // The default recheck interval has not elapsed, but the fence is gone.
        assert!(client.package_register(&params).await.unwrap().new);
        assert_eq!(basal.sends.lock().unwrap().len(), 2);

        let mut other_reload = ErrorBody::new(MODULE_RELOADING, "ordinary refusal");
        other_reload.detail = Some(json!({"reason": "module_restart"}));
        basal.control(Control::RefuseBody(other_reload.clone()));
        for _ in 0..2 {
            assert_eq!(
                refused(client.package_register(&params).await, MODULE_RELOADING),
                other_reload
            );
        }
        assert_eq!(basal.sends.lock().unwrap().len(), 3);
    }

    #[tokio::test]
    async fn catalog_registration_returns_the_upgrade_refusal_and_reaches_basal_afterward() {
        let (basal, client) = fixture();
        let params = PackageRegisterParams {
            script: "// package script bytes\n".into(),
            manifest: MANIFEST.into(),
        };
        let catalog = PackageCatalogIdentity {
            install_id: "catalog-install",
            name: "dark-wake",
            version: "1.0.0",
            abilities: vec!["wake".into()],
        };
        let mut upgrade = ErrorBody::new(MODULE_RELOADING, "upgrade fence");
        upgrade.detail = Some(json!({"reason": "daemon_upgrade"}));
        basal.control(Control::RefuseBody(upgrade.clone()));
        assert_eq!(
            refused(
                client.package_register_catalog(&params, &catalog).await,
                MODULE_RELOADING
            ),
            upgrade
        );
        assert_eq!(basal.sends.lock().unwrap().len(), 1);
        assert!(
            client
                .package_register_catalog(&params, &catalog)
                .await
                .unwrap()
                .new
        );
        assert_eq!(basal.sends.lock().unwrap().len(), 2);
    }

    #[cfg(test)]
    #[tokio::test]
    async fn a_restore_that_the_person_has_not_looked_at_refuses_nothing_for_good() {
        let recorded: Vec<Value> = serde_json::from_str(include_str!(
            "../../../test-vectors/basal-restore-pending-v1/restore-pending-v1.json"
        ))
        .unwrap();
        let (basal, client) = fixture();
        for sample in &recorded {
            let refusal: ErrorBody = serde_json::from_value(sample["error"].clone()).unwrap();
            assert_eq!(refusal.code, RESTORE_PENDING);
            basal.control(Control::RefuseBody(refusal.clone()));
            assert!(matches!(
                client.instance_live().await,
                Err(BasalCoreError::RouteLost(_))
            ));
            basal.control(Control::RefuseBody(refusal.clone()));
            let params = PackageRegisterParams {
                script: "// package script bytes\n".into(),
                manifest: MANIFEST.into(),
            };
            assert!(matches!(
                client.package_register(&params).await,
                Err(BasalCoreError::RouteLost(_))
            ));
            register(&client, 4).await;
            basal.control(Control::RefuseBody(refusal));
            assert!(matches!(
                client.instance_ensure(&ensure(4, 1)).await,
                Err(BasalCoreError::RouteLost(_))
            ));
            client.instance_ensure(&ensure(4, 1)).await.unwrap();
        }
    }

    #[cfg(test)]
    #[tokio::test]
    async fn registration_refusal_logs_preserve_body_and_only_repeat_after_change_or_recovery() {
        let basal = Arc::new(Basal::default());
        basal.agent(AGENT);
        // Every call here must reach basal, so the client rechecks refused bytes at once.
        let client = BasalCoreClient::new(Arc::new(Dialer(basal.clone())))
            .with_refused_registration_recheck(Duration::ZERO);
        let captured = crate::log_capture::LogCapture::default();
        let _subscriber = tracing::subscriber::set_default(captured.clone());
        let params = PackageRegisterParams {
            script: "// package script bytes\n".into(),
            manifest: MANIFEST.into(),
        };
        let mut refusal = ErrorBody::new("fixture_refusal", "registration refused");
        refusal.detail = Some(json!({"field":"ops","cause":"first"}));
        for _ in 0..2 {
            basal.control(Control::RefuseBody(refusal.clone()));
            assert_eq!(
                refused(client.package_register(&params).await, "fixture_refusal"),
                refusal
            );
        }
        refusal.detail = Some(json!({"field":"ops","cause":"second"}));
        for _ in 0..2 {
            basal.control(Control::RefuseBody(refusal.clone()));
            assert_eq!(
                refused(client.package_register(&params).await, "fixture_refusal"),
                refusal
            );
        }
        client.package_register(&params).await.unwrap();
        basal.control(Control::RefuseBody(refusal.clone()));
        assert_eq!(
            refused(client.package_register(&params).await, "fixture_refusal"),
            refusal
        );
        let logs: Vec<_> = captured
            .entries()
            .into_iter()
            .filter(|(_, line)| line.contains("basal package.register refused"))
            .collect();
        assert_eq!(logs.len(), 3, "{logs:?}");
        assert!(logs[0].1.contains("fixture_refusal"));
        assert!(logs[0].1.contains("registration refused"));
        assert!(logs[0].1.contains("first"));
        assert!(logs[0].1.contains("code_hash="));
        assert!(logs[1].1.contains("second"));
        assert!(logs[2]
            .1
            .contains(&serde_json::to_value(&refusal).unwrap().to_string()));
    }

    #[cfg(test)]
    #[tokio::test]
    async fn generations_apply_higher_replay_identical_and_refuse_conflict_and_stale() {
        let (basal, client) = fixture();
        register(&client, 4).await;
        register(&client, 5).await;
        let first = client.instance_ensure(&ensure(4, 1)).await.unwrap();
        assert_eq!(
            first,
            InstanceEnsureReply {
                flow_id: "dark-wake_475cb6ec0302bab9".into(),
                generation: 1,
                new: true,
                previous_version: None
            }
        );
        assert_eq!(client.instance_ensure(&ensure(4, 1)).await.unwrap(), first);
        refused(
            client.instance_ensure(&ensure(5, 1)).await,
            "generation_conflict",
        );
        refused(
            client.instance_remove(&remove(1)).await,
            "generation_conflict",
        );
        let upgrade = client.instance_ensure(&ensure(5, 2)).await.unwrap();
        assert_eq!((upgrade.new, upgrade.previous_version), (false, Some(4)));
        let same = client.instance_ensure(&ensure(5, 3)).await.unwrap();
        assert_eq!((same.new, same.previous_version), (false, Some(5)));
        let removed = client.instance_remove(&remove(4)).await.unwrap();
        assert!(removed.removed);
        assert_eq!(removed.generation, 4);
        assert_eq!(client.instance_remove(&remove(4)).await.unwrap(), removed);
        refused(
            client.instance_ensure(&ensure(5, 4)).await,
            "generation_conflict",
        );
        assert_eq!(
            refused(
                client.instance_ensure(&ensure(4, 3)).await,
                "generation_stale"
            )
            .detail,
            Some(json!({"current": 4}))
        );
        assert!(!client.instance_remove(&remove(5)).await.unwrap().removed);
        let restored = client.instance_ensure(&ensure(4, 6)).await.unwrap();
        assert_eq!((restored.new, restored.previous_version), (false, Some(5)));
        assert_eq!(basal.instance("dark-wake", AGENT), Some((4, false)));
        assert_eq!(basal.current("dark-wake", AGENT), Some(6));
    }

    #[cfg(test)]
    #[tokio::test]
    async fn remove_without_instance_records_generation_and_unknown_refusals_record_nothing() {
        let (basal, client) = fixture();
        refused(
            client.instance_ensure(&ensure(4, 8)).await,
            "package_unknown",
        );
        assert_eq!(basal.current("dark-wake", AGENT), None);
        register(&client, 4).await;
        let unknown = InstanceEnsureParams {
            agent_id: "agent_unknown".into(),
            ..ensure(4, 8)
        };
        refused(client.instance_ensure(&unknown).await, "agent_unknown");
        assert_eq!(basal.current("dark-wake", "agent_unknown"), None);
        basal.agent("agent_unknown");
        assert!(client.instance_ensure(&unknown).await.unwrap().new);
        let removal = client.instance_remove(&remove(9)).await.unwrap();
        assert!(!removal.removed);
        assert_eq!(client.instance_remove(&remove(9)).await.unwrap(), removal);
        assert_eq!(basal.current("dark-wake", AGENT), Some(9));
        assert_eq!(basal.instance("dark-wake", AGENT), None);
        assert_eq!(
            refused(
                client.instance_ensure(&ensure(4, 8)).await,
                "generation_stale"
            )
            .detail,
            Some(json!({"current": 9}))
        );
        // remove requires neither a registered package nor a known agent.
        client
            .instance_remove(&InstanceRemoveParams {
                package: "missing".into(),
                agent_id: "missing".into(),
                generation: 1,
            })
            .await
            .unwrap();
        assert_eq!(basal.current("missing", "missing"), Some(1));
    }

    #[cfg(test)]
    #[tokio::test]
    async fn dropped_reply_resends_the_identical_generation_and_first_reply_once() {
        let (basal, client) = fixture();
        register(&client, 4).await;
        basal.control(Control::DropReply);
        let reply = client.instance_ensure(&ensure(4, 42)).await.unwrap();
        assert!(reply.new);
        assert_eq!(reply.previous_version, None);
        assert_eq!(reply.generation, 42);
        let sends = basal.sends.lock().unwrap();
        assert_eq!(sends.len(), 3);
        assert_eq!(sends[1], sends[2]);
        assert_eq!(
            sends[1],
            json!({"method": "flow.instance.ensure", "params": {
            "package": "dark-wake", "version": 4, "agent_id": AGENT, "generation": 42 }})
        );
        assert_eq!(basal.opens.load(Ordering::SeqCst), 2);
    }

    #[derive(Clone, Copy)]
    enum RouteFault {
        NotSent,
        LostReply,
        UpgradeCut,
    }

    async fn check_route_failure<R: std::fmt::Debug>(
        basal: &Basal,
        fault: RouteFault,
        method: &str,
        safe_to_replay: bool,
        call: impl std::future::Future<Output = Result<R, BasalCoreError>>,
    ) -> Option<R> {
        let first_attempt = basal.attempts.lock().unwrap().len();
        let first_send = basal.sends.lock().unwrap().len();
        let not_sent = matches!(fault, RouteFault::NotSent);
        basal.control(match fault {
            RouteFault::NotSent => Control::NotSent,
            RouteFault::LostReply => Control::DropReply,
            RouteFault::UpgradeCut => Control::UpgradeCut,
        });
        let result = call.await;
        let attempts = basal.attempts.lock().unwrap();
        let attempts = &attempts[first_attempt..];
        let sends = basal.sends.lock().unwrap();
        let sends = &sends[first_send..];

        if not_sent || safe_to_replay {
            assert_eq!(attempts.len(), 2, "{method}");
            assert_ne!(attempts[0].0, attempts[1].0, "{method} reused its route");
            assert_eq!(attempts[0].1, attempts[1].1, "{method} changed its bytes");
            assert_eq!(sends.len(), if not_sent { 1 } else { 2 }, "{method}");
            assert_eq!(sends[0]["method"], method);
            Some(result.unwrap())
        } else {
            assert_eq!(attempts.len(), 1, "{method} must not be resent");
            assert_eq!(sends.len(), 1, "{method}");
            assert_eq!(sends[0]["method"], method);
            assert!(matches!(
                result.unwrap_err(),
                BasalCoreError::OutcomeUnknown { method: unknown, .. } if unknown == method
            ));
            None
        }
    }

    async fn management_replay_rows(fault: RouteFault) {
        let (basal, client) = fixture();
        let not_sent = matches!(fault, RouteFault::NotSent);
        macro_rules! check {
            ($method:literal, $safe:expr, $call:expr) => {
                check_route_failure(&basal, fault, $method, $safe, $call).await
            };
        }

        let params = PackageRegisterParams {
            script: "// package script bytes\n".into(),
            manifest: MANIFEST.into(),
        };
        let registered =
            check!("package.register", true, client.package_register(&params)).unwrap();
        assert_eq!(registered.new, not_sent);
        let catalog_params = PackageRegisterParams {
            manifest: MANIFEST.replace("\"version\":4", "\"version\":5"),
            ..params.clone()
        };
        let catalog = PackageCatalogIdentity {
            install_id: "catalog-install",
            name: "dark-wake",
            version: "1.0.0",
            abilities: vec!["wake".into()],
        };
        let catalog_registered = check!(
            "package.register",
            true,
            client.package_register_catalog(&catalog_params, &catalog)
        )
        .unwrap();
        assert_eq!(catalog_registered.new, not_sent);
        assert_eq!(
            basal.sends.lock().unwrap().last().unwrap()["params"]["catalog"],
            json!(catalog)
        );

        let get = PackageGetParams {
            package: "dark-wake".into(),
            version: 4,
        };
        let read = check!("package.get", true, client.package_get(&get)).unwrap();
        assert_eq!(
            (read.script, read.manifest),
            (params.script, params.manifest)
        );
        let ensured = check!(
            "flow.instance.ensure",
            true,
            client.instance_ensure(&ensure(4, 41))
        )
        .unwrap();
        assert!(ensured.new);
        assert_eq!(ensured.generation, 41);
        let removed = check!(
            "flow.instance.remove",
            true,
            client.instance_remove(&remove(42))
        )
        .unwrap();
        assert!(removed.removed);
        assert_eq!(removed.generation, 42);
        assert_eq!(basal.current("dark-wake", AGENT), Some(42));
        assert_eq!(basal.instance("dark-wake", AGENT), Some((4, true)));

        check!("flow.instance.live", true, client.instance_live()).unwrap();
        check!(
            "events_get",
            true,
            client.events_get(&crate::bus::module_events::EventsGetRequest {
                event_key: "flow-event".into(),
                event_name: crate::flow_approvals::VERSION_EVENT.into(),
            })
        )
        .unwrap();
        check!(
            "flow.revoked_install_ids",
            true,
            client.revoked_install_ids(&crate::flow_approvals::RevokedPageRequest { after: None })
        )
        .unwrap();

        let instantiate = InstantiateParams {
            template: "dark-wake".into(),
            version: 4,
            expires_in: "2d".into(),
            agent_id: AGENT.into(),
            params: Default::default(),
        };
        let existing = client
            .instantiate(&InstantiateParams {
                params: [("fixture".into(), json!("for end"))].into(),
                ..instantiate.clone()
            })
            .await
            .unwrap();
        if let Some(reply) = check!("flow.instantiate", false, client.instantiate(&instantiate)) {
            assert!(reply.new);
        }
        if let Some(reply) = check!(
            "flow.instance.end",
            false,
            client.instance_end(&InstanceEndParams {
                flow_id: existing.flow_id
            })
        ) {
            assert!(reply.ended);
        }
        if let Some(reply) = check!(
            "package.catalog_status",
            false,
            client.package_catalog_status(&PackageCatalogStatus {
                package: "dark-wake",
                version: 5,
                state: CatalogPinState::Revoked,
                observed_at_ms: 100,
                catalog: None,
            })
        ) {
            assert!(reply.applied);
        }

        // Even without a resend, the next call must not use the lost route.
        let opens = basal.opens.load(Ordering::SeqCst);
        client.instance_live().await.unwrap();
        assert_eq!(
            basal.opens.load(Ordering::SeqCst),
            opens + if not_sent { 0 } else { 1 }
        );
    }

    #[tokio::test]
    async fn not_sent_resends_every_management_method() {
        management_replay_rows(RouteFault::NotSent).await;
    }

    #[tokio::test]
    async fn lost_reply_only_resends_replay_safe_management_methods() {
        management_replay_rows(RouteFault::LostReply).await;
    }

    #[tokio::test]
    async fn upgrade_cut_only_resends_replay_safe_management_methods() {
        management_replay_rows(RouteFault::UpgradeCut).await;
    }

    #[cfg(test)]
    #[tokio::test]
    async fn repeated_reply_loss_is_uncertain_but_recovery_replays_the_first_reply() {
        let (basal, client) = fixture();
        register(&client, 4).await;
        basal.control(Control::DropReply);
        basal.control(Control::DropReply);
        assert!(matches!(
            client.instance_ensure(&ensure(4, 1)).await,
            Err(BasalCoreError::RouteLost(_))
        ));
        assert_eq!(basal.current("dark-wake", AGENT), Some(1));
        let recovered = client.instance_ensure(&ensure(4, 1)).await.unwrap();
        assert!(recovered.new);
        assert_eq!(recovered.previous_version, None);
        assert_eq!(basal.opens.load(Ordering::SeqCst), 3);
    }

    #[cfg(test)]
    #[tokio::test]
    async fn paused_ensure_cannot_restore_an_instance_after_a_newer_remove() {
        let (basal, client) = fixture();
        register(&client, 4).await;
        let pause = Arc::new(Pause::default());
        basal.control(Control::PauseBefore(pause.clone()));
        let pending = {
            let client = client.clone();
            tokio::spawn(async move { client.instance_ensure(&ensure(4, 1)).await })
        };
        tokio::time::timeout(Duration::from_secs(2), pause.entered.notified())
            .await
            .unwrap();
        let removed =
            tokio::time::timeout(Duration::from_secs(2), client.instance_remove(&remove(2)))
                .await
                .unwrap()
                .unwrap();
        assert!(!removed.removed);
        pause.release.notify_one();
        let result = tokio::time::timeout(Duration::from_secs(2), pending)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            refused(result, "generation_stale").detail,
            Some(json!({"current": 2}))
        );
        assert_eq!(basal.instance("dark-wake", AGENT), None);
        assert_eq!(basal.current("dark-wake", AGENT), Some(2));
    }

    #[tokio::test]
    async fn lost_ensure_reply_is_superseded_by_a_newer_remove_before_replay() {
        let (basal, client) = fixture();
        register(&client, 4).await;
        let pause = Arc::new(Pause::default());
        basal.control(Control::PauseLostReply(pause.clone()));
        let pending = {
            let client = client.clone();
            tokio::spawn(async move { client.instance_ensure(&ensure(4, 1)).await })
        };
        tokio::time::timeout(Duration::from_secs(2), pause.entered.notified())
            .await
            .unwrap();
        assert_eq!(basal.instance("dark-wake", AGENT), Some((4, false)));
        assert!(client.instance_remove(&remove(2)).await.unwrap().removed);
        pause.release.notify_one();

        let result = tokio::time::timeout(Duration::from_secs(2), pending)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            refused(result, "generation_stale").detail,
            Some(json!({"current": 2}))
        );
        assert_eq!(basal.instance("dark-wake", AGENT), Some((4, true)));
        assert_eq!(basal.current("dark-wake", AGENT), Some(2));
        let attempts = basal.attempts.lock().unwrap();
        assert_eq!(attempts.len(), 4);
        assert_eq!(attempts[1].1, attempts[3].1);
        assert_ne!(attempts[1].0, attempts[3].0);
    }

    #[cfg(test)]
    #[tokio::test]
    async fn an_applied_ensure_can_pause_its_reply_while_a_remove_applies() {
        let (basal, client) = fixture();
        register(&client, 4).await;
        let pause = Arc::new(Pause::default());
        basal.control(Control::PauseReply(pause.clone()));
        let pending = {
            let client = client.clone();
            tokio::spawn(async move { client.instance_ensure(&ensure(4, 1)).await })
        };
        tokio::time::timeout(Duration::from_secs(2), pause.entered.notified())
            .await
            .unwrap();
        assert_eq!(basal.instance("dark-wake", AGENT), Some((4, false)));
        assert!(
            tokio::time::timeout(Duration::from_secs(2), client.instance_remove(&remove(2)))
                .await
                .unwrap()
                .unwrap()
                .removed
        );
        pause.release.notify_one();
        let first = tokio::time::timeout(Duration::from_secs(2), pending)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(first.new);
        assert_eq!(first.generation, 1);
        assert_eq!(basal.instance("dark-wake", AGENT), Some((4, true)));
        assert_eq!(basal.current("dark-wake", AGENT), Some(2));
    }

    #[cfg(test)]
    #[tokio::test(start_paused = true)]
    async fn delayed_reply_is_not_completion_until_it_arrives() {
        let (basal, client) = fixture();
        register(&client, 4).await;
        basal.control(Control::DelayReply(Duration::from_secs(10)));
        let pending = {
            let client = client.clone();
            tokio::spawn(async move { client.instance_ensure(&ensure(4, 1)).await })
        };
        tokio::task::yield_now().await;
        assert_eq!(basal.instance("dark-wake", AGENT), Some((4, false)));
        assert!(!pending.is_finished());
        tokio::time::advance(Duration::from_secs(10)).await;
        assert!(pending.await.unwrap().unwrap().new);
        client.close().await;
    }

    struct ReplyDialer {
        reply: Vec<u8>,
        opens: std::sync::atomic::AtomicUsize,
    }

    struct ReplyRoute(Vec<u8>);

    impl BasalCoreDialer for ReplyDialer {
        fn open_core(&self) -> BoxFuture<'_, Result<Arc<dyn FlowRoute>, RouteOpenFailure>> {
            Box::pin(async move {
                self.opens.fetch_add(1, Ordering::SeqCst);
                Ok(Arc::new(ReplyRoute(self.reply.clone())) as Arc<dyn FlowRoute>)
            })
        }
    }

    impl FlowRoute for ReplyRoute {
        fn call(&self, _: Vec<u8>) -> BoxFuture<'_, Result<Vec<u8>, FlowCallFailure>> {
            Box::pin(async move { Ok(self.0.clone()) })
        }

        fn close(&self) -> BoxFuture<'_, ()> {
            Box::pin(async {})
        }
    }

    #[cfg(test)]
    #[tokio::test]
    async fn malformed_replies_are_uncertain_and_not_automatically_resent() {
        for reply in [
            b"not json".to_vec(),
            br#"{"result":{"flow_id":"id","new":true,"previous_version":null}}"#.to_vec(),
            br#"{"result":{"flow_id":"id","generation":"1","new":true,"previous_version":null}}"#
                .to_vec(),
        ] {
            let dialer = Arc::new(ReplyDialer {
                reply,
                opens: std::sync::atomic::AtomicUsize::new(0),
            });
            let client = BasalCoreClient::new(dialer.clone());
            assert!(matches!(
                client.instance_ensure(&ensure(4, 1)).await,
                Err(BasalCoreError::UnreadableReply {
                    method: "flow.instance.ensure",
                    ..
                })
            ));
            assert_eq!(dialer.opens.load(Ordering::SeqCst), 1);
        }
    }

    struct CoreTemplateVector(Value);

    impl BasalCoreDialer for CoreTemplateVector {
        fn open_core(&self) -> BoxFuture<'_, Result<Arc<dyn FlowRoute>, RouteOpenFailure>> {
            Box::pin(async { Ok(Arc::new(Self(self.0.clone())) as Arc<dyn FlowRoute>) })
        }
    }

    impl FlowRoute for CoreTemplateVector {
        fn call(&self, body: Vec<u8>) -> BoxFuture<'_, Result<Vec<u8>, FlowCallFailure>> {
            Box::pin(async move {
                assert_eq!(
                    serde_json::from_slice::<Value>(&body).unwrap(),
                    self.0["request"]
                );
                if let Some(error) = self.0.get("error") {
                    return Err(FlowCallFailure::Refused(
                        serde_json::from_value(error.clone()).unwrap(),
                    ));
                }
                Ok(serde_json::to_vec(&json!({"result":self.0["reply"]})).unwrap())
            })
        }

        fn close(&self) -> BoxFuture<'_, ()> {
            Box::pin(async {})
        }
    }

    #[tokio::test]
    async fn catalog_flow_ensure_uses_the_frozen_versionless_request_and_reply() {
        macro_rules! vector {
            ($name:literal) => {
                include_str!(concat!(
                    "../../../test-vectors/catalog-flows-v1/ensure-",
                    $name,
                    ".json"
                ))
            };
        }
        for bytes in [
            vector!("pending"),
            vector!("ensured"),
            vector!("declined"),
            vector!("not-installed"),
            vector!("refused-vault"),
            vector!("version-revoked"),
            vector!("catalog-install"),
            vector!("catalog-install-replaced-pending"),
            vector!("out-of-bound-pending"),
        ] {
            let sample: Value = serde_json::from_str(bytes).unwrap();
            let result = &sample["response"]["result"];
            let error = sample["response"].get("error");
            let mut route = json!({"request":sample["request"],"reply":result});
            if let Some(error) = error {
                route["error"] = error.clone();
            }
            let client = BasalCoreClient::new(Arc::new(CoreTemplateVector(route)));
            let params: InstanceRemoveParams =
                serde_json::from_value(sample["request"]["params"].clone()).unwrap();
            let reply = client.catalog_instance_ensure(&params).await;
            if let Some(error) = error {
                assert!(
                    matches!(reply, Err(BasalCoreError::Refused(body)) if json!(body.code) == error["code"])
                );
            } else {
                let reply = reply.unwrap();
                assert_eq!(json!(reply.flow_id), result["flow_id"]);
                assert_eq!(json!(reply.generation), result["generation"]);
                assert_eq!(json!(reply.state.as_str()), result["state"]);
                assert_eq!(json!(reply.card_id), result["card_id"]);
                assert_eq!(json!(reply.version), result["version"]);
                assert!(reply.seq.is_some());
                assert_eq!(json!(reply.seq), result["seq"]);
            }
        }
    }

    #[tokio::test]
    async fn catalog_flow_require_covered_replays_pinned_basal_vectors() {
        use sha2::{Digest, Sha256};

        macro_rules! vector {
            ($name:literal, $reason:expr) => {
                (
                    concat!("ensure-require-covered", $name, ".json"),
                    include_str!(concat!(
                        "../../../test-vectors/basal-reader-checks/catalog-flows-require-covered-v1/ensure-require-covered",
                        $name,
                        ".json"
                    )),
                    $reason,
                )
            };
        }
        let sums = include_str!(
            "../../../test-vectors/basal-reader-checks/catalog-flows-require-covered-v1/SHA256SUMS"
        );
        for (name, bytes, reason) in [
            vector!("", None),
            vector!("-repeat", None),
            vector!("-refused-bound", Some("bound")),
            vector!("-refused-connect_ref", Some("connect_ref")),
            vector!("-refused-not_installed", Some("not_installed")),
            vector!("-refused-revoked", Some("revoked")),
            vector!("-refused-secrets", Some("secrets")),
            vector!("-refused-template", Some("template")),
        ] {
            let checksum = format!("{:x}  {name}", Sha256::digest(bytes));
            assert!(sums.lines().any(|line| line == checksum), "{name}");
            let sample: Value = serde_json::from_str(bytes).unwrap();
            let response = &sample["response"];
            let mut route = json!({"request": sample["request"], "reply": response["result"]});
            if let Some(error) = response.get("error") {
                route["error"] = error.clone();
            }
            let client = BasalCoreClient::new(Arc::new(CoreTemplateVector(route)));
            let params: InstanceRemoveParams =
                serde_json::from_value(sample["request"]["params"].clone()).unwrap();
            let reply = client.catalog_instance_ensure_covered(&params).await;
            if let Some(reason) = reason {
                let Err(BasalCoreError::Refused(error)) = reply else {
                    panic!("expected a coverage refusal from {name}: {reply:?}");
                };
                assert_eq!(error.code, "catalog_copy_not_covered");
                assert_eq!(error.detail.as_ref().unwrap()["reason"], reason);
                assert_eq!(
                    error,
                    serde_json::from_value::<ErrorBody>(response["error"].clone()).unwrap()
                );
            } else {
                let reply = reply.unwrap();
                assert!(reply.covered_by_catalog_install(), "{name}");
                assert_eq!(reply.flow_id, "example--flow-watch_fa0c99df808d3088");
                assert_eq!(reply.generation, 1);
                assert_eq!(reply.version, Some(1));
                assert_eq!(reply.seq, Some(1));
            }
        }
    }

    #[tokio::test]
    async fn catalog_flow_ensure_ignores_unknown_approval_kind() {
        let bytes = include_str!(concat!(
            "../../../test-vectors/catalog-flows-v1/ensure-",
            "catalog-install",
            ".json"
        ));
        let mut sample: Value = serde_json::from_str(bytes).unwrap();
        sample["response"]["result"]["approval"]["kind"] = json!("catalog_install_v99");
        let result = sample["response"]["result"].clone();
        let route = json!({"request": sample["request"], "reply": result});
        let client = BasalCoreClient::new(Arc::new(CoreTemplateVector(route)));
        let params: InstanceRemoveParams =
            serde_json::from_value(sample["request"]["params"].clone()).unwrap();
        let reply = client.catalog_instance_ensure(&params).await.unwrap();
        assert_eq!(reply.state.as_str(), "ensured");
        assert_eq!(reply.card_id, None);
        assert_eq!(json!(reply.seq), result["seq"]);
    }

    #[cfg(test)]
    #[tokio::test]
    async fn pinned_core_template_vectors_use_the_real_client() {
        macro_rules! vector {
            ($name:literal) => {
                include_str!(concat!(
                    "../../../test-vectors/flow-instantiate-core-v1/",
                    $name,
                    ".json"
                ))
            };
        }
        for vector in [
            vector!("success"),
            vector!("repeat_extends"),
            vector!("end_success"),
            vector!("agent_unknown"),
            vector!("agent_moving"),
            vector!("param_missing"),
            vector!("lifetime_too_long"),
            vector!("instance_limit_reached"),
        ] {
            let sample: Value = serde_json::from_str(vector).unwrap();
            let client = BasalCoreClient::new(Arc::new(CoreTemplateVector(sample.clone())));
            let params = sample["request"]["params"].clone();
            let decoded = match sample["request"]["method"].as_str().unwrap() {
                "flow.instantiate" => client
                    .instantiate(&serde_json::from_value(params).unwrap())
                    .await
                    .map(|reply| json!(reply)),
                "flow.instance.end" => client
                    .instance_end(&serde_json::from_value(params).unwrap())
                    .await
                    .map(|reply| json!(reply)),
                unexpected => panic!("unexpected vector method {unexpected}"),
            };
            match decoded {
                Ok(reply) => assert_eq!(reply, sample["reply"], "{}", sample["name"]),
                Err(BasalCoreError::Refused(error)) => assert_eq!(
                    error,
                    serde_json::from_value::<ErrorBody>(sample["error"].clone()).unwrap(),
                    "{}",
                    sample["name"]
                ),
                Err(error) => panic!("{}: {error:?}", sample["name"]),
            }
        }
    }

    #[tokio::test]
    async fn agent_configuration_reads_pinned_basal_template_requirements() {
        use sha2::{Digest, Sha256};
        macro_rules! pinned {
            ($file:literal) => {
                include_str!(concat!(
                    "../../../test-vectors/basal-flows-phone-v1.8/",
                    $file
                ))
            };
        }
        let sums = [
            "6c205360c65738258fdb1cd39d97ea762230cda806d06fda6d65d343898124b2  templates-persona-title.json",
            "7f83822a9428d67409feb181d4bdabca0be9fefefbe6db07ba91a33c99835dad  templates.json",
        ];
        assert_eq!(pinned!("SHA256SUMS"), format!("{}\n", sums.join("\n")));
        for (sum, body, expected) in [
            (
                sums[0],
                pinned!("templates-persona-title.json"),
                &["phone-persona"][..],
            ),
            (
                sums[1],
                pinned!("templates.json"),
                &["phone-persona", "phone-template"][..],
            ),
        ] {
            assert_eq!(format!("{:x}", Sha256::digest(body)), &sum[..64]);
            let client = BasalCoreClient::new(Arc::new(CoreTemplateVector(json!({
                "request": {"method": "flow.templates", "params": {}},
                "reply": serde_json::from_str::<Value>(body).unwrap(),
            }))));
            let choices = client.templates().await.unwrap();
            assert_eq!(
                choices
                    .templates
                    .iter()
                    .map(|row| row.name.as_str())
                    .collect::<Vec<_>>(),
                expected
            );
            assert!(choices
                .templates
                .iter()
                .all(|row| row.requires.modules == ["mock", "plexus"]));
            let persona = choices
                .templates
                .iter()
                .find(|row| row.name == "phone-persona")
                .unwrap();
            assert_eq!(persona.agent_instantiable(), Some(false));
            assert_eq!(persona.purpose.as_deref(), Some("A test flow."));
            if let Some(template) = choices
                .templates
                .iter()
                .find(|row| row.name == "phone-template")
            {
                assert_eq!(template.version, 2);
                assert_eq!(template.agent_instantiable(), Some(true));
                assert!(template
                    .params
                    .iter()
                    .any(|param| param.name == "tone" && param.required));
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PackageRegisterParams {
    pub script: String,
    pub manifest: String,
}

pub struct CatalogCardApproval {
    pub card_id: String,
    pub agent_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize)]
pub struct FlowPersona {
    pub id: String,
    pub digest: String,
    pub source: FlowPersonaSource,
    // Declared last to match Basal's `Persona` field order (`id`, `digest`,
    // `source`, `title`). Absent when the persona has no display title, so
    // Basal keeps serving the id instead of a stale name.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
}

/// Basal's optional persona display title. Mirrors Basal's intake rule (`persona.title
/// must be 1 to 64 characters with no control characters or leading or trailing
/// whitespace`): a display name Basal would refuse is omitted instead of failing
/// the registration or ensure carrying it.
pub fn basal_persona_title(display_name: &str) -> Option<String> {
    if !(1..=64).contains(&display_name.chars().count())
        || display_name.chars().any(char::is_control)
        || display_name.trim() != display_name
    {
        return None;
    }
    Some(display_name.to_owned())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
pub struct FlowPersonaSource {
    pub kind: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub module: Option<&'static str>,
}

pub const PERSONA_SOURCE: FlowPersonaSource = FlowPersonaSource {
    kind: "module",
    module: Some("prefrontal"),
};

#[derive(Serialize)]
struct PersonaParams<'a, T> {
    #[serde(flatten)]
    params: &'a T,
    persona: &'a FlowPersona,
}

#[derive(Deserialize)]
struct PersonaReply<T> {
    #[serde(flatten)]
    reply: T,
    persona: Option<serde_json::Value>,
}

pub(crate) fn persona_refusal(error: &ErrorBody) -> Option<&serde_json::Value> {
    error
        .detail
        .as_ref()?
        .get("persona")
        .filter(|p| p.is_object())
}

/// Whether to warn that Basal refused this persona binding or left the version unapproved.
///
/// A version can already be approved without this persona approving it: by its own card, by an
/// import, by a policy, or by a kind Basal did not record. That reply still has
/// `persona.approved: false`, because a persona's approval never covers a template. Basal names
/// the approval on top-level `outcome` or `state` (`"approved"`), or only in a persona `reason`
/// that starts with `approved_by_`. None of those is a refusal or a deferral. A refusal is: the
/// binding was not made, even when the refusal's persona object names an approval reason.
pub(crate) fn persona_binding_should_warn(raw: &Result<serde_json::Value, BasalCoreError>) -> bool {
    match raw {
        Ok(reply) => reply_leaves_version_unapproved(reply),
        Err(BasalCoreError::Refused(error)) => persona_refusal(error).is_some(),
        Err(_) => false,
    }
}

fn reply_leaves_version_unapproved(reply: &serde_json::Value) -> bool {
    if field_is_approved(reply, "outcome") || field_is_approved(reply, "state") {
        return false;
    }
    let Some(persona) = reply.get("persona").filter(|persona| persona.is_object()) else {
        return false;
    };
    if persona.get("approved") == Some(&serde_json::Value::Bool(true)) {
        return false;
    }
    !persona_reason_is_approved_by(persona)
}

fn field_is_approved(value: &serde_json::Value, field: &str) -> bool {
    value.get(field).and_then(|found| found.as_str()) == Some("approved")
}

fn persona_reason_is_approved_by(persona: &serde_json::Value) -> bool {
    persona
        .get("reason")
        .and_then(|reason| reason.as_str())
        .is_some_and(|reason| reason.starts_with("approved_by_"))
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct RegistrationKey {
    hash: String,
    persona: Option<FlowPersona>,
}

#[derive(Debug, Serialize)]
pub struct PackageCatalogIdentity<'a> {
    pub install_id: &'a str,
    pub name: &'a str,
    pub version: &'a str,
    pub abilities: Vec<String>,
}

#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum CatalogPinState {
    Fresh,
    Stale,
    Revoked,
}

#[derive(Debug, Serialize)]
pub struct PackageCatalogStatus<'a> {
    pub package: &'a str,
    pub version: i64,
    pub state: CatalogPinState,
    pub observed_at_ms: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub catalog: Option<serde_json::Value>,
}

#[derive(Debug, Deserialize)]
pub struct PackageCatalogStatusReply {
    pub applied: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PackageRegisterReply {
    pub package: String,
    pub version: u64,
    pub code_hash: String,
    pub new: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub outcome: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub state: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub card_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PackageGetParams {
    pub package: String,
    pub version: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PackageGetReply {
    pub package: String,
    pub version: u64,
    pub script: String,
    pub manifest: String,
    pub code_hash: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InstanceEnsureParams {
    pub package: String,
    pub version: u64,
    pub agent_id: String,
    pub generation: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InstanceEnsureReply {
    pub flow_id: String,
    pub generation: u64,
    pub new: bool,
    pub previous_version: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InstanceRemoveParams {
    pub package: String,
    pub agent_id: String,
    pub generation: u64,
}

/// A catalog copy is selected by Basal's installed package name, not a version.
#[derive(Debug, Deserialize)]
pub struct CatalogInstanceEnsureReply {
    pub flow_id: String,
    pub generation: u64,
    pub state: prefrontal_core_store::catalog_flow::State,
    pub card_id: Option<String>,
    pub version: Option<u64>,
    pub seq: Option<u64>,
    pub approval: Option<serde_json::Value>,
}

impl CatalogInstanceEnsureReply {
    pub fn covered_by_catalog_install(&self) -> bool {
        self.state == prefrontal_core_store::catalog_flow::State::Ensured
            && self.card_id.is_none()
            && self
                .approval
                .as_ref()
                .and_then(|approval| approval["kind"].as_str())
                == Some("catalog_install")
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InstanceRemoveReply {
    pub flow_id: String,
    pub generation: u64,
    pub removed: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub seq: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InstantiateParams {
    pub template: String,
    pub version: u64,
    pub params: std::collections::BTreeMap<String, serde_json::Value>,
    pub expires_in: String,
    pub agent_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InstantiateReply {
    pub template: String,
    pub version: u64,
    pub params: std::collections::BTreeMap<String, serde_json::Value>,
    pub agent_id: String,
    pub flow_id: String,
    pub expires_at: i64,
    pub new: bool,
    pub fire_is_due: bool,
    pub next_fire_at_ms: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InstanceEndParams {
    pub flow_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InstanceEndReply {
    pub flow_id: String,
    pub ended: bool,
}

/// Refusal of every Automations operation until the person has looked at a restore's result.
const RESTORE_PENDING: &str = "restore_pending";

#[derive(Debug, Clone, PartialEq)]
pub enum BasalCoreError {
    /// Preserve basal's refusal detail (notably generation_stale's `current`).
    Refused(ErrorBody),
    Open(RouteOpenFailure),
    RouteLost(String),
    /// The request may have run, and sending it again would not be safe.
    OutcomeUnknown {
        method: &'static str,
        detail: String,
    },
    UnreadableReply {
        method: &'static str,
        detail: String,
    },
}

impl std::fmt::Display for BasalCoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}

impl std::error::Error for BasalCoreError {}

pub struct BasalCoreClient {
    pub supersede_probes: crate::catalog_flow::builtin_templates::SupersedeProbes,
    dialer: Arc<dyn BasalCoreDialer>,
    route: Mutex<Option<Arc<dyn FlowRoute>>>,
    /// A package row is shared across personas, but each persona must register its own binding.
    persona_registrations: std::sync::Mutex<std::collections::HashSet<RegistrationKey>>,
    persona_approvals: persona_approval::PersonaApprovals,
    /// Basal's last refusal of each registration's bytes and provenance, and when it came.
    /// See [`REFUSED_REGISTRATION_RECHECK`].
    registration_refusals:
        std::sync::Mutex<std::collections::HashMap<RegistrationKey, (ErrorBody, Instant)>>,
    refused_registration_recheck: Duration,
}

impl BasalCoreClient {
    pub fn held_memory(&self, report: &mut prefrontal_core::held_memory::HeldReport) {
        report.measured(
            "flow.persona_registrations",
            &self.persona_registrations,
            |keys, meter| {
                let hashes: usize = keys.iter().map(|key| key.hash.held_bytes(meter)).sum();
                (
                    keys.len(),
                    hashes + keys.capacity() * std::mem::size_of::<RegistrationKey>(),
                )
            },
        );
        self.persona_approvals.held_memory(report);
    }
}

/// How long refused bytes wait before basal is asked to register them again. Basal refuses a
/// manifest for what it contains (no explanation, a missing changes note, an operation no module
/// serves), so the same bytes get the same answer; meanwhile every agent's reconcile resolves
/// the same references many times a minute, and asking each time sent basal hundreds of
/// thousands of doomed requests a day. The recheck still lets a basal build that relaxes a rule,
/// or a module that comes back, accept the unchanged bytes. New bytes are a new key and go at once.
pub const REFUSED_REGISTRATION_RECHECK: Duration = Duration::from_secs(10 * 60);

#[derive(serde::Deserialize)]
struct FlowHealthReply {
    flows: Vec<FlowHealthRow>,
}

/// The members of a `flow.health` row that say whose automation it is.
#[derive(serde::Deserialize)]
struct FlowHealthRow {
    flow_id: String,
    owner: Option<String>,
    state: Option<String>,
    approved_version: Option<u64>,
    approval: Option<serde_json::Value>,
}

impl FlowHealthRow {
    /// Basal names an approval's `kind` only for a script that the agent installed itself,
    /// not for a copy of a package, whose ended copies still read as enabled here.
    fn is_own_and_running(&self, agent: &str) -> bool {
        self.owner.as_deref() == Some(agent)
            && self.state.as_deref() == Some("enabled")
            && self.approved_version.is_some_and(|version| version > 0)
            && matches!(
                self.approval
                    .as_ref()
                    .and_then(|approval| approval["kind"].as_str()),
                Some("card" | "policy")
            )
    }
}

fn live_instances_of(
    live: crate::flow_templates::LiveReply,
    agent: &str,
    flows: &[String],
) -> Vec<String> {
    live.instances
        .into_iter()
        .filter(|copy| copy.agent_id == agent && flows.contains(&copy.flow_id))
        .map(|copy| copy.flow_id)
        .collect()
}

fn can_replay_after_route_loss(method: &str) -> bool {
    // The two instance mutations deduplicate by generation, registration by
    // package bytes, and supersede by the old and new package pair.
    matches!(
        method,
        "flow.instance.ensure"
            | "flow.instance.remove"
            | "package.register"
            | "package.supersede"
            | "package.get"
            | "flow.instance.live"
            | "flow.health"
            | "flow.install_status"
            | "events_get"
            | "flow.revoked_install_ids"
    )
}

impl BasalCoreClient {
    /// Keep a reusable route to Basal without borrowing any head's scope.
    pub fn new(dialer: Arc<dyn BasalCoreDialer>) -> Self {
        Self {
            supersede_probes: Default::default(),
            dialer,
            route: Mutex::new(None),
            persona_registrations: Default::default(),
            persona_approvals: Default::default(),
            registration_refusals: std::sync::Mutex::new(std::collections::HashMap::new()),
            refused_registration_recheck: REFUSED_REGISTRATION_RECHECK,
        }
    }

    /// Lets a test ask basal again right after a refusal.
    #[cfg(test)]
    pub fn with_refused_registration_recheck(mut self, recheck: Duration) -> Self {
        self.refused_registration_recheck = recheck;
        self
    }

    pub async fn package_register(
        &self,
        params: &PackageRegisterParams,
    ) -> Result<PackageRegisterReply, BasalCoreError> {
        self.package_register_with_persona(params, None, crate::clock::now_ms())
            .await
    }

    pub fn has_persona_registration(&self, hash: &str, persona: &FlowPersona) -> bool {
        self.persona_registrations
            .lock()
            .unwrap()
            .contains(&RegistrationKey {
                hash: hash.into(),
                persona: Some(persona.clone()),
            })
    }

    pub async fn package_register_with_persona(
        &self,
        params: &PackageRegisterParams,
        persona: Option<&FlowPersona>,
        now: i64,
    ) -> Result<PackageRegisterReply, BasalCoreError> {
        let key = RegistrationKey {
            hash: prefrontal_core_store::flow_install::code_hash(&params.script, &params.manifest),
            persona: persona.cloned(),
        };
        let manifest =
            persona.and_then(|_| serde_json::from_str::<serde_json::Value>(&params.manifest).ok());
        let identity = manifest
            .as_ref()
            .and_then(|m| Some((m["id"].as_str()?, m["version"].as_u64()?)));
        let entry =
            identity.map(|(package, version)| self.persona_approvals.entry(package, version));
        let (_gate, epoch) = if let Some(entry) = &entry {
            let gate = entry.gate.lock().await;
            let wait = entry.wait.lock().unwrap();
            if wait.final_refusal {
                return Err(BasalCoreError::Refused(ErrorBody::new(
                    "persona_flow_version_refused",
                    "Basal won't run this template version: its approval card was declined, expired or revoked. Nothing is registered or created for it again until a newer version arrives.",
                )));
            }
            if let Some((hash, registration)) = &wait.registration {
                if *hash != key.hash {
                    return Err(BasalCoreError::Refused(ErrorBody::new(
                        "package_version_conflict",
                        "This package version is already waiting on an approval card with different code. Give the changed code a new version number.",
                    )));
                }
                return registration.clone().map_err(BasalCoreError::Refused);
            }
            (Some(gate), wait.epoch)
        } else {
            (None, 0)
        };
        if let Some((error, at)) = self.registration_refusals.lock().unwrap().get(&key) {
            if (persona.is_some() && persona_refusal(error).is_some())
                || at.elapsed() < self.refused_registration_recheck
            {
                return Err(BasalCoreError::Refused(error.clone()));
            }
        }
        let response: Result<PersonaReply<PackageRegisterReply>, _> = self
            .call_with_persona("package.register", params, persona)
            .await;
        let outcome = match &response {
            Ok(reply) => reply.persona.as_ref(),
            Err(BasalCoreError::Refused(error)) => persona_refusal(error),
            _ => None,
        };
        let card_open = outcome.is_some_and(|p| {
            p["approved"].as_bool() == Some(false) && p["card"].as_str() == Some("filed")
        });
        let result = response.map(|reply| reply.reply);
        if let (Some(entry), Some((package, version))) = (entry.as_ref(), identity) {
            let mut wait = entry.wait.lock().unwrap();
            let matches_request = result.as_ref().is_ok_and(|reply| {
                reply.package == package && reply.version == version && reply.code_hash == key.hash
            });
            if card_open && (matches_request || matches!(&result, Err(BasalCoreError::Refused(_))))
            {
                if wait.epoch == epoch {
                    wait.registration = Some((
                        key.hash,
                        result.clone().map_err(|error| match error {
                            BasalCoreError::Refused(error) => error,
                            _ => unreachable!("only a refusal can report a card"),
                        }),
                    ));
                    if manifest.as_ref().is_some_and(|m| m["template"].is_object()) {
                        wait.check_after(now);
                    }
                }
                return result;
            }
            if matches_request {
                self.persona_registrations
                    .lock()
                    .unwrap()
                    .insert(key.clone());
            }
        }
        let mut refusals = self.registration_refusals.lock().unwrap();
        match &result {
            // A daemon upgrade says nothing about whether Basal accepts these bytes.
            Err(BasalCoreError::Refused(error))
                if (persona.is_some() && persona_refusal(error).is_some())
                    || !is_upgrade_refusal(error) =>
            {
                let previous = refusals.insert(key.clone(), (error.clone(), Instant::now()));
                // Log each refusal once, not again on every recheck that gets the same answer.
                if previous.is_none_or(|(previous, _)| &previous != error) {
                    let identity: serde_json::Value =
                        serde_json::from_str(&params.manifest).unwrap_or_default();
                    tracing::warn!(package = ?identity["id"], version = ?identity["version"],
                        code_hash = %key.hash, code = %error.code, error_message = %error.message,
                        detail = ?error.detail, refusal = %serde_json::to_value(error).unwrap(),
                        "basal package.register refused");
                }
            }
            _ => {
                refusals.remove(&key);
            }
        }
        result
    }

    pub async fn package_get(
        &self,
        params: &PackageGetParams,
    ) -> Result<PackageGetReply, BasalCoreError> {
        self.call("package.get", params).await
    }

    pub async fn package_register_catalog(
        &self,
        params: &PackageRegisterParams,
        catalog: &PackageCatalogIdentity<'_>,
    ) -> Result<PackageRegisterReply, BasalCoreError> {
        self.package_register_catalog_with_approval(params, catalog, None)
            .await
    }

    pub(crate) async fn package_register_catalog_with_approval(
        &self,
        params: &PackageRegisterParams,
        catalog: &PackageCatalogIdentity<'_>,
        approval: Option<&CatalogCardApproval>,
    ) -> Result<PackageRegisterReply, BasalCoreError> {
        let mut request = serde_json::json!({"script":params.script,"manifest":params.manifest,"catalog":catalog});
        if let Some(approval) = approval {
            request["catalog_card"] = serde_json::json!({"card_id": approval.card_id});
            if let Some(agent_id) = &approval.agent_id {
                request["agent_id"] = serde_json::json!(agent_id);
            }
        }
        self.call("package.register", &request).await
    }

    pub async fn package_catalog_status(
        &self,
        params: &PackageCatalogStatus<'_>,
    ) -> Result<PackageCatalogStatusReply, BasalCoreError> {
        self.call("package.catalog_status", params).await
    }

    pub async fn instance_ensure(
        &self,
        params: &InstanceEnsureParams,
    ) -> Result<InstanceEnsureReply, BasalCoreError> {
        self.instance_ensure_with_persona(params, None).await
    }

    pub async fn catalog_instance_ensure(
        &self,
        params: &InstanceRemoveParams,
    ) -> Result<CatalogInstanceEnsureReply, BasalCoreError> {
        self.call("flow.instance.ensure", params).await
    }

    /// Ask Basal to refuse the ensure instead of recording intent or filing a
    /// card if the installed package's approval does not cover this copy.
    pub async fn catalog_instance_ensure_covered(
        &self,
        params: &InstanceRemoveParams,
    ) -> Result<CatalogInstanceEnsureReply, BasalCoreError> {
        #[derive(Serialize)]
        struct Covered<'a> {
            #[serde(flatten)]
            instance: &'a InstanceRemoveParams,
            require_covered: bool,
        }
        self.call(
            "flow.instance.ensure",
            &Covered {
                instance: params,
                require_covered: true,
            },
        )
        .await
    }

    pub async fn instance_ensure_with_persona(
        &self,
        params: &InstanceEnsureParams,
        persona: Option<&FlowPersona>,
    ) -> Result<InstanceEnsureReply, BasalCoreError> {
        self.call_with_persona("flow.instance.ensure", params, persona)
            .await
            .map(|reply: PersonaReply<InstanceEnsureReply>| reply.reply)
    }

    async fn call_with_persona<T: Serialize, R: serde::de::DeserializeOwned>(
        &self,
        method: &'static str,
        params: &T,
        persona: Option<&FlowPersona>,
    ) -> Result<PersonaReply<R>, BasalCoreError> {
        let Some(persona) = persona else {
            return self.call(method, params).await.map(|reply| PersonaReply {
                reply,
                persona: None,
            });
        };
        let raw: Result<serde_json::Value, _> =
            self.call(method, &PersonaParams { params, persona }).await;
        // Decide from the raw reply before decoding. A version approved by its own card can come
        // back with `persona.approved: false` and no top-level `outcome`; that must not warn.
        let should_warn = persona_binding_should_warn(&raw);
        let result: Result<PersonaReply<R>, _> = raw.and_then(|reply| {
            serde_json::from_value(reply).map_err(|error| BasalCoreError::UnreadableReply {
                method,
                detail: error.to_string(),
            })
        });
        // Basal reports the binding's outcome on every reply. An approved binding (new or kept)
        // needs no log, and neither does a version approved by any other means. A reply that
        // leaves the version unapproved, such as one that needs a card, does. A refusal always
        // means the binding was not made, even when Basal's outcome says the version is approved.
        let outcome = match &result {
            Ok(reply) if should_warn => reply.persona.as_ref().filter(|p| {
                p.is_object() && p.get("approved") != Some(&serde_json::Value::Bool(true))
            }),
            Err(BasalCoreError::Refused(error)) if should_warn => persona_refusal(error),
            _ => None,
        };
        if let Some(outcome) = outcome {
            tracing::warn!(method, persona_id = %persona.id, persona_digest = %persona.digest,
                persona = %outcome, "Basal reported this persona binding as refused or deferred; this persona's flow version is not approved without a card until it is bound");
        }
        result
    }

    pub async fn instance_remove(
        &self,
        params: &InstanceRemoveParams,
    ) -> Result<InstanceRemoveReply, BasalCoreError> {
        self.call("flow.instance.remove", params).await
    }

    pub async fn instance_live(&self) -> Result<crate::flow_templates::LiveReply, BasalCoreError> {
        self.call("flow.instance.live", &serde_json::json!({}))
            .await
    }

    /// Which of `flows` are automations that `agent` wrote itself and that can run now.
    pub async fn own_running_flows(
        &self,
        agent: &str,
        flows: &[String],
    ) -> Result<Vec<String>, BasalCoreError> {
        let reply: FlowHealthReply = self
            .call("flow.health", &serde_json::json!({"flow_ids": flows}))
            .await?;
        Ok(reply
            .flows
            .into_iter()
            .filter(|flow| flow.is_own_and_running(agent) && flows.contains(&flow.flow_id))
            .map(|flow| flow.flow_id)
            .collect())
    }

    /// Which of `flows` are running copies of a template or package that belong to `agent`.
    /// The board knows such a copy from its own record, but that arrives with an event: an
    /// agent can name a timer that it started a moment ago before the record is here.
    pub async fn own_live_instances(
        &self,
        agent: &str,
        flows: &[String],
    ) -> Result<Vec<String>, BasalCoreError> {
        Ok(live_instances_of(self.instance_live().await?, agent, flows))
    }

    pub async fn templates(&self) -> Result<TemplateChoices, BasalCoreError> {
        self.call("flow.templates", &serde_json::json!({})).await
    }

    pub async fn instantiate(
        &self,
        params: &InstantiateParams,
    ) -> Result<InstantiateReply, BasalCoreError> {
        self.instantiate_following_move(params)
            .await
            .map(|(reply, _)| reply)
    }

    pub async fn instance_end(
        &self,
        params: &InstanceEndParams,
    ) -> Result<InstanceEndReply, BasalCoreError> {
        self.call("flow.instance.end", params).await
    }

    pub async fn events_get(
        &self,
        request: &crate::bus::module_events::EventsGetRequest,
    ) -> Result<crate::bus::module_events::EventBody, BasalCoreError> {
        if request.event_name == crate::flow_approvals::VERSION_EVENT {
            self.call("events_get", &serde_json::json!({"event_key": request.event_key, "event_name": request.event_name, "version": 1})).await
        } else {
            self.call("events_get", request).await
        }
    }

    pub async fn revoked_install_ids(
        &self,
        request: &crate::flow_approvals::RevokedPageRequest<'_>,
    ) -> Result<crate::flow_approvals::RevokedPage, BasalCoreError> {
        self.call("flow.revoked_install_ids", request).await
    }

    async fn route(&self) -> Result<Arc<dyn FlowRoute>, BasalCoreError> {
        let mut cached = self.route.lock().await;
        if let Some(route) = cached.as_ref() {
            return Ok(Arc::clone(route));
        }
        let route = self.dialer.open_core().await.map_err(|error| {
            if let RouteOpenFailure::Refused {
                code,
                message,
                detail,
            } = &error
            {
                let mut refusal = ErrorBody::new(code.clone(), message.clone());
                refusal.detail = detail.clone();
                if is_upgrade_refusal(&refusal) {
                    return BasalCoreError::Refused(refusal);
                }
            }
            BasalCoreError::Open(error)
        })?;
        *cached = Some(Arc::clone(&route));
        Ok(route)
    }

    async fn call<P: Serialize, R: DeserializeOwned>(
        &self,
        method: &'static str,
        params: &P,
    ) -> Result<R, BasalCoreError> {
        #[derive(Deserialize)]
        struct Reply<R> {
            result: R,
        }
        let body = serde_json::to_vec(&serde_json::json!({"method": method, "params": params}))
            .expect("basal's typed request fields serialize");
        let owner = current_readiness_owner();
        let readiness = owner.as_deref().and_then(ReadinessOwner::upgrade_readiness);
        let attempt = || readiness.and_then(RunScopeReadiness::resend_generation);
        let deadline = crate::upgrade_readiness::deadline(
            crate::flow_relay::subc_route::BASAL_MANAGEMENT_BOUND,
        );
        let mut lost = String::new();
        let mut ambiguous = None;
        let mut route_losses = 0;
        let mut resend: Option<Turn<'_>> = None;
        while route_losses <= RESENDS_AFTER_ROUTE_LOSS {
            if let Some(turn) = &resend {
                turn.ready(None)
                    .await
                    .map_err(|error| BasalCoreError::RouteLost(error.to_string()))?;
            }
            let opening = attempt();
            let route = if opening.is_some() {
                tokio::time::timeout_at(deadline, self.route())
                    .await
                    .map_err(|_| {
                        BasalCoreError::RouteLost(
                            crate::upgrade_readiness::HoldError::Deadline.to_string(),
                        )
                    })?
            } else {
                self.route().await
            };
            let route = match route {
                Err(BasalCoreError::Refused(error)) if is_upgrade_refusal(&error) => {
                    match wait_to_resend(readiness, opening, None, deadline).await {
                        Ok(true) => {
                            resend = readiness.map(|owner| Turn::unscoped_resend(owner, deadline));
                            continue;
                        }
                        Ok(false) => return Err(BasalCoreError::Refused(error)),
                        Err(error) => {
                            return Err(BasalCoreError::RouteLost(
                                ambiguous.unwrap_or_else(|| error.to_string()),
                            ))
                        }
                    }
                }
                result => result?,
            };
            let mut generation = attempt();
            // Do not hold the cache lock over the request: a remove must be
            // able to supersede an ensure whose answer has not arrived.
            let result = if generation.is_some() {
                let ready = if let Some(turn) = &resend {
                    Some(
                        turn.ready(None)
                            .await
                            .map_err(|error| BasalCoreError::RouteLost(error.to_string()))?,
                    )
                } else {
                    None
                };
                if tokio::time::Instant::now() >= deadline {
                    return Err(BasalCoreError::RouteLost(
                        crate::upgrade_readiness::HoldError::Deadline.to_string(),
                    ));
                }
                let call = route.call(body.clone());
                let send = async {
                    if let Some((turn, ready)) = resend.as_mut().zip(ready) {
                        let result = turn.start(ready, true, call).await;
                        generation = turn.last_attempt();
                        result
                    } else {
                        Some(call.await)
                    }
                };
                match tokio::time::timeout_at(deadline, send).await {
                    Ok(Some(result)) => result,
                    Ok(None) => continue,
                    Err(_) => return Err(BasalCoreError::OutcomeUnknown {
                        method,
                        detail: "Basal did not reply before the call's deadline, so whether it ran is unknown; check its result before calling again".into(),
                    }),
                }
            } else {
                route.call(body.clone()).await
            };
            let (may_have_run, detail) = match result {
                Ok(bytes) => {
                    return serde_json::from_slice::<Reply<R>>(&bytes)
                        .map(|reply| reply.result)
                        .map_err(|error| BasalCoreError::UnreadableReply {
                            method,
                            detail: error.to_string(),
                        });
                }
                Err(FlowCallFailure::Refused(error)) if is_upgrade_refusal(&error) => {
                    match wait_to_resend(readiness, generation, None, deadline).await {
                        Ok(true) => {
                            resend = readiness.map(|owner| Turn::unscoped_resend(owner, deadline));
                            if attempt() != generation {
                                self.forget_route(&route).await;
                            }
                            continue;
                        }
                        Ok(false) => return Err(BasalCoreError::Refused(error)),
                        Err(error) => {
                            return Err(BasalCoreError::RouteLost(
                                ambiguous.unwrap_or_else(|| error.to_string()),
                            ))
                        }
                    }
                }
                // Automations runs, but after a restore it serves nothing until the person has
                // looked at what came back. That says nothing about this request, so it's kept
                // and sent again like one that Automations couldn't take yet.
                Err(FlowCallFailure::Refused(error)) if error.code == RESTORE_PENDING => {
                    return Err(BasalCoreError::RouteLost(format!(
                        "{}: {}",
                        error.code, error.message
                    )));
                }
                // The reconciler treats a replay's generation_stale as superseded
                // using Basal's `current`; do not turn it into a success reply.
                Err(FlowCallFailure::Refused(error)) => return Err(BasalCoreError::Refused(error)),
                Err(FlowCallFailure::NotSent(detail)) => (false, detail),
                Err(FlowCallFailure::RouteLost(detail)) => (true, detail),
            };
            self.forget_route(&route).await;
            if may_have_run && !can_replay_after_route_loss(method) {
                return Err(BasalCoreError::OutcomeUnknown { method, detail });
            }
            if may_have_run {
                ambiguous = Some(detail.clone());
            }
            lost = detail;
            route_losses += 1;
        }
        Err(BasalCoreError::RouteLost(lost))
    }

    async fn forget_route(&self, route: &Arc<dyn FlowRoute>) {
        let mut cached = self.route.lock().await;
        if cached.as_ref().is_some_and(|old| Arc::ptr_eq(old, route)) {
            *cached = None;
        }
    }

    pub async fn close(&self) {
        let route = self.route.lock().await.take();
        if let Some(route) = route {
            route.close().await;
        }
    }
}

#[async_trait::async_trait]
impl crate::bus::module_events::BodyFetcher for BasalCoreClient {
    async fn events_get(
        &self,
        module_id: &str,
        request: &crate::bus::module_events::EventsGetRequest,
    ) -> Result<crate::bus::module_events::EventBody, crate::bus::module_events::FetchError> {
        if module_id != crate::flow_relay::BASAL_MODULE_ID {
            return Err(crate::bus::module_events::FetchError::Unavailable(
                "basal core client cannot fetch another module's events".into(),
            ));
        }
        BasalCoreClient::events_get(self, request)
            .await
            .map_err(|error| match error {
                BasalCoreError::Refused(error) => {
                    crate::bus::module_events::FetchError::Refused(error)
                }
                error => crate::bus::module_events::FetchError::Unavailable(error.to_string()),
            })
    }
}

/// Basal's pinned `package-persona-v1` exchanges, read through this client.
#[cfg(test)]
mod persona_vector_tests;

/// Basal's pinned `flow.install_status` replies, read through this client.
#[cfg(test)]
mod install_status_vector_tests;

#[cfg(test)]
mod catalog_template_vector_tests;

#[cfg(test)]
mod own_flow_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_running_copy_counts_for_the_agent_that_started_it() {
        let live = |flow: &str, agent: &str| {
            json!({"flow_id":flow, "template":"timer", "version":1, "agent_id":agent,
                "expires_at":2, "seq":1, "params":{}})
        };
        let reply: crate::flow_templates::LiveReply = serde_json::from_value(json!({
            "instances":[live("timer-1", "agent-a"), live("timer-2", "agent-b"), live("timer-3", "agent-a")]
        }))
        .unwrap();
        assert_eq!(reply.instances.len(), 3);
        let asked = ["timer-1", "timer-2", "gone"].map(str::to_owned);
        assert_eq!(live_instances_of(reply, "agent-a", &asked), ["timer-1"]);
    }

    /// An ended copy of a package still reads as enabled in `flow.health`, but without the
    /// kind of approval that a script of the agent's own has.
    #[test]
    fn only_an_approved_and_enabled_script_of_the_agent_counts_as_its_own() {
        let own = json!({"flow_id":"seed-watch", "owner":"agent-a", "state":"enabled",
            "approved_version":1, "approval":{"kind":"card"}, "last_run":null});
        let with = |member: &str, value: serde_json::Value| {
            let mut row = own.clone();
            row[member] = value;
            row
        };
        for (row, counts) in [
            (own.clone(), true),
            (
                with("approval", json!({"kind":"policy","rule":"notice_only"})),
                true,
            ),
            (with("approval", json!({"kind":"unknown"})), false),
            (with("approval", json!(null)), false),
            (with("owner", json!("agent-b")), false),
            (with("owner", json!(null)), false),
            (with("state", json!("disabled")), false),
            (with("state", json!("unapproved")), false),
            (with("approved_version", json!(null)), false),
        ] {
            let reply: FlowHealthReply =
                serde_json::from_value(json!({"as_of":"2026-12-27T15:00:00Z", "flows":[row]}))
                    .unwrap();
            assert_eq!(
                reply.flows[0].is_own_and_running("agent-a"),
                counts,
                "{row}"
            );
        }
    }
}
