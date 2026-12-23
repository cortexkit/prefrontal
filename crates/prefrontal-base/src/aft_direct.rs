use std::collections::HashMap;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use serde_json::{json, Value};
use subc_client_rs::{CallError, CallOptions, ConsumerOptions, SubcConsumer};
use subc_protocol::{BindIdentity, RouteTarget};

use crate::peer_presence::{BoxFuture, ClientLease, LazyClient};

const AFT_MODULE_ID: &str = "aft";
const CANONICAL_WORKER_HARNESS: &str = "broca";

/// AFT's current `harness.rs::from_str` accepts `runner` and has no `broca` arm,
/// so this adapter sends `runner` toward AFT only. Remove it after AFT signals
/// that its scheduled one-window migration has completed: the enum arm and
/// runner/ storage slug, ENGRAM backup descriptor, and BROCA attach translation
/// must all switch together.
fn aft_wire_harness(canonical_harness: &str) -> Result<&'static str, AftDirectError> {
    if canonical_harness == CANONICAL_WORKER_HARNESS {
        Ok("runner")
    } else {
        Err(AftDirectError::Unavailable(format!(
            "AFT has no boundary mapping for harness {canonical_harness:?}"
        )))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AftDirectError {
    ProjectRoot(crate::project_root_guard::ProjectRootRefusal),
    Unavailable(String),
    InvalidReply(String),
}

impl std::fmt::Display for AftDirectError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ProjectRoot(error) => write!(f, "{error}"),
            Self::Unavailable(message) => {
                write!(f, "deterministic execution unavailable: {message}")
            }
            Self::InvalidReply(message) => {
                write!(f, "invalid deterministic execution reply: {message}")
            }
        }
    }
}

/// The daemon connection direct AFT calls travel over. Only the transport is
/// shared: every call still names its own route, bind identity and caller
/// identity, so calls for different project roots or sessions can share one
/// connection. Tests substitute a scripted transport.
trait AftTransport: Send + Sync {
    fn call(
        &self,
        target: RouteTarget,
        identity: BindIdentity,
        body: Vec<u8>,
        options: CallOptions,
    ) -> BoxFuture<'_, Result<Vec<u8>, CallError>>;
}

impl AftTransport for SubcConsumer {
    fn call(
        &self,
        target: RouteTarget,
        identity: BindIdentity,
        body: Vec<u8>,
        options: CallOptions,
    ) -> BoxFuture<'_, Result<Vec<u8>, CallError>> {
        Box::pin(crate::route_open::call(
            self, target, identity, body, options,
        ))
    }
}

type SharedAftTransport = LazyClient<dyn AftTransport>;

/// The shared AFT transport for one daemon connection file, created on first
/// use. Each connection file gets its own slot because a different file names
/// a different daemon (tests run several daemons in one process).
fn shared_transport(connection_file: &Path) -> Arc<SharedAftTransport> {
    static TRANSPORTS: OnceLock<Mutex<HashMap<PathBuf, Arc<SharedAftTransport>>>> = OnceLock::new();
    let mut transports = TRANSPORTS
        .get_or_init(|| Mutex::new(HashMap::new()))
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    Arc::clone(
        transports
            .entry(connection_file.to_path_buf())
            .or_insert_with(|| Arc::new(LazyClient::new())),
    )
}

pub async fn call_aft_tool(
    connection_file: &Path,
    project_root: &Path,
    scope: subc_client_rs::ScopeSelector,
    session: &str,
    name: &str,
    arguments: Value,
) -> Result<Value, AftDirectError> {
    crate::project_root_guard::check_project_root(project_root, "aft_direct::call_aft_tool")
        .map_err(AftDirectError::ProjectRoot)?;
    let transport = shared_transport(connection_file);
    call_over_transport(
        &transport,
        || async move {
            let consumer = SubcConsumer::connect(connection_file, ConsumerOptions::default())
                .await
                .map_err(|error| error.to_string())?;
            Ok(Arc::new(consumer) as Arc<dyn AftTransport>)
        },
        scope,
        session,
        name,
        arguments,
    )
    .await
}

/// Serialize an AFT repository read with the reader catalog preset.
pub(crate) fn reader_tool_call_frame(
    name: &str,
    arguments: &Value,
) -> Result<Vec<u8>, serde_json::Error> {
    serde_json::to_vec(&json!({
        "name": name,
        "arguments": arguments,
        "preset": crate::fetch_plan::plan::SessionKind::Reader.aft_preset(),
    }))
}

/// Send one AFT tool call over `transport`'s connection, opening it with
/// `dial` when there is none. A failure that got no module answer drops the
/// connection so the next call dials again; an error frame from the module
/// came over a working connection, which is kept.
///
/// A cached connection may belong to a daemon that has since restarted. When
/// such a connection refuses the call as `NotSent`, nothing reached AFT, so
/// the call is sent once more over a new connection. That keeps the first
/// call after a daemon restart working, as it did when every call dialed its
/// own connection. A call that may have been sent (`OutcomeUnknown`, which
/// covers a timeout after sending) or that AFT answered with an error frame
/// is never repeated, and neither is a `NotSent` on a connection this call
/// dialed itself.
async fn call_over_transport<F, Fut>(
    transport: &SharedAftTransport,
    dial: F,
    scope: subc_client_rs::ScopeSelector,
    session: &str,
    name: &str,
    arguments: Value,
) -> Result<Value, AftDirectError>
where
    F: Fn() -> Fut,
    Fut: Future<Output = Result<Arc<dyn AftTransport>, String>>,
{
    let (lease, dialed) = lease_connection(transport, &dial).await?;
    let body = reader_tool_call_frame(name, &arguments)
        .map_err(|error| AftDirectError::InvalidReply(error.to_string()))?;
    let options = crate::tool_provider_route::v1(CallOptions {
        timeout: Duration::from_secs(30),
        scope: Some(scope),
        ..CallOptions::default()
    });
    let target = RouteTarget::ToolProvider {
        module_id: AFT_MODULE_ID.to_string(),
    };
    let identity = BindIdentity::new(
        aft_wire_harness(CANONICAL_WORKER_HARNESS)?.to_string(),
        session.to_string(),
    );
    let bytes = match lease
        .call(
            target.clone(),
            identity.clone(),
            body.clone(),
            options.clone(),
        )
        .await
    {
        Ok(bytes) => bytes,
        Err(CallError::NotSent(_)) if !dialed => {
            transport.discard(&lease);
            let (fresh, _) = lease_connection(transport, &dial).await?;
            fresh
                .call(target, identity, body, options)
                .await
                .map_err(|error| call_failed(transport, &fresh, error))?
        }
        Err(error) => return Err(call_failed(transport, &lease, error)),
    };
    let reply: Value = serde_json::from_slice(&bytes)
        .map_err(|error| AftDirectError::InvalidReply(error.to_string()))?;
    if reply.get("isError").and_then(Value::as_bool) == Some(true) {
        return Err(AftDirectError::InvalidReply(
            reply
                .get("content")
                .cloned()
                .unwrap_or(Value::Null)
                .to_string(),
        ));
    }
    if reply
        .get("structuredContent")
        .and_then(|content| content.get("text"))
        .and_then(Value::as_str)
        .is_none()
        || reply.get("content").is_none()
    {
        return Err(AftDirectError::InvalidReply(
            "reply must contain structuredContent and content".to_string(),
        ));
    }
    Ok(reply)
}

/// The shared connection, opened with `dial` when none is cached. The flag is
/// true when this call's own dial opened it, and false when it was already
/// cached (possibly opened by a caller this one queued behind).
async fn lease_connection<F, Fut>(
    transport: &SharedAftTransport,
    dial: &F,
) -> Result<(ClientLease<dyn AftTransport>, bool), AftDirectError>
where
    F: Fn() -> Fut,
    Fut: Future<Output = Result<Arc<dyn AftTransport>, String>>,
{
    let dialed = AtomicBool::new(false);
    let lease = transport
        .get(|| {
            dialed.store(true, Ordering::Relaxed);
            dial()
        })
        .await
        .map_err(AftDirectError::Unavailable)?;
    Ok((lease, dialed.load(Ordering::Relaxed)))
}

/// Report a failed call, dropping its connection unless AFT itself answered
/// with an error frame over it.
fn call_failed(
    transport: &SharedAftTransport,
    lease: &ClientLease<dyn AftTransport>,
    error: CallError,
) -> AftDirectError {
    if !matches!(error, CallError::Module(_)) {
        transport.discard(lease);
    }
    AftDirectError::Unavailable(error.to_string())
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};

    use super::*;

    /// A scripted daemon connection whose next answer the test sets;
    /// `requests` remembers what each call carried.
    struct ScriptedTransport {
        next: Mutex<Option<Result<Vec<u8>, CallError>>>,
        requests: Mutex<
            Vec<(
                RouteTarget,
                BindIdentity,
                Value,
                subc_client_rs::ScopeSelector,
            )>,
        >,
        route_roles: Mutex<Vec<Value>>,
    }

    impl AftTransport for ScriptedTransport {
        fn call(
            &self,
            target: RouteTarget,
            identity: BindIdentity,
            body: Vec<u8>,
            options: CallOptions,
        ) -> BoxFuture<'_, Result<Vec<u8>, CallError>> {
            self.route_roles
                .lock()
                .unwrap()
                .push(serde_json::to_value(&options.role_versions).unwrap());
            assert!(options.consumer_identity.is_none());
            let scope = options.scope.expect("consult read scope");
            self.requests.lock().unwrap().push((
                target,
                identity,
                serde_json::from_slice(&body).unwrap(),
                scope,
            ));
            let answer = self
                .next
                .lock()
                .unwrap()
                .take()
                .unwrap_or_else(|| Ok(good_reply()));
            Box::pin(async move { answer })
        }
    }

    fn good_reply() -> Vec<u8> {
        serde_json::to_vec(&json!({
            "structuredContent": { "text": "ok" },
            "content": [{ "type": "text", "text": "ok" }],
        }))
        .unwrap()
    }

    /// A scripted daemon: every dial opens a new scripted connection and
    /// keeps it so the test can read what reached each one. `opened` counts
    /// the connections dialed; `first_answer`, when set, is the first answer
    /// the next dialed connection gives.
    #[derive(Default)]
    struct Daemon {
        opened: AtomicU64,
        connections: Mutex<Vec<Arc<ScriptedTransport>>>,
        first_answer: Mutex<Option<Result<Vec<u8>, CallError>>>,
    }

    impl Daemon {
        async fn dial(&self) -> Result<Arc<dyn AftTransport>, String> {
            self.opened.fetch_add(1, Ordering::SeqCst);
            let connection = Arc::new(ScriptedTransport {
                next: Mutex::new(self.first_answer.lock().unwrap().take()),
                requests: Mutex::new(Vec::new()),
                route_roles: Mutex::new(Vec::new()),
            });
            self.connections
                .lock()
                .unwrap()
                .push(Arc::clone(&connection));
            Ok(connection)
        }

        fn connection(&self, index: usize) -> Arc<ScriptedTransport> {
            Arc::clone(&self.connections.lock().unwrap()[index])
        }
    }

    async fn call(
        transport: &SharedAftTransport,
        daemon: &Daemon,
        root: &str,
        session: &str,
    ) -> Result<Value, AftDirectError> {
        call_over_transport(
            transport,
            || daemon.dial(),
            read_scope(root),
            session,
            "zoom",
            json!({ "symbol": "main" }),
        )
        .await
    }

    fn read_scope(root: &str) -> subc_client_rs::ScopeSelector {
        subc_client_rs::ScopeSelector::new(
            subc_protocol::Principal::Reserved {
                module_id: prefrontal_core::MODULE_ID.into(),
            },
            format!("consult-read:{root}"),
            Some(1),
        )
    }

    #[tokio::test]
    async fn aft_tool_routes_declare_tool_provider_v1() {
        let transport = SharedAftTransport::new();
        let daemon = Daemon::default();
        call(&transport, &daemon, "/work/alpha", "session-a")
            .await
            .unwrap();
        assert_eq!(
            *daemon.connection(0).route_roles.lock().unwrap(),
            [json!({"tool-provider":"v1"})]
        );
    }

    #[tokio::test]
    async fn scoped_aft_tool_calls_name_the_reader_preset() {
        let transport = SharedAftTransport::new();
        let daemon = Daemon::default();
        call(&transport, &daemon, "/work/alpha", "session-a")
            .await
            .unwrap();
        let connection = daemon.connection(0);
        let requests = connection.requests.lock().unwrap();
        assert_eq!(requests[0].2["preset"], "reader");
    }

    #[tokio::test]
    async fn calls_through_one_shared_transport_open_one_connection() {
        let transport = SharedAftTransport::new();
        let daemon = Daemon::default();

        call(&transport, &daemon, "/work/alpha", "session-a")
            .await
            .unwrap();
        call(&transport, &daemon, "/work/beta", "session-b")
            .await
            .unwrap();

        assert_eq!(daemon.opened.load(Ordering::SeqCst), 1);
        // Sharing a connection must not discard either call's selected scope.
        let requests = daemon.connection(0).requests.lock().unwrap().clone();
        let tool_provider = RouteTarget::ToolProvider {
            module_id: "aft".to_string(),
        };
        assert_eq!(
            requests,
            vec![
                (
                    tool_provider.clone(),
                    BindIdentity::new("runner".to_string(), "session-a".to_string(),),
                    json!({ "name": "zoom", "arguments": { "symbol": "main" }, "preset": "reader" }),
                    read_scope("/work/alpha"),
                ),
                (
                    tool_provider,
                    BindIdentity::new("runner".to_string(), "session-b".to_string(),),
                    json!({ "name": "zoom", "arguments": { "symbol": "main" }, "preset": "reader" }),
                    read_scope("/work/beta"),
                ),
            ]
        );
    }

    #[tokio::test]
    async fn a_cached_connection_refusing_not_sent_is_replaced_and_the_call_retried() {
        let transport = SharedAftTransport::new();
        let daemon = Daemon::default();
        call(&transport, &daemon, "/work/alpha", "session-a")
            .await
            .unwrap();
        // The daemon restarted: the cached connection can no longer open a
        // route, so the request never left this process.
        *daemon.connection(0).next.lock().unwrap() =
            Some(Err(CallError::NotSent("connection reset".into())));

        call(&transport, &daemon, "/work/alpha", "session-b")
            .await
            .unwrap();

        assert_eq!(daemon.opened.load(Ordering::SeqCst), 2);
        assert_eq!(daemon.connection(0).requests.lock().unwrap().len(), 2);
        let retried = daemon.connection(1).requests.lock().unwrap().clone();
        assert_eq!(retried.len(), 1);
        assert_eq!(
            retried[0].1,
            BindIdentity::new("runner".to_string(), "session-b".to_string(),)
        );
        // The new connection stays shared.
        call(&transport, &daemon, "/work/alpha", "session-a")
            .await
            .unwrap();
        assert_eq!(daemon.opened.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn a_freshly_dialed_connection_refusing_not_sent_fails_without_another_dial() {
        let transport = SharedAftTransport::new();
        let daemon = Daemon::default();
        *daemon.first_answer.lock().unwrap() =
            Some(Err(CallError::NotSent("route refused".into())));

        let failed = call(&transport, &daemon, "/work/alpha", "session-a").await;

        assert!(
            matches!(&failed, Err(AftDirectError::Unavailable(message)) if message.contains("route refused")),
            "{failed:?}"
        );
        assert_eq!(daemon.opened.load(Ordering::SeqCst), 1);
        assert_eq!(daemon.connection(0).requests.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn a_call_that_may_have_been_sent_is_not_retried_and_the_next_call_redials() {
        let transport = SharedAftTransport::new();
        let daemon = Daemon::default();
        call(&transport, &daemon, "/work/alpha", "session-a")
            .await
            .unwrap();
        // A timeout after the request was written: AFT may have run it.
        *daemon.connection(0).next.lock().unwrap() = Some(Err(CallError::OutcomeUnknown(
            "timed out waiting for the response".into(),
        )));

        let failed = call(&transport, &daemon, "/work/alpha", "session-a").await;
        assert!(
            matches!(&failed, Err(AftDirectError::Unavailable(message)) if message.contains("timed out")),
            "{failed:?}"
        );
        assert_eq!(daemon.opened.load(Ordering::SeqCst), 1);
        assert_eq!(daemon.connection(0).requests.lock().unwrap().len(), 2);

        // The connection that failed was dropped, so the next call redials.
        call(&transport, &daemon, "/work/alpha", "session-a")
            .await
            .unwrap();
        assert_eq!(daemon.opened.load(Ordering::SeqCst), 2);
        assert_eq!(daemon.connection(1).requests.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn a_module_error_is_not_retried_and_keeps_the_working_connection() {
        let transport = SharedAftTransport::new();
        let daemon = Daemon::default();
        call(&transport, &daemon, "/work/alpha", "session-a")
            .await
            .unwrap();
        *daemon.connection(0).next.lock().unwrap() = Some(Err(CallError::Module(
            subc_protocol::ErrorBody::new("tool_failed", "no such symbol"),
        )));

        assert!(call(&transport, &daemon, "/work/alpha", "session-a")
            .await
            .is_err());
        assert_eq!(daemon.connection(0).requests.lock().unwrap().len(), 2);
        call(&transport, &daemon, "/work/alpha", "session-a")
            .await
            .unwrap();

        assert_eq!(daemon.opened.load(Ordering::SeqCst), 1);
        assert_eq!(daemon.connection(0).requests.lock().unwrap().len(), 3);
    }

    #[test]
    fn each_connection_file_has_one_shared_transport() {
        let first = shared_transport(Path::new("/daemons/one/connection.json"));
        let again = shared_transport(Path::new("/daemons/one/connection.json"));
        let other = shared_transport(Path::new("/daemons/two/connection.json"));

        assert!(Arc::ptr_eq(&first, &again));
        assert!(!Arc::ptr_eq(&first, &other));
    }

    #[test]
    fn aft_boundary_is_the_single_live_retired_harness_translation() {
        assert_eq!(aft_wire_harness("broca").unwrap(), "runner");
        assert!(aft_wire_harness("opencode").is_err());

        let source = include_str!("aft_direct.rs");
        assert_eq!(
            source.matches("Ok(\"runner\")").count(),
            1,
            "the retired AFT wire spelling must stay isolated to aft_wire_harness"
        );
    }
}

pub fn aft_tool_catalog_from_modules(
    modules: &[Value],
    _caller_directory: &Path,
) -> AftToolCatalog {
    // AFT's catalog advertises unprefixed names (search, outline, zoom, inspect,
    // callgraph, conflicts). Earlier revisions filtered on aft_-prefixed spellings and
    // silently dropped six of the nine read tools from every gather.
    let allowed = [
        "read",
        "glob",
        "grep",
        "search",
        "outline",
        "zoom",
        "callgraph",
        "inspect",
        "conflicts",
        "aft_search",
        "outline",
        "zoom",
        "aft_callgraph",
        "aft_inspect",
        "aft_conflicts",
    ];
    let mut best_tools: Vec<Value> = Vec::new();
    for module in modules {
        let Some(module_id) = module.get("module_id").and_then(Value::as_str) else {
            continue;
        };
        for role in module
            .get("roles")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
        {
            let role_name = role.get("role").and_then(Value::as_str).unwrap_or_default();
            if role_name != "tool_provider" {
                continue;
            }
            let tools = role
                .get("tools")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            let filtered: Vec<Value> = tools
                .into_iter()
                .filter_map(|tool| aft_tool_declaration(module_id, tool, &allowed))
                .collect();
            if filtered.iter().any(|tool| tool["name"] == json!("read"))
                && (filtered.iter().any(|tool| tool["name"] == json!("search"))
                    || filtered
                        .iter()
                        .any(|tool| tool["name"] == json!("aft_search"))
                    || filtered.iter().any(|tool| tool["name"] == json!("grep")))
                && filtered.len() > best_tools.len()
            {
                best_tools = filtered;
            }
        }
    }
    best_tools.sort_by(|a, b| {
        a.get("name")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .cmp(b.get("name").and_then(Value::as_str).unwrap_or_default())
    });
    AftToolCatalog { tools: best_tools }
}

#[derive(Debug, Clone)]
pub struct AftToolCatalog {
    pub tools: Vec<Value>,
}

fn aft_tool_declaration(module_id: &str, tool: Value, allowed: &[&str]) -> Option<Value> {
    let name = tool.get("name").and_then(Value::as_str)?;
    if !allowed.contains(&name) {
        return None;
    }
    Some(json!({
        "name": name,
        "description": tool.get("description").cloned().unwrap_or(Value::Null),
        "input_schema": tool
            .get("schema")
            .or_else(|| tool.get("input_schema"))
            .cloned()
            .unwrap_or_else(|| json!({ "type": "object" })),
        "module": module_id,
    }))
}
