//! A project registry whose answers come from the test.

use super::*;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

pub const SCRIPTED_CATALOG_ROUND_TRIP: Duration = Duration::from_millis(100);

/// What the scripted daemon does with a resolve request.
#[derive(Clone)]
pub enum ScriptedResolve {
    Answers(Value),
    AnswersByRoot(HashMap<String, Value>),
    Fails(RegistryCallError),
    /// Never answers, as a route.open the subc client keeps retrying.
    Hangs,
}

/// A daemon connection whose registry answers come from the test. The
/// dial always succeeds, so every failure below happens after the daemon
/// connection opened.
pub struct ScriptedRegistry {
    pub resolve: Mutex<ScriptedResolve>,
    pub catalog: Mutex<Result<RegistryCatalogAnswer, String>>,
    pub catalog_calls: AtomicU64,
    /// Every request body the consumer sent, decoded, in order.
    pub bodies: Mutex<Vec<Value>>,
    pub resolve_calls: AtomicU64,
    /// Connections the consumer opened.
    pub dials: AtomicU64,
    /// How long each dial takes; `None` dials at once. A delay past the
    /// dial bound stands for a daemon port that accepts no connection.
    pub dial_delay: Mutex<Option<Duration>>,
}

impl RegistryLink for ScriptedRegistry {
    fn call(
        &self,
        body: Vec<u8>,
        _timeout: Duration,
    ) -> BoxFuture<'_, Result<Vec<u8>, RegistryCallError>> {
        self.bodies
            .lock()
            .unwrap()
            .push(serde_json::from_slice(&body).unwrap());
        self.resolve_calls.fetch_add(1, Ordering::Relaxed);
        let answer = self.resolve.lock().unwrap().clone();
        Box::pin(async move {
            match answer {
                ScriptedResolve::Answers(value) => Ok(serde_json::to_vec(&value).unwrap()),
                ScriptedResolve::AnswersByRoot(replies) => {
                    let request: Request<ResolveParams> = serde_json::from_slice(&body).unwrap();
                    Ok(serde_json::to_vec(
                        replies
                            .get(&request.params.canonical_root)
                            .expect("scripted root has a reply"),
                    )
                    .unwrap())
                }
                ScriptedResolve::Fails(error) => Err(error),
                ScriptedResolve::Hangs => std::future::pending().await,
            }
        })
    }

    fn registry_in_catalog(&self) -> BoxFuture<'_, Result<RegistryCatalogAnswer, String>> {
        self.catalog_calls.fetch_add(1, Ordering::Relaxed);
        let answer = self.catalog.lock().unwrap().clone();
        // A real catalog answer is a daemon round trip. An instant answer
        // would fit into any leftover budget, even none, and the budget
        // share withheld from the resolve would go unexercised.
        Box::pin(async move {
            tokio::time::sleep(SCRIPTED_CATALOG_ROUND_TRIP).await;
            answer
        })
    }
}

pub struct ScriptedDialer(Arc<ScriptedRegistry>);

impl RegistryDialer for ScriptedDialer {
    fn dial(&self) -> BoxFuture<'_, Result<Arc<dyn RegistryLink>, String>> {
        self.0.dials.fetch_add(1, Ordering::Relaxed);
        let delay = *self.0.dial_delay.lock().unwrap();
        let link = Arc::clone(&self.0) as Arc<dyn RegistryLink>;
        Box::pin(async move {
            if let Some(delay) = delay {
                tokio::time::sleep(delay).await;
            }
            Ok(link)
        })
    }
}

pub fn transport_failure() -> ScriptedResolve {
    ScriptedResolve::Fails(RegistryCallError::Transport(
        "route.open failed for target entorhinal: unknown_module".to_string(),
    ))
}

pub fn resolved_project() -> ScriptedResolve {
    ScriptedResolve::Answers(json!({
        "result": { "generation": 1, "incarnation": "fixture-process", "gone": false,"projectId": "pj-registered", "via": "registered"}
    }))
}

pub fn scripted_consumer(
    resolve: ScriptedResolve,
    catalog: Result<RegistryCatalogAnswer, String>,
) -> (
    LazyProjectsConsumer,
    Arc<ScriptedRegistry>,
    Arc<Mutex<Vec<String>>>,
) {
    let registry = Arc::new(ScriptedRegistry {
        resolve: Mutex::new(resolve),
        catalog: Mutex::new(catalog),
        catalog_calls: AtomicU64::new(0),
        bodies: Mutex::new(Vec::new()),
        resolve_calls: AtomicU64::new(0),
        dials: AtomicU64::new(0),
        dial_delay: Mutex::new(None),
    });
    let lines = Arc::new(Mutex::new(Vec::new()));
    let sink_lines = Arc::clone(&lines);
    let consumer = LazyProjectsConsumer::with_dialer(
        Arc::new(ScriptedDialer(Arc::clone(&registry))),
        Arc::new(move |line: &str| sink_lines.lock().unwrap().push(line.to_string())),
    );
    (consumer, registry, lines)
}

/// entorhinal's resolve reply for a directory, in its serialized shape
/// (`ResolveReply`, camelCase, inside the `result` envelope).
pub fn resolve_reply(project_id: &str, via: &str, gone: bool) -> ScriptedResolve {
    ScriptedResolve::Answers(json!({
        "result": { "incarnation": "fixture-process",
            "projectId": project_id,
            "workspaceId": null,
            "projectName": null,
            "via": via,
            "gone": gone,
            "generation": 7,
            "canonicalRoot": null,
        }
    }))
}
