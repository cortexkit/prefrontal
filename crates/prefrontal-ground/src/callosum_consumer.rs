//! Paired phone discovery through the local Callosum module.
//!
//! Callosum owns the roster, route tokens and rotating sealing keys. Core reads
//! them together immediately before a send, using its reserved caller identity.

use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use serde::Deserialize;
use serde_json::{json, Value};
use subc_client_rs::{CallError, CallOptions, ConsumerOptions, SubcConsumer};
use subc_protocol::{BindIdentity, RouteTarget};
use tokio::sync::Mutex as AsyncMutex;

pub(crate) const CALLOSUM_MODULE_ID: &str = "callosum";
const PUSH_TARGETS_READ_OP: &str = "callosum.push_targets_read";
const CALL_TIMEOUT: Duration = Duration::from_secs(3);

pub mod remote_providers;
pub mod replacement;

pub type PushTargetsLookupFuture<'a> =
    Pin<Box<dyn Future<Output = Result<Vec<PushTarget>, String>> + Send + 'a>>;

/// Who issued a phone's route. Core only hands the name back to Callosum with
/// the alert, so a name it doesn't know, such as another platform's, works too.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PushRouteEnvironment {
    Production,
    Sandbox,
    Other(String),
}

impl PushRouteEnvironment {
    pub fn as_str(&self) -> &str {
        match self {
            Self::Production => "production",
            Self::Sandbox => "sandbox",
            Self::Other(name) => name,
        }
    }
}

impl<'de> Deserialize<'de> for PushRouteEnvironment {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let name = String::deserialize(deserializer)?;
        // The name also ends the key of a phone's receipt.
        let valid = (1..=32).contains(&name.len())
            && name
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-');
        match name.as_str() {
            "production" => Ok(Self::Production),
            "sandbox" => Ok(Self::Sandbox),
            _ if valid => Ok(Self::Other(name)),
            _ => Err(serde::de::Error::custom("invalid push route environment")),
        }
    }
}

/// A platform route owned by a Callosum device record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PushDeviceRoute {
    pub environment: PushRouteEnvironment,
    pub platform_token: String,
}

/// The embedded worker state. A failed lookup can be retried independently, and
/// so can a state that this version doesn't know, because Connected Devices may
/// be newer. A missing state remains unavailable without retrying.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PushDeviceReadResult {
    NoDevice,
    NeedsReenrollment,
    NoRoute,
    Ready {
        push_seal_pubkey: String,
        routes: Vec<PushDeviceRoute>,
    },
    /// The worker named routes, but no sealing key or one that isn't text. That
    /// is enough for a phone that named its key itself; for any other phone the
    /// reply is invalid, and `error` says why.
    ReadyWithoutKey {
        routes: Vec<PushDeviceRoute>,
        error: String,
    },
    Unavailable(String),
    LookupFailed(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PushTarget {
    pub fingerprint: String,
    pub name: String,
    pub target_x25519_pubkey_hex: String,
    pub push: PushDeviceReadResult,
}

impl PushTarget {
    /// Whether an alert can't reach this phone until the person changes
    /// something on it: allows notifications or pairs it again.
    fn stays_silent(&self) -> bool {
        matches!(
            self.push,
            PushDeviceReadResult::NoDevice
                | PushDeviceReadResult::NeedsReenrollment
                | PushDeviceReadResult::NoRoute
        )
    }
}

/// What a list of the paired phones says about alerts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RingingPhones {
    Some,
    None,
    /// The list names no phone that accepts alerts, but it may leave one out.
    NoneListed,
}

/// Read the current paired-phone roster and each phone's push state.
pub trait PushTargetsLookup: Send + Sync {
    fn read(&self) -> PushTargetsLookupFuture<'_>;

    /// The same list, and whether it leaves no paired phone out. A lookup whose
    /// list can be incomplete has to say so here.
    fn read_listed(
        &self,
    ) -> crate::push_sender::PushFuture<'_, Result<(Vec<PushTarget>, bool), String>> {
        Box::pin(async { self.read().await.map(|targets| (targets, true)) })
    }

    /// Whether a phone can get an alert. None can when none is paired or no paired
    /// one accepts alerts. `None` when the list can't be read.
    fn ringing_phones(&self) -> crate::push_sender::PushFuture<'_, Option<RingingPhones>> {
        Box::pin(async {
            let (targets, complete) = self.read_listed().await.ok()?;
            let silent = targets.iter().all(PushTarget::stays_silent);
            Some(match (silent, complete) {
                (false, _) => RingingPhones::Some,
                (true, true) => RingingPhones::None,
                (true, false) => RingingPhones::NoneListed,
            })
        })
    }

    /// The fingerprints of all paired phones. `None` when the list can't be read
    /// or doesn't say that it leaves none out.
    fn read_all_paired(&self) -> crate::push_sender::PushFuture<'_, Option<Vec<String>>> {
        Box::pin(async { None })
    }

    fn machine_id(&self) -> Option<String> {
        None
    }
}

/// A lazily connected Callosum consumer. A failed call discards its client so
/// the next send pass establishes a fresh subc route rather than reusing one
/// whose daemon-side state may have disappeared.
pub struct LazyCallosumPushDeviceConsumer {
    connection_file: PathBuf,
    store: Arc<prefrontal_core_store::AlfonsoCoreStore>,
    client: AsyncMutex<Option<Arc<CallosumPushDeviceClient>>>,
    machine_id: std::sync::RwLock<Option<String>>,
}

impl LazyCallosumPushDeviceConsumer {
    pub fn new(
        connection_file: PathBuf,
        store: Arc<prefrontal_core_store::AlfonsoCoreStore>,
    ) -> Self {
        Self {
            connection_file,
            store,
            client: AsyncMutex::new(None),
            machine_id: std::sync::RwLock::new(None),
        }
    }

    async fn client(&self) -> Result<Arc<CallosumPushDeviceClient>, String> {
        if let Some(client) = self.client.lock().await.clone() {
            return Ok(client);
        }
        let client =
            Arc::new(CallosumPushDeviceClient::connect(&self.connection_file, &self.store).await?);
        *self
            .machine_id
            .write()
            .expect("push machine id cache poisoned") = client.machine_id.clone();
        *self.client.lock().await = Some(Arc::clone(&client));
        Ok(client)
    }

    /// One list of the paired phones, and whether it says that it is complete.
    async fn read_targets(&self) -> Result<(Vec<PushTarget>, bool), String> {
        match self.client().await?.read().await {
            Ok(reply) => {
                let complete = says_complete(&reply);
                take_targets_reply(&self.store, reply, crate::clock::now_ms())
                    .map(|targets| (targets, complete))
            }
            Err(error) => {
                self.disconnect().await;
                Err(error)
            }
        }
    }

    async fn disconnect(&self) {
        *self.client.lock().await = None;
        *self
            .machine_id
            .write()
            .expect("push machine id cache poisoned") = None;
    }
}

impl crate::push_sender::PushTransport for LazyCallosumPushDeviceConsumer {
    fn submit<'a>(
        &'a self,
        submission: crate::push_sender::PushSubmission,
    ) -> crate::push_sender::PushFuture<'a, Value> {
        Box::pin(async move {
            let body = match submission.request_at(crate::clock::now_ms()) {
                Ok(body) => body,
                Err(message) => return json!({"code":"fed_bad_request", "message":message}),
            };
            let client = match self.client().await {
                Ok(client) => client,
                Err(message) => {
                    return json!({"ok":false, "error":"rendezvous_unavailable", "retryable":true, "message":message})
                }
            };
            match client.submit(body).await {
                Ok(reply) => reply,
                Err(reply) => {
                    self.disconnect().await;
                    reply
                }
            }
        })
    }
}

impl PushTargetsLookup for LazyCallosumPushDeviceConsumer {
    fn read(&self) -> PushTargetsLookupFuture<'_> {
        Box::pin(async move { self.read_targets().await.map(|(targets, _)| targets) })
    }

    fn read_listed(
        &self,
    ) -> crate::push_sender::PushFuture<'_, Result<(Vec<PushTarget>, bool), String>> {
        Box::pin(self.read_targets())
    }

    fn read_all_paired(&self) -> crate::push_sender::PushFuture<'_, Option<Vec<String>>> {
        Box::pin(async move {
            let (targets, complete) = self.read_targets().await.ok()?;
            all_paired(targets, complete)
        })
    }

    fn machine_id(&self) -> Option<String> {
        self.machine_id
            .read()
            .expect("push machine id cache poisoned")
            .clone()
    }
}

struct CallosumPushDeviceClient {
    consumer: Arc<SubcConsumer>,
    target: RouteTarget,
    identity: BindIdentity,
    machine_id: Option<String>,
}

impl CallosumPushDeviceClient {
    async fn connect(
        connection_file: &Path,
        store: &prefrontal_core_store::AlfonsoCoreStore,
    ) -> Result<Self, String> {
        let consumer = SubcConsumer::connect(connection_file, ConsumerOptions::default())
            .await
            .map_err(|error| format!("connect callosum push-device consumer: {error}"))?;
        let machine_id = phone_hello_machine_id(store);
        Ok(Self {
            consumer: Arc::new(consumer),
            target: RouteTarget::ManagementSurface {
                module_id: CALLOSUM_MODULE_ID.to_string(),
            },
            identity: BindIdentity::new(
                prefrontal_core::MODULE_ID.to_string(),
                "callosum-push-device-consumer".to_string(),
            ),
            machine_id,
        })
    }

    async fn read(&self) -> Result<Value, String> {
        let body = serde_json::to_vec(&push_targets_request())
            .map_err(|error| format!("encode {PUSH_TARGETS_READ_OP}: {error}"))?;
        let bytes = crate::route_open::call(
            &self.consumer,
            self.target.clone(),
            self.identity.clone(),
            body,
            CallOptions {
                timeout: CALL_TIMEOUT,
                ..CallOptions::default()
            },
        )
        .await
        .map_err(|error| match error {
            CallError::Module(body) => format!(
                "callosum.push_targets_read handler error {}: {}",
                body.code, body.message
            ),
            other => format!("{PUSH_TARGETS_READ_OP}: {other}"),
        })?;
        serde_json::from_slice(&bytes)
            .map_err(|error| format!("decode {PUSH_TARGETS_READ_OP}: {error}"))
    }

    async fn submit(&self, body: Value) -> Result<Value, Value> {
        let body = serde_json::to_vec(&body).expect("push request is JSON");
        let options = CallOptions {
            timeout: Duration::from_secs(30),
            ..CallOptions::default()
        };
        let call = async {
            if !crate::call_keepalive::is_tool_work() {
                return crate::route_open::call(
                    &self.consumer,
                    self.target.clone(),
                    self.identity.clone(),
                    body,
                    options,
                )
                .await;
            }
            let handle = crate::route_open::open_route(
                &self.consumer,
                self.target.clone(),
                self.identity.clone(),
                options.clone(),
            )
            .await?;
            let consumer = self.consumer.clone();
            let (caller, mut dropped) = tokio::sync::watch::channel(());
            let task = tokio::spawn(async move {
                let (cancel, reply) = consumer.request_cancellable(&handle, body, options);
                tokio::pin!(reply);
                tokio::select! {
                    biased;
                    _ = dropped.changed() => {
                        let _ = cancel.cancel().await;
                        Err(CallError::OutcomeUnknown("The push submission was cancelled after it was sent, so whether the push went out is unknown.".into()))
                    }
                    result = &mut reply => result,
                }
            });
            let result = task
                .await
                .map_err(|error| CallError::OutcomeUnknown(error.into()))?;
            drop(caller);
            result
        };
        let bytes = call.await.map_err(|error| match error {
            CallError::Module(body) => json!({"code":body.code, "message":body.message}),
            // A lost local response is ambiguous too: the hosted worker could
            // already have submitted before the local route timed out.
            other => json!({"ok":false,"error":"rendezvous_indeterminate","retryable":true,"message":other.to_string()}),
        })?;
        serde_json::from_slice(&bytes).map_err(|error| json!({"ok":false,"error":"rendezvous_indeterminate","retryable":true,"message":format!("invalid push reply: {error}")}))
    }
}

#[derive(Debug, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
enum PushDeviceReadWire {
    NoDevice,
    NeedsReenrollment,
    NoRoute,
    Ready {
        push_seal_pubkey: String,
        routes: Vec<PushDeviceRouteWire>,
    },
}

#[derive(Debug, Deserialize)]
struct PushDeviceRouteWire {
    environment: PushRouteEnvironment,
    platform_token: String,
}

/// A ready reply read without looking at its sealing key.
#[derive(Debug, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
enum PushRoutesReadWire {
    Ready { routes: Vec<PushDeviceRouteWire> },
}

fn read_routes(routes: Vec<PushDeviceRouteWire>) -> Vec<PushDeviceRoute> {
    routes
        .into_iter()
        .map(|route| PushDeviceRoute {
            environment: route.environment,
            platform_token: route.platform_token,
        })
        .collect()
}

fn phone_hello_machine_id(store: &prefrontal_core_store::AlfonsoCoreStore) -> Option<String> {
    // Callosum forwards the daemon HELLO_ACK machine id unchanged in each phone hello.
    match store.local_machine_id_source() {
        prefrontal_core_store::agent_registry::LocalMachineIdSource::Daemon(machine_id) => {
            Some(machine_id)
        }
        prefrontal_core_store::agent_registry::LocalMachineIdSource::Unregistered
        | prefrontal_core_store::agent_registry::LocalMachineIdSource::DaemonPredatesMachineId => {
            None
        }
    }
}

pub fn push_targets_request() -> Value {
    json!({"method": PUSH_TARGETS_READ_OP, "params": {}})
}

#[derive(Deserialize)]
struct PushTargetsWire {
    targets: Vec<PushTargetWire>,
}

#[derive(Deserialize)]
struct PushTargetWire {
    fingerprint: String,
    name: String,
    target_x25519_pubkey_hex: String,
    push: Option<Value>,
    error: Option<PushTargetError>,
}

#[derive(Deserialize)]
struct PushTargetError {
    code: String,
    message: String,
}

pub fn decode_targets_reply(reply: Result<Value, String>) -> Result<Vec<PushTarget>, String> {
    let wire: PushTargetsWire = serde_json::from_value(reply?)
        .map_err(|error| format!("invalid {PUSH_TARGETS_READ_OP} reply: {error}"))?;
    Ok(wire
        .targets
        .into_iter()
        .map(|target| {
            let push = match (target.push, target.error) {
                (_, Some(error)) => {
                    PushDeviceReadResult::LookupFailed(format!("{}: {}", error.code, error.message))
                }
                (Some(push), None) => decode_lookup_reply(Ok(push)),
                (None, None) => PushDeviceReadResult::Unavailable("missing push state".into()),
            };
            PushTarget {
                fingerprint: target.fingerprint,
                name: target.name,
                target_x25519_pubkey_hex: target.target_x25519_pubkey_hex,
                push,
            }
        })
        .collect())
}

/// Every paired phone, or `None` when the list may leave one out.
fn all_paired(targets: Vec<PushTarget>, complete: bool) -> Option<Vec<String>> {
    complete.then(|| {
        targets
            .into_iter()
            .map(|target| target.fingerprint)
            .collect()
    })
}

fn says_complete(reply: &Value) -> bool {
    reply["complete"] == true
}

/// Read a reply and let the store forget phones that have long been missing.
/// Only a reply that says `complete: true` counts for that: an older Callosum
/// says nothing, and one that couldn't read whether a phone was removed leaves
/// that phone out and says false.
fn take_targets_reply(
    store: &prefrontal_core_store::AlfonsoCoreStore,
    reply: Value,
    now: i64,
) -> Result<Vec<PushTarget>, String> {
    let complete = says_complete(&reply);
    let targets = decode_targets_reply(Ok(reply))?;
    let listed: Vec<&str> = targets
        .iter()
        .map(|target| target.fingerprint.as_str())
        .collect();
    if let Err(error) = store.note_push_phones_listed(&listed, complete, now) {
        // The pushes don't depend on it, and the next list tries again.
        eprintln!("[push] phone_absence_unrecorded: {error}");
    }
    Ok(targets)
}

fn decode_lookup_reply(reply: Result<Value, String>) -> PushDeviceReadResult {
    let value = match reply {
        Ok(value) => value,
        Err(error) => return PushDeviceReadResult::Unavailable(error),
    };
    match serde_json::from_value::<PushDeviceReadWire>(value.clone()) {
        Ok(PushDeviceReadWire::NoDevice) => PushDeviceReadResult::NoDevice,
        Ok(PushDeviceReadWire::NeedsReenrollment) => PushDeviceReadResult::NeedsReenrollment,
        Ok(PushDeviceReadWire::NoRoute) => PushDeviceReadResult::NoRoute,
        Ok(PushDeviceReadWire::Ready {
            push_seal_pubkey,
            routes,
        }) => PushDeviceReadResult::Ready {
            push_seal_pubkey,
            routes: read_routes(routes),
        },
        Err(error) => {
            let error = format!("invalid callosum push-device reply: {error}");
            match serde_json::from_value(value) {
                Ok(PushRoutesReadWire::Ready { routes }) => PushDeviceReadResult::ReadyWithoutKey {
                    routes: read_routes(routes),
                    error,
                },
                Err(_) => PushDeviceReadResult::LookupFailed(error),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sha2::{Digest, Sha256};

    pub fn pinned_push_targets_vectors() -> Value {
        let bytes = include_bytes!("../../../test-vectors/push-targets-v1/cases.json");
        assert_eq!(
            format!("{:x}", Sha256::digest(bytes)),
            "c02cd9458b0248283438dc4cd850dcfc337319dcb76f800f710d55cb66e8bebb"
        );
        serde_json::from_slice(bytes).unwrap()
    }

    #[test]
    fn a_route_of_another_platform_keeps_its_name() {
        let read = |environment: Value| {
            decode_lookup_reply(Ok(json!({
                "state": "ready",
                "push_seal_pubkey": "a1",
                "routes": [{"environment": environment, "platform_token": "Token-1_b"}],
            })))
        };
        for name in ["production", "sandbox", "fcm"] {
            let PushDeviceReadResult::Ready { routes, .. } = read(json!(name)) else {
                panic!("{name} wasn't read");
            };
            assert_eq!(routes[0].environment.as_str(), name);
            assert_eq!(routes[0].platform_token, "Token-1_b");
        }
        for name in [json!(""), json!("a:b"), json!("x".repeat(33)), json!(1)] {
            assert!(
                matches!(read(name.clone()), PushDeviceReadResult::LookupFailed(_)),
                "{name}"
            );
        }
    }

    #[test]
    fn only_replies_that_say_complete_make_a_missing_phone_forgotten() {
        const LATER: i64 = 31 * 24 * 60 * 60_000;
        let dir = prefrontal_core_store::ScratchDir::new("push-targets-complete");
        for (index, (first, last, kept)) in [
            (
                json!({"targets": [], "complete": true}),
                json!({"targets": [], "complete": true}),
                false,
            ),
            (
                json!({"targets": [], "complete": true}),
                json!({"targets": [], "complete": false}),
                true,
            ),
            (json!({"targets": []}), json!({"targets": []}), true),
            // A reply that can't be read forgets nothing either.
            (
                json!({"targets": [], "complete": true}),
                json!({"complete": true}),
                true,
            ),
        ]
        .into_iter()
        .enumerate()
        {
            let path = dir.join(format!("{index}.sqlite"));
            let store = prefrontal_core_store::open_migrated_for_tests(
                &prefrontal_core_store::dev_descriptor(
                    "push-targets-complete",
                    path.to_string_lossy(),
                ),
            )
            .unwrap();
            store
                .replace_push_sender_key_acks(
                    "fp-a",
                    &["aaaaaaaaaaaaaaaa".into()],
                    None,
                    &Default::default(),
                    0,
                )
                .unwrap();
            take_targets_reply(&store, first, 0).unwrap();
            let readable = last.get("targets").is_some();
            assert_eq!(take_targets_reply(&store, last, LATER).is_ok(), readable);
            assert_eq!(
                !store.push_phone_ack("fp-a").unwrap().key_ids.is_empty(),
                kept,
                "case {index}"
            );
        }
    }

    #[test]
    fn a_ready_reply_without_a_usable_key_keeps_its_routes() {
        let routes = json!([{"environment": "sandbox", "platform_token": "token"}]);
        for (reply, reason) in [
            (
                json!({"state": "ready", "routes": routes}),
                "missing field `push_seal_pubkey`",
            ),
            (
                json!({"state": "ready", "push_seal_pubkey": null, "routes": routes}),
                "invalid type: null",
            ),
        ] {
            let PushDeviceReadResult::ReadyWithoutKey { routes, error } =
                decode_lookup_reply(Ok(reply))
            else {
                panic!("the routes weren't read");
            };
            assert_eq!(routes.len(), 1);
            assert_eq!(routes[0].platform_token, "token");
            assert!(error.contains(reason), "{error}");
        }
        for reply in [
            json!({"state": "ready"}),
            json!({"state": "ready", "routes": [{"environment": "sandbox"}]}),
        ] {
            assert!(matches!(
                decode_lookup_reply(Ok(reply)),
                PushDeviceReadResult::LookupFailed(_)
            ));
        }
    }

    /// Connected Devices' recorded lists: one that leaves out a phone it isn't
    /// sure about proves nothing about any phone.
    #[test]
    fn only_a_list_that_says_it_is_complete_names_all_paired_phones() {
        let vectors: Value = serde_json::from_str(include_str!(
            "../../../test-vectors/push-targets-v2/cases.json"
        ))
        .unwrap();
        let read = |name: &str| {
            let cases = vectors["cases"].as_array().unwrap();
            let case = cases.iter().find(|case| case["name"] == name).unwrap();
            assert_eq!(case["request"], push_targets_request(), "{name}");
            let reply = case["reply"].clone();
            let complete = says_complete(&reply);
            all_paired(decode_targets_reply(Ok(reply)).unwrap(), complete)
        };
        assert_eq!(
            read("ready-no-route-and-error").unwrap(),
            [
                "425ed4e4a36b30ea21b90e21c712c649",
                "8a83665f3798727f14f92ad0e6c99fda",
                "c4ed6cc9444165adc1760e90422af0c0",
            ]
        );
        assert_eq!(read("empty-roster").unwrap(), Vec::<String>::new());
        assert_eq!(read("one-tombstone-state-unreadable"), None);
        assert_eq!(read("all-tombstone-states-unreadable"), None);
        // An older Connected Devices doesn't say.
        assert!(!says_complete(&json!({"targets": []})));
    }

    #[tokio::test]
    async fn only_a_complete_list_says_that_no_phone_rings() {
        struct Listed(Vec<PushTarget>, bool);
        impl PushTargetsLookup for Listed {
            fn read(&self) -> PushTargetsLookupFuture<'_> {
                Box::pin(async { Ok(self.0.clone()) })
            }
            fn read_listed(
                &self,
            ) -> crate::push_sender::PushFuture<'_, Result<(Vec<PushTarget>, bool), String>>
            {
                Box::pin(async { Ok((self.0.clone(), self.1)) })
            }
        }
        let phone = |push| PushTarget {
            fingerprint: "a".into(),
            name: "A".into(),
            target_x25519_pubkey_hex: "aa".into(),
            push,
        };
        let silent = || vec![phone(PushDeviceReadResult::NoDevice)];
        let rings = || vec![phone(PushDeviceReadResult::LookupFailed("busy".into()))];
        for (targets, complete, expected) in [
            (vec![], true, RingingPhones::None),
            (silent(), true, RingingPhones::None),
            (vec![], false, RingingPhones::NoneListed),
            (silent(), false, RingingPhones::NoneListed),
            (rings(), false, RingingPhones::Some),
        ] {
            let heard = Listed(targets, complete).ringing_phones().await;
            assert_eq!(heard, Some(expected));
        }
    }

    #[test]
    fn callosum_push_targets_vectors_pin_bytes_requests_and_decoding() {
        let vectors = pinned_push_targets_vectors();
        let cases = vectors["cases"].as_array().unwrap();
        assert_eq!(cases.len(), 4);
        for case in cases {
            match case["name"].as_str().unwrap() {
                "ready-no-route-and-error" => {
                    assert_eq!(case["request"], push_targets_request());
                    assert_eq!(
                        case["caller"],
                        format!("reserved:{}", prefrontal_core::identity::LEGACY_MODULE_ID)
                    );
                    let targets = decode_targets_reply(Ok(case["reply"].clone())).unwrap();
                    assert_eq!(
                        targets,
                        vec![
                            PushTarget {
                                fingerprint: "425ed4e4a36b30ea21b90e21c712c649".into(),
                                name: "fixture-no-route-phone".into(),
                                target_x25519_pubkey_hex: "42".repeat(32),
                                push: PushDeviceReadResult::NoRoute
                            },
                            PushTarget {
                                fingerprint: "8a83665f3798727f14f92ad0e6c99fda".into(),
                                name: "fixture-ready-phone".into(),
                                target_x25519_pubkey_hex: "31".repeat(32),
                                push: PushDeviceReadResult::Ready {
                                    push_seal_pubkey: "e1".repeat(32),
                                    routes: vec![PushDeviceRoute {
                                        environment: PushRouteEnvironment::Sandbox,
                                        platform_token: "d2".repeat(32)
                                    }]
                                }
                            },
                            PushTarget {
                                fingerprint: "c4ed6cc9444165adc1760e90422af0c0".into(),
                                name: "fixture-unavailable-phone".into(),
                                target_x25519_pubkey_hex: "53".repeat(32),
                                push: PushDeviceReadResult::LookupFailed(
                                    "fed_target_unavailable: could not read push device state"
                                        .into()
                                )
                            },
                        ]
                    );
                }
                "empty-roster" => {
                    assert_eq!(case["request"], push_targets_request());
                    assert_eq!(
                        case["caller"],
                        format!("reserved:{}", prefrontal_core::identity::LEGACY_MODULE_ID)
                    );
                    assert_eq!(decode_targets_reply(Ok(case["reply"].clone())), Ok(vec![]));
                }
                "nonempty-params" => {
                    assert_ne!(case["request"], push_targets_request());
                    assert_eq!(case["refusal"]["code"], "fed_bad_request");
                    assert_eq!(case["refusal"]["message"], "params must be empty");
                    assert!(decode_targets_reply(Err(case["refusal"].to_string()))
                        .unwrap_err()
                        .contains("fed_bad_request"));
                }
                "wrong-caller" => {
                    assert_eq!(case["request"], push_targets_request());
                    assert_ne!(
                        case["caller"],
                        format!("reserved:{}", prefrontal_core::identity::LEGACY_MODULE_ID)
                    );
                    assert_eq!(case["refusal"]["code"], "fed_not_authorized");
                    assert_eq!(
                        case["refusal"]["message"],
                        "callosum.push_targets_read refuses caller direct"
                    );
                    assert!(decode_targets_reply(Err(case["refusal"].to_string()))
                        .unwrap_err()
                        .contains("fed_not_authorized"));
                }
                name => panic!("uncovered vector: {name}"),
            }
        }
    }

    #[test]
    fn embedded_worker_push_reply_ignores_unknown_fields_and_isolates_invalid_states() {
        let mut reply = pinned_push_targets_vectors()["cases"][0]["reply"].clone();
        let expected = decode_targets_reply(Ok(reply.clone()));
        reply["targets"][0]["push"]["future_worker_field"] = json!(true);
        reply["targets"][1]["push"]["future_worker_field"] = json!({"nested":1});
        reply["targets"][1]["push"]["routes"][0]["future_route_field"] = json!("ignored");
        assert_eq!(decode_targets_reply(Ok(reply.clone())), expected);
        reply["targets"][0]["push"] = json!({"state":"future_state"});
        let targets = decode_targets_reply(Ok(reply)).unwrap();
        assert!(matches!(
            targets[0].push,
            PushDeviceReadResult::LookupFailed(_)
        ));
        assert_eq!(targets[1], expected.unwrap()[1]);
        assert!(decode_targets_reply(Ok(json!({}))).is_err());
    }

    #[test]
    fn verbatim_read_states_decode_to_the_closed_protocol() {
        assert_eq!(
            decode_lookup_reply(Ok(json!({ "state": "no_device" }))),
            PushDeviceReadResult::NoDevice
        );
        assert_eq!(
            decode_lookup_reply(Ok(json!({ "state": "needs_reenrollment" }))),
            PushDeviceReadResult::NeedsReenrollment
        );
        assert_eq!(
            decode_lookup_reply(Ok(json!({ "state": "no_route" }))),
            PushDeviceReadResult::NoRoute
        );
        assert_eq!(
            decode_lookup_reply(Ok(json!({
                "state": "ready",
                "push_seal_pubkey": "reply-key",
                "routes": [{ "environment": "production", "platform_token": "apns-token" }],
            }))),
            PushDeviceReadResult::Ready {
                push_seal_pubkey: "reply-key".to_string(),
                routes: vec![PushDeviceRoute {
                    environment: PushRouteEnvironment::Production,
                    platform_token: "apns-token".to_string(),
                }],
            }
        );
    }

    #[test]
    fn consumer_error_mapping_is_unavailable_never_a_device_state() {
        let result = decode_lookup_reply(Err("subc transport refused the call".to_string()));
        assert!(
            matches!(result, PushDeviceReadResult::Unavailable(message) if message.contains("subc transport"))
        );
    }

    #[test]
    fn an_unknown_state_is_looked_up_again() {
        let result = decode_lookup_reply(Ok(json!({ "state": "future_state" })));
        assert!(matches!(result, PushDeviceReadResult::LookupFailed(_)));
    }

    #[test]
    fn target_errors_and_unknown_states_are_retryable_lookup_failures() {
        let targets = decode_targets_reply(Ok(json!({"targets": [
            {"fingerprint":"a", "name":"A", "target_x25519_pubkey_hex":"aa",
             "error":{"code":"fed_target_unavailable", "message":"could not read push device state"}},
            {"fingerprint":"b", "name":"B", "target_x25519_pubkey_hex":"bb", "push":{"state":"unknown"}},
            {"fingerprint":"c", "name":"C", "target_x25519_pubkey_hex":"cc"}
        ]}))).unwrap();
        assert_eq!(
            targets[0].push,
            PushDeviceReadResult::LookupFailed(
                "fed_target_unavailable: could not read push device state".into()
            )
        );
        assert!(matches!(
            targets[1].push,
            PushDeviceReadResult::LookupFailed(_)
        ));
        assert!(matches!(
            targets[2].push,
            PushDeviceReadResult::Unavailable(_)
        ));
    }
}
