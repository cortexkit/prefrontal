//! Optional steering is discovered from Broca's `llm-runner/v1` role.describe groups.
//! A missing declaration or failed discovery falls back to ordinary queued sends;
//! reconnects and expiry invalidate the cached answer without locking worker run state.

use std::future::Future;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Payload key a caller sets on a `prompt_session` effect to ask that the message steer into
/// the worker's running turn. Absent means queue. It is a request, not the wire value: the
/// executor turns it into `delivery: "steer"` only when Broca declares steer, and
/// strips it from the wire request either way.
pub const SEND_DELIVERY_REQUEST_KEY: &str = "substrate_send_delivery";

/// How long one role description reading is trusted on an unchanged daemon connection. Broca can
/// restart (or roll back) behind the same daemon connection, so the reading also expires.
const GATE_READING_TTL: Duration = Duration::from_secs(30);
pub const SINGLE_USE_RETENTION_SECONDS: u64 = 7 * 24 * 60 * 60;
const MAX_RETENTION_SECONDS: u64 = 30 * 24 * 60 * 60;

/// How a worker message joins its Broca session.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SendDelivery {
    /// Run after the current turn. Sent by omitting `delivery`, which every Broca build reads
    /// as a queue, so a queued send's bytes never depend on the gate.
    #[default]
    Queue,
    /// Join the running turn, or start a turn when the session is idle.
    Steer,
    /// Replace an auth-paused run only when its admitting request was lost.
    Interrupt,
}

impl SendDelivery {
    /// The `delivery` value to put on the wire, or `None` to omit the field.
    pub fn wire_value(self) -> Option<&'static str> {
        match self {
            Self::Queue => None,
            Self::Steer => Some("steer"),
            Self::Interrupt => Some("interrupt"),
        }
    }

    /// The mode a recorded `session.send` request went out with.
    pub fn of_request(request: &Value) -> Self {
        match request.get("delivery").and_then(Value::as_str) {
            Some("steer") => Self::Steer,
            Some("interrupt") => Self::Interrupt,
            _ if request["delivery"]
                .as_array()
                .is_some_and(|modes| modes.iter().any(|mode| mode == "steer")) =>
            {
                Self::Steer
            }
            _ => Self::Queue,
        }
    }
}

/// Mark a worker prompt payload as meant for the model's current work.
pub fn request_steer(payload: &mut Value) {
    if let Some(object) = payload.as_object_mut() {
        object.insert(SEND_DELIVERY_REQUEST_KEY.to_string(), Value::from("steer"));
    }
}

/// The mode a `prompt_session` payload asks for.
pub fn requested_send_delivery(payload: &Value) -> SendDelivery {
    match payload
        .get(SEND_DELIVERY_REQUEST_KEY)
        .and_then(Value::as_str)
    {
        Some("steer") => SendDelivery::Steer,
        _ => SendDelivery::Queue,
    }
}

/// The mode one worker send goes out with. A send id Broca may already hold keeps the mode it
/// was first sent with, because Broca refuses a reused send id whose `delivery` differs; only
/// a send with no journaled mode reads the gate.
pub fn resolve_send_delivery(
    journaled: Option<SendDelivery>,
    requested: SendDelivery,
    capability_advertised: bool,
) -> SendDelivery {
    match journaled {
        Some(mode) => mode,
        None if requested == SendDelivery::Steer && capability_advertised => SendDelivery::Steer,
        None => SendDelivery::Queue,
    }
}

/// Read only the optional group we use. Unknown keys and groups remain additive.
/// Interrupt's declaration alone must not enable steering.
pub fn describe_advertises_steer(reply: &Value) -> bool {
    reply
        .get("majors")
        .and_then(Value::as_array)
        .is_some_and(|majors| {
            majors
                .iter()
                .any(|major| major.get("version").and_then(Value::as_str) == Some("llm-runner/v1"))
        })
        && reply
            .get("capabilities")
            .and_then(Value::as_array)
            .is_some_and(|groups| {
                groups
                    .iter()
                    .any(|group| matches!(group.as_str(), Some("steer" | "delivery_order")))
            })
}

pub fn session_class_is_advertised(reply: &Value, session_class: &str) -> bool {
    if session_class.is_empty()
        || session_class.len() > 32
        || !session_class.bytes().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'_' | b'-')
        })
    {
        return false;
    }
    let runner_v1 = reply
        .get("majors")
        .and_then(Value::as_array)
        .is_some_and(|majors| {
            majors
                .iter()
                .any(|major| major.get("version").and_then(Value::as_str) == Some("llm-runner/v1"))
        });
    let capability_group = reply
        .get("capabilities")
        .and_then(Value::as_array)
        .is_some_and(|groups| {
            groups
                .iter()
                .any(|group| group.as_str() == Some("session_class"))
        });
    // `session_class.backup_classes` names the classes Broca backs up (today
    // only `head`). It is not the list of classes a sender may use: every
    // worker class must be sent precisely so it is NOT treated as a head.
    runner_v1 && capability_group
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BrocaSessionClass {
    Head,
    Mason,
    Sidekick,
    Oneshot,
    Consult,
    Spec,
}

impl BrocaSessionClass {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Head => "head",
            Self::Mason => "mason",
            Self::Sidekick => "sidekick",
            Self::Oneshot => "oneshot",
            Self::Consult => "consult",
            Self::Spec => "spec",
        }
    }
}

/// Return the single-use session retention supported by this Broca, only when the
/// runner advertises the complete retention capability contract.
pub fn single_use_retention_seconds(reply: &Value) -> Option<u64> {
    Some(
        legacy_retention_max_seconds(reply)?
            .min(SINGLE_USE_RETENTION_SECONDS)
            .min(MAX_RETENTION_SECONDS),
    )
}

pub(super) fn legacy_retention_max_seconds(reply: &Value) -> Option<u64> {
    let runner_v1 = reply
        .get("majors")
        .and_then(Value::as_array)
        .is_some_and(|majors| {
            majors
                .iter()
                .any(|major| major.get("version").and_then(Value::as_str) == Some("llm-runner/v1"))
        });
    let retention_advertised = reply
        .get("capabilities")
        .and_then(Value::as_array)
        .is_some_and(|groups| {
            groups
                .iter()
                .any(|group| group.as_str() == Some("retention"))
        });
    if !runner_v1 || !retention_advertised {
        return None;
    }

    let retention = reply.get("retention")?;
    let max_seconds = retention.get("max_seconds")?.as_u64()?;
    // The deletion bound is part of the advertised contract, not optional metadata.
    retention.get("delete_within_ms")?.as_u64()?;
    Some(max_seconds)
}

#[derive(Debug, Clone)]
struct RoleDescribeReading {
    connection_epoch: u64,
    reply: std::sync::Arc<Value>,
    read_at: Instant,
}

/// One cached role description is shared by the runner's optional send features.
#[derive(Debug, Default)]
pub struct RoleDescribeCacheCell {
    reading: std::sync::Mutex<Option<RoleDescribeReading>>,
    refresh: tokio::sync::Mutex<()>,
}

impl RoleDescribeCacheCell {
    pub fn cached(&self, connection_epoch: u64) -> Option<std::sync::Arc<Value>> {
        self.reading.lock().ok().and_then(|reading| {
            reading.as_ref().and_then(|reading| {
                (reading.connection_epoch == connection_epoch
                    && Instant::now().saturating_duration_since(reading.read_at) < GATE_READING_TTL)
                    .then(|| reading.reply.clone())
            })
        })
    }

    /// Reuse the role description while it is fresh; failed reads remain uncached so a later
    /// caller can retry, and concurrent feature checks share one in-flight discovery. A failed
    /// read keeps its reason, so a caller can tell an unreachable runner from a missing feature.
    pub async fn description_result<F, Fut>(
        &self,
        connection_epoch: u64,
        read_describe: F,
    ) -> Result<std::sync::Arc<Value>, String>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<Value, String>>,
    {
        self.description_typed(connection_epoch, read_describe)
            .await
    }

    pub(super) async fn description_typed<F, Fut, E>(
        &self,
        connection_epoch: u64,
        read_describe: F,
    ) -> Result<std::sync::Arc<Value>, E>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<Value, E>>,
    {
        if let Some(reply) = self.cached(connection_epoch) {
            return Ok(reply);
        }
        let _refreshing = self.refresh.lock().await;
        if let Some(reply) = self.cached(connection_epoch) {
            return Ok(reply);
        }
        let answer = read_describe().await.map(std::sync::Arc::new);
        if let Ok(reply) = answer.as_ref() {
            if let Ok(mut reading) = self.reading.lock() {
                *reading = Some(RoleDescribeReading {
                    connection_epoch,
                    reply: reply.clone(),
                    read_at: Instant::now(),
                });
            }
        }
        answer
    }

    /// Read through the shared lock without consulting the cached reading, then store a
    /// successful answer. For callers that must not trust a description that may predate a
    /// runner restart.
    pub async fn refresh_result<F, Fut>(
        &self,
        connection_epoch: u64,
        read_describe: F,
    ) -> Result<std::sync::Arc<Value>, String>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<Value, String>>,
    {
        let _refreshing = self.refresh.lock().await;
        let answer = read_describe().await.map(std::sync::Arc::new);
        if let Ok(reply) = answer.as_ref() {
            if let Ok(mut reading) = self.reading.lock() {
                *reading = Some(RoleDescribeReading {
                    connection_epoch,
                    reply: reply.clone(),
                    read_at: Instant::now(),
                });
            }
        }
        answer
    }
}

#[cfg(test)]
mod shared_description_tests {
    #[test]
    fn send_promote_steer_delivery_order_and_legacy_retention_are_unchanged() {
        use super::*;
        use crate::llm_runner_consumer::send_promote_describe_tests as samples;
        for (name, [before, after]) in samples::pairs() {
            let read = |description: &Value| {
                let steer = describe_advertises_steer(description);
                let delivery_order = describe_advertises_delivery_order(description);
                let retention = single_use_retention_seconds(description);
                assert!(steer && delivery_order);
                assert_eq!(
                    retention,
                    if name.contains("-pi.") {
                        None
                    } else {
                        Some(604_800)
                    }
                );
                let classes = ["mason", "sidekick", "oneshot", "consult", "spec", "head"]
                    .map(|class| session_class_is_advertised(description, class));
                assert_eq!(classes, [false; 6]);
                (steer, delivery_order, retention, classes)
            };
            assert_eq!(read(&before), read(&after), "{name}");
        }
    }

    use super::*;
    use std::sync::Arc;

    #[tokio::test]
    async fn role_description_hits_share_the_document_and_refresh_replaces_it() {
        let cache = RoleDescribeCacheCell::default();
        let first = cache
            .description_result(1, || async {
                Ok(serde_json::json!({"capabilities":["steer"], "bulk":"x".repeat(600_000)}))
            })
            .await
            .unwrap();
        for _ in 0..100 {
            let next = cache
                .description_result(1, || async { panic!("warm description must not probe") })
                .await
                .unwrap();
            assert!(
                Arc::ptr_eq(&first, &next),
                "cache hits must not clone the describe map"
            );
        }
        assert!(cache.cached(2).is_none());
        let fresh = cache
            .refresh_result(1, || async { Ok(serde_json::json!({"capabilities":[]})) })
            .await
            .unwrap();
        assert!(!Arc::ptr_eq(&first, &fresh));
        assert!(Arc::ptr_eq(&fresh, &cache.cached(1).unwrap()));
        assert_eq!(first["capabilities"], serde_json::json!(["steer"]));
        assert!(cache
            .refresh_result(1, || async { Err("unavailable".into()) })
            .await
            .is_err());
        assert!(Arc::ptr_eq(&fresh, &cache.cached(1).unwrap()));
        cache.reading.lock().unwrap().as_mut().unwrap().read_at = Instant::now() - GATE_READING_TTL;
        assert!(cache.cached(1).is_none());
        let after_ttl = cache
            .description_result(1, || async { Ok(serde_json::json!({"new":true})) })
            .await
            .unwrap();
        assert!(!Arc::ptr_eq(&fresh, &after_ttl));
    }
}

/// The gate shared by every send on one Broca consumer: the cached reading plus a lock that
/// lets only one role description read be in flight at a time.
#[derive(Debug, Default)]
pub struct SendDeliveryGateCell {
    gate: std::sync::Mutex<SendDeliveryGate>,
    refresh: tokio::sync::Mutex<()>,
    /// Set on a cell that reads another group from the same role description: its readings
    /// are not about steering, so the steer log lines are not printed for it.
    quiet: bool,
}

impl SendDeliveryGateCell {
    /// A cell whose readings print no steer log lines.
    pub fn quiet(mut self) -> Self {
        self.quiet = true;
        self
    }

    fn cached(&self, connection_epoch: u64) -> Option<bool> {
        self.gate
            .lock()
            .ok()
            .and_then(|gate| gate.cached(connection_epoch, Instant::now()))
    }

    /// Read the capability once per connection epoch and cache successful answers.
    /// Concurrent refreshes coalesce; failed reads stay unknown so callers can retry
    /// discovery rather than treating an unreachable runner as unsupported.
    /// Call outside a worker's run-state lock so discovery cannot block other sends.
    pub async fn advertised_with_result<F, Fut>(
        &self,
        connection_epoch: u64,
        read_describe: F,
    ) -> Result<bool, String>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<bool, String>>,
    {
        if let Some(advertised) = self.cached(connection_epoch) {
            return Ok(advertised);
        }
        let _refreshing = self.refresh.lock().await;
        // The read this caller waited behind may already have answered for this epoch.
        if let Some(advertised) = self.cached(connection_epoch) {
            return Ok(advertised);
        }
        let answer = read_describe().await;
        let Ok(mut gate) = self.gate.lock() else {
            return answer;
        };
        let (advertised, line) = gate.record(
            connection_epoch,
            answer.as_ref().ok().copied(),
            Instant::now(),
        );
        if let Some(line) = line.filter(|_| !self.quiet) {
            eprintln!("{line}");
        }
        if answer.is_err() {
            debug_assert!(!advertised);
        }
        answer
    }
}

#[derive(Debug, Clone, Copy)]
struct GateReading {
    connection_epoch: u64,
    advertised: bool,
    read_at: Instant,
}

/// The cached answer to "does the connected Broca accept `delivery`?". A reading is reused
/// only on the same daemon connection epoch and within [`GATE_READING_TTL`].
#[derive(Debug, Default)]
pub struct SendDeliveryGate {
    reading: Option<GateReading>,
}

impl SendDeliveryGate {
    /// The cached answer, when it is still valid for this connection.
    pub fn cached(&self, connection_epoch: u64, now: Instant) -> Option<bool> {
        self.reading
            .filter(|reading| {
                reading.connection_epoch == connection_epoch
                    && now.saturating_duration_since(reading.read_at) < GATE_READING_TTL
            })
            .map(|reading| reading.advertised)
    }

    /// Store a successful reading. A failed discovery remains unknown so the next send retries.
    /// Successful readings log on the first answer or a change, rather than on every send.
    /// Failed discovery logs its queued fallback and retry policy.
    pub fn record(
        &mut self,
        connection_epoch: u64,
        describe_answer: Option<bool>,
        now: Instant,
    ) -> (bool, Option<String>) {
        let advertised = describe_answer.unwrap_or(false);
        let changed = self.reading.is_none_or(|previous| {
            previous.connection_epoch != connection_epoch || previous.advertised != advertised
        });
        self.reading = describe_answer.map(|advertised| GateReading {
            connection_epoch,
            advertised,
            read_at: now,
        });
        let line = changed.then(|| {
            let why = match describe_answer {
                Some(true) => "Broca's role.describe declares steer".to_string(),
                Some(false) => "Broca's role.describe does not declare steer".to_string(),
                None => "Broca's role.describe did not answer; retrying on the next send".to_string(),
            };
            let choice = if advertised {
                "steering messages meant for a running turn"
            } else {
                "omitting delivery, so every send is a plain queue"
            };
            format!("[Broca] session.send delivery (connection epoch {connection_epoch}): {choice}; {why}")
        });
        (advertised, line)
    }
}

/// Negotiate ordered delivery without letting an old runner turn a reminder into a wake.
pub fn apply_delivery_order(request: &mut Value, advertised: bool) -> Result<(), &'static str> {
    let has_template = request.get("template").is_some();
    if !advertised {
        if has_template
            || request["delivery"].as_array().is_some_and(|modes| {
                modes
                    .iter()
                    .any(|mode| mode == "turn_system" || mode == "tool_result")
            })
        {
            return Err("delivery_order not advertised for non-waking delivery");
        }
        let mode = SendDelivery::of_request(request);
        if let Some(object) = request.as_object_mut() {
            object.remove("dedupe_key");
            object.remove("expires_at_ms");
            if object.get("delivery").is_some_and(Value::is_array) {
                object.insert(
                    "delivery".into(),
                    Value::from(mode.wire_value().unwrap_or("queue")),
                );
            }
        }
        return Ok(());
    }
    if request["delivery"].is_array() {
        return Ok(());
    }
    let delivery = match request.get("delivery").and_then(Value::as_str) {
        Some("interrupt") => {
            if let Some(object) = request.as_object_mut() {
                object.remove("dedupe_key");
                object.remove("expires_at_ms");
            }
            return Ok(());
        }
        Some("steer") => cortexkit_role_llm_runner::send::Delivery::Steer,
        _ => cortexkit_role_llm_runner::send::Delivery::Queue,
    };
    let modes = cortexkit_role_llm_runner::delivery_order::legacy_equivalent(delivery)
        .expect("not interrupt");
    request["delivery"] = serde_json::to_value(modes).expect("delivery modes serialize");
    Ok(())
}

pub fn describe_advertises_delivery_order(reply: &Value) -> bool {
    reply["majors"].as_array().is_some_and(|majors| {
        majors
            .iter()
            .any(|major| major["version"] == "llm-runner/v1")
    }) && reply["capabilities"].as_array().is_some_and(|groups| {
        groups
            .iter()
            .any(|group| group == cortexkit_role_llm_runner::capabilities::DELIVERY_ORDER)
    })
}
