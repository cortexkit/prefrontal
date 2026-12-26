//! ck-bus owns agent consumers on all three agent streams. Core reconciles
//! registry identities and binds existing cursors, never creating production
//! consumers with its own credential. Deletion always fails closed on effect
//! census errors; a missing registry identity is not terminal evidence.
use super::{health, AbortOnDrop, BusClient, CredentialRoute};
use crate::manager_runtime::ManagerRuntime;
use cortexkit_bus_trait::DurableOwner;
use serde::Deserialize;
use serde_json::{json, Value};
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

#[derive(Debug, Deserialize)]
pub(crate) struct BindReply {
    pub agent_id: String,
    pub durables: Vec<BoundDurable>,
}
#[derive(Debug, Deserialize)]
pub(crate) struct BoundDurable {
    pub stream: String,
    pub durable: String,
    pub filter_subject: String,
    pub created: bool,
}
#[derive(Debug, Deserialize)]
pub(crate) struct DeleteReply {
    pub agent_id: String,
    pub deleted: Vec<String>,
    pub purged: HashMap<String, u64>,
}
#[derive(Debug, Deserialize)]
pub(crate) struct ListedDurable {
    pub agent_id: Option<String>,
    pub stream: String,
    pub durable: String,
    pub pending: u64,
    pub filter_subject: Option<String>,
}
#[derive(Debug, Deserialize)]
pub(crate) struct EffectsPending {
    pub agent_id: String,
    pub stream: String,
    pub durable: String,
    pub bound: bool,
    pub undelivered: u64,
    pub in_flight: u64,
    pub pending: u64,
}

fn decode<T: serde::de::DeserializeOwned>(value: Value) -> Result<T, String> {
    serde_json::from_value(value).map_err(|e| format!("ckbus durable reply: {e}"))
}

/// Callers ask only about agents the store already records as terminal; that
/// row, never a durable's absence, is what authorizes cleanup. Every field is
/// required even for an unbound durable, and the reported total must agree
/// with both components. Neither malformed nor contradictory census replies may
/// authorize deleting a consumer with effect work in flight. An unbound durable
/// with nothing pending is still deleted: the delete is idempotent and also
/// clears the agent's other two streams.
fn can_delete(value: Value, agent: &str, effect_stream: &str) -> Result<bool, String> {
    let reply: EffectsPending = decode(value)?;
    let durable =
        cortexkit_bus_naming::AccountNames::consumer_name(agent).map_err(|e| e.to_string())?;
    if reply.agent_id != agent
        || reply.stream != effect_stream
        || reply.durable != durable
        || reply.undelivered.checked_add(reply.in_flight) != Some(reply.pending)
    {
        return Err("ckbus effect census identity or total mismatch".into());
    }
    tracing::debug!(
        agent,
        bound = reply.bound,
        pending = reply.pending,
        "bus.agent_durable.effect_census"
    );
    Ok(reply.pending == 0)
}

/// The ck-bus management calls durable reconciliation makes. Production sends
/// them over the credential route; tests substitute a scripted ck-bus. The
/// future is declared `Send` here because the bus loop runs on a spawned task.
pub(super) trait DurableAdmin {
    fn call(
        &self,
        method: &str,
        params: Value,
    ) -> impl std::future::Future<Output = Result<Value, String>> + Send;
}

impl DurableAdmin for CredentialRoute {
    fn call(
        &self,
        method: &str,
        params: Value,
    ) -> impl std::future::Future<Output = Result<Value, String>> + Send {
        CredentialRoute::call(self, method, params)
    }
}

/// What one reconcile pass learned from ck-bus's durable inventory.
struct Reconciled {
    /// Agents whose WAKE durable ck-bus listed. `None` when the listing itself
    /// failed: then a missing agent proves nothing, so running consumers stay.
    known: Option<HashSet<String>>,
    /// Pending messages per stream, summed over the agent rows that passed
    /// the identity check. `None` when the listing failed.
    lag: Option<HashMap<String, u64>>,
    /// Problems that should mark the wake consumer unhealthy.
    failures: Vec<String>,
}

/// Read ck-bus's agent durable inventory. A row whose identity disagrees with
/// its agent is dropped on its own: its agent stays unknown, so the bind step
/// rebinds that agent and checks ck-bus's bind reply instead. One bad row never
/// hides the other agents' rows.
async fn list_inventory(
    admin: &impl DurableAdmin,
    wake_stream: &str,
) -> Result<(HashSet<String>, HashMap<String, u64>), String> {
    let rows: Vec<ListedDurable> =
        decode(admin.call("ckbus.agent_durables_list", json!({})).await?)?;
    let mut known = HashSet::new();
    let mut lag = HashMap::new();
    for row in rows {
        let Some(id) = row.agent_id else {
            crate::log_throttle::throttled!(warn, "bus.agent_durable_non_agent", format!("{} {}", row.durable, row.stream);
                durable = row.durable,
                stream = row.stream,
                "bus.agent_durable.non_agent_consumer"
            );
            continue;
        };
        let matches = cortexkit_bus_naming::AccountNames::consumer_name(&id)
            .is_ok_and(|durable| row.durable == durable && row.filter_subject.is_some());
        if !matches {
            crate::log_throttle::throttled!(warn, "bus.agent_durable_mismatch", format!("{id} {} {}", row.durable, row.stream);
                agent = id,
                durable = row.durable,
                stream = row.stream,
                "bus.agent_durable.list_identity_mismatch"
            );
            continue;
        }
        if row.stream == wake_stream {
            known.insert(id);
        }
        *lag.entry(row.stream).or_insert(0u64) += row.pending;
    }
    Ok((known, lag))
}

/// Delete one terminal agent's durables once the effect census allows it.
/// Returns whether ck-bus confirmed the delete for this agent.
async fn retire_agent(
    admin: &impl DurableAdmin,
    agent: &str,
    effect_stream: &str,
) -> Result<bool, String> {
    let census = admin
        .call("ckbus.agent_effects_pending", json!({"agent_id":agent}))
        .await?;
    if !can_delete(census, agent, effect_stream)? {
        return Ok(false);
    }
    let reply: DeleteReply = decode(
        admin
            .call("ckbus.agent_durable_delete", json!({"agent_id":agent}))
            .await?,
    )?;
    if reply.agent_id != agent {
        return Err("ckbus delete identity mismatch".into());
    }
    tracing::debug!(agent, deleted = ?reply.deleted, purged = ?reply.purged, "bus.agent_durable.deleted");
    Ok(true)
}

#[derive(Default)]
pub(super) struct AgentConsumers {
    tasks: HashMap<String, AbortOnDrop<String>>,
    peer_tasks: HashMap<String, AbortOnDrop<String>>,
    residence: HashMap<String, String>,
    next_reconcile: i64,
    /// Terminal agents whose durables ck-bus has confirmed deleted on this
    /// connection. Later reconciles skip them instead of repeating the effect
    /// census and delete for every agent that ever ended. The set is lost on
    /// reconnect or restart, which costs one more census per terminal agent.
    retired: HashSet<String>,
    /// Agents whose durables last failed to bind or whose reader ended, and
    /// when to try again.
    bind_retry: BindBackoff,
}

/// Per-agent backoff for failed durable binds. The bind step runs every
/// second, and each attempt calls ck-bus and opens two bus consumers, so an
/// agent whose bind keeps failing waits longer between attempts: from
/// [`BIND_RETRY_FIRST_MS`], doubling up to [`BIND_RETRY_MAX_MS`]. A reader that
/// ends counts as a failed bind.
#[derive(Default)]
struct BindBackoff(HashMap<String, BindFailure>);

struct BindFailure {
    next_at: i64,
    delay: i64,
    error: String,
}

const BIND_RETRY_FIRST_MS: i64 = 2_000;
const BIND_RETRY_MAX_MS: i64 = 5 * 60_000;

impl BindBackoff {
    /// The last bind error for `agent`, while its retry is not due yet.
    fn waiting(&self, agent: &str, now: i64) -> Option<&str> {
        self.0
            .get(agent)
            .filter(|failure| now < failure.next_at)
            .map(|failure| failure.error.as_str())
    }

    fn failed(&mut self, agent: &str, now: i64, error: String) {
        let delay = self.0.get(agent).map_or(BIND_RETRY_FIRST_MS, |failure| {
            failure.delay.saturating_mul(2).min(BIND_RETRY_MAX_MS)
        });
        self.0.insert(
            agent.to_owned(),
            BindFailure {
                next_at: now.saturating_add(delay),
                delay,
                error,
            },
        );
    }

    /// The agent's readers are running. Its wait starts over only once they have
    /// run for as long as the last one: a bind can succeed and its reader still
    /// end at once.
    fn running(&mut self, agent: &str, now: i64) {
        let recovered =
            |failure: &BindFailure| now >= failure.next_at.saturating_add(failure.delay);
        if self.0.get(agent).is_some_and(recovered) {
            self.0.remove(agent);
        }
    }

    fn retain(&mut self, live: &HashSet<String>) {
        self.0.retain(|agent, _| live.contains(agent));
    }
}

/// Why the agent's reader in `tasks` ended. `None` while it runs or has none.
async fn end_reason(
    tasks: &mut HashMap<String, AbortOnDrop<String>>,
    agent: &str,
) -> Option<String> {
    if tasks.get(agent).is_none_or(|task| !task.0.is_finished()) {
        return None;
    }
    let mut task = tasks.remove(agent)?;
    Some(match (&mut task.0).await {
        Ok(reason) => reason,
        Err(error) => error.to_string(),
    })
}

impl AgentConsumers {
    /// Forget the agent's readers that ended, write down why, and hold back the
    /// next bind like after one that failed.
    async fn note_ended_readers(&mut self, agent: &str, now: i64) {
        let mut ended = Vec::new();
        for (stream, tasks) in [("wake", &mut self.tasks), ("peer", &mut self.peer_tasks)] {
            let Some(reason) = end_reason(tasks, agent).await else {
                continue;
            };
            crate::log_throttle::throttled!(warn, "bus.agent_reader_ended", format!("{agent} {stream} {reason}"); agent, stream, reason, "bus.agent_durable.reader_ended");
            ended.push(format!("{stream} reader ended: {reason}"));
        }
        if !ended.is_empty() {
            self.bind_retry.failed(agent, now, ended.join("; "));
        }
    }

    /// Ask ck-bus for its durable inventory and retire terminal agents'
    /// durables. Each problem is confined to its own row or agent: a bad list
    /// row, a failed census or a failed delete never stops the other agents'
    /// cleanup or the bind step that follows.
    async fn reconcile<'a>(
        &mut self,
        admin: &impl DurableAdmin,
        wake_stream: &str,
        effect_stream: &str,
        terminal: impl IntoIterator<Item = &'a str>,
    ) -> Reconciled {
        let mut failures = Vec::new();
        let (known, lag) = match list_inventory(admin, wake_stream).await {
            Ok((known, lag)) => (Some(known), Some(lag)),
            Err(error) => {
                crate::log_throttle::throttled!(warn, "bus.agent_durable_list", error.to_string(); error, "bus.agent_durable.list_failed");
                failures.push(format!("ckbus durable list: {error}"));
                (None, None)
            }
        };
        let mut terminal_now = HashSet::new();
        for agent in terminal {
            terminal_now.insert(agent);
            if self.retired.contains(agent) {
                continue;
            }
            // Terminal store rows authorize lifecycle cleanup; absence never
            // does. Any pending or error reply postpones deletion.
            match retire_agent(admin, agent, effect_stream).await {
                Ok(true) => {
                    self.retired.insert(agent.to_owned());
                }
                Ok(false) => {}
                Err(error) => {
                    crate::log_throttle::throttled!(warn, "bus.agent_durable_delete", format!("{agent} {error}"); agent, error, "bus.agent_durable.delete_deferred")
                }
            }
        }
        // An agent that is no longer terminal (or no longer in the registry)
        // must be checked again if it ever ends.
        self.retired.retain(|id| terminal_now.contains(id.as_str()));
        Reconciled {
            known,
            lag,
            failures,
        }
    }

    pub(super) async fn refresh(
        &mut self,
        bus: &BusClient,
        manager: &Arc<ManagerRuntime>,
        route: Option<&CredentialRoute>,
        health: &health::SharedHealth,
        now: i64,
    ) -> Result<(), String> {
        let reconcile = now >= self.next_reconcile;
        // Only a reconcile with the management route touches terminal agents,
        // so the other one-second ticks use only the live registry snapshot.
        let include_gone = reconcile && route.is_some();
        let m = Arc::clone(manager);
        let agents = tokio::task::spawn_blocking(move || m.wake_agents(include_gone))
            .await
            .map_err(|e| e.to_string())??;
        let live = agents
            .iter()
            .filter(|a| a.terminal.is_none())
            .map(|a| a.agent_id.clone())
            .collect::<HashSet<_>>();
        // The replan entry lives only while this pass serves the agent. An
        // agent that left the live set (terminal, or gone from the registry)
        // loses its serving tasks here, so its replan entry goes with them.
        // A stored replan permit survives while the agent is served, even
        // when no consumer currently holds the entry.
        let mut unserved = Vec::new();
        self.tasks.retain(|id, _| {
            let keep = live.contains(id);
            if !keep {
                unserved.push(id.clone());
            }
            keep
        });
        self.peer_tasks.retain(|id, _| {
            let keep = live.contains(id);
            if !keep {
                unserved.push(id.clone());
            }
            keep
        });
        self.residence.retain(|id, _| {
            let keep = live.contains(id);
            if !keep {
                unserved.push(id.clone());
            }
            keep
        });
        for id in unserved {
            manager.forget_wake_replan(&id);
        }
        self.bind_retry.retain(&live);
        let mut known = None;
        let mut failures = Vec::new();
        if reconcile {
            self.next_reconcile = now.saturating_add(30_000);
            if let Some(route) = route {
                let streams = bus.account.streams();
                // Collected first: an iterator adaptor's closure held across
                // the awaits below would make this future fail to be `Send`.
                let terminal: Vec<&str> = agents
                    .iter()
                    .filter(|a| a.terminal.is_some())
                    .map(|a| a.agent_id.as_str())
                    .collect();
                let pass = self
                    .reconcile(route, &streams.wake, &streams.effect, terminal)
                    .await;
                if let Some(lag) = pass.lag {
                    health.lock().unwrap().consumer_lag = lag;
                }
                known = pass.known;
                failures.extend(pass.failures);
            }
        }
        for agent in agents.iter().filter(|a| a.terminal.is_none()) {
            let id = &agent.agent_id;
            if let Err(error) = super::tokens::validate_agent(id) {
                failures.push(error);
                continue;
            }
            let identity = format!("{:?}", agent.residence);
            if self.residence.get(id).is_some_and(|old| old != &identity) {
                manager.wake_replan_notify(id).notify_one();
            }
            self.residence.insert(id.clone(), identity);
            self.note_ended_readers(id, now).await;
            if self.tasks.contains_key(id)
                && self.peer_tasks.contains_key(id)
                && (!reconcile
                    || route.is_none()
                    || known.as_ref().is_none_or(|known| known.contains(id)))
            {
                self.bind_retry.running(id, now);
                continue;
            }
            if let Some(error) = self.bind_retry.waiting(id, now) {
                failures.push(format!("{id}: {error}"));
                continue;
            }
            let bind = async {
                if let Some(route) = route {
                    let reply: BindReply = decode(
                        route
                            .call("ckbus.agent_durable_bind", json!({"agent_id":id}))
                            .await?,
                    )?;
                    let durable = cortexkit_bus_naming::AccountNames::consumer_name(id)
                        .map_err(|e| e.to_string())?;
                    if reply.agent_id != *id
                        || reply.durables.len() != 3
                        || reply
                            .durables
                            .iter()
                            .any(|row| row.durable != durable || row.filter_subject.is_empty())
                    {
                        return Err("ckbus bind identity mismatch".into());
                    }
                    for row in reply.durables {
                        tracing::debug!(
                            stream = row.stream,
                            created = row.created,
                            "bus.agent_durable.bound"
                        );
                    }
                } else {
                    #[cfg(debug_assertions)]
                    provision_test_agent(bus, id).await?;
                }
                let wake = bus
                    .bind(&bus.account.streams().wake, DurableOwner::Agent(id))
                    .await?;
                let peer = bus
                    .bind(&bus.account.streams().peer, DurableOwner::Agent(id))
                    .await?;
                Ok::<_, String>((wake, peer))
            }
            .await;
            match bind {
                Ok((cursor, peer)) => {
                    self.tasks.insert(
                        id.clone(),
                        AbortOnDrop(tokio::spawn(super::wake_consumer::run(
                            manager.clone(),
                            id.clone(),
                            bus.account.clone(),
                            cursor,
                        ))),
                    );
                    self.peer_tasks.insert(
                        id.clone(),
                        AbortOnDrop(tokio::spawn(super::peer_consumer::run(
                            manager.clone(),
                            id.clone(),
                            bus.account.clone(),
                            peer,
                        ))),
                    );
                }
                Err(error) => {
                    failures.push(format!("{id}: {error}"));
                    self.bind_retry.failed(id, now, error);
                }
            }
        }
        if failures.is_empty() {
            health.lock().unwrap().wake_consumer_up();
        } else {
            health
                .lock()
                .unwrap()
                .wake_consumer_down(now, failures.join("; "));
        }
        Ok(())
    }
}

/// This provisioning authority exists only in debug builds connected through
/// the loopback test hook. Release core has no consumer-create implementation.
#[cfg(debug_assertions)]
async fn provision_test_agent(bus: &BusClient, agent: &str) -> Result<(), String> {
    use async_nats::jetstream::consumer::{pull, AckPolicy};
    use std::time::Duration;
    let js = async_nats::jetstream::new(bus.connection.client());
    let names = bus.account.streams();
    for (stream, filter) in [
        (
            &names.wake,
            bus.account.wake_fire(agent).map_err(|e| e.to_string())?,
        ),
        (
            &names.peer,
            bus.account
                .peer_binding()
                .replacen(".*.", &format!(".{agent}."), 1),
        ),
        (
            &names.effect,
            bus.account
                .effect_binding()
                .replacen(".*.", &format!(".{agent}."), 1),
        ),
    ] {
        tokio::time::timeout(Duration::from_secs(2), async {
            let stream = js.get_stream(stream).await.map_err(|e| e.to_string())?;
            stream
                .get_or_create_consumer(
                    &cortexkit_bus_naming::AccountNames::consumer_name(agent)
                        .map_err(|e| e.to_string())?,
                    pull::Config {
                        durable_name: Some(
                            cortexkit_bus_naming::AccountNames::consumer_name(agent)
                                .map_err(|e| e.to_string())?,
                        ),
                        filter_subject: filter,
                        ack_policy: AckPolicy::Explicit,
                        ack_wait: Duration::from_secs(30),
                        ..Default::default()
                    },
                )
                .await
                .map_err(|e| e.to_string())?;
            Ok::<_, String>(())
        })
        .await
        .map_err(|_| "test agent provisioning timeout".to_owned())??;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    fn vector(name: &str) -> Value {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../test-vectors/ckbus-agent-durables-v1");
        serde_json::from_str(&std::fs::read_to_string(root.join(format!("{name}.json"))).unwrap())
            .unwrap()
    }
    #[test]
    fn a_failing_bind_is_retried_with_a_growing_delay_until_it_succeeds() {
        let mut backoff = BindBackoff::default();
        assert_eq!(backoff.waiting("agent_a", 0), None);
        backoff.failed("agent_a", 0, "down".into());
        assert_eq!(backoff.waiting("agent_a", 1_000), Some("down"));
        assert_eq!(backoff.waiting("agent_a", BIND_RETRY_FIRST_MS), None);
        // Each further failure doubles the wait, up to the cap.
        let mut now = BIND_RETRY_FIRST_MS;
        let mut expected = BIND_RETRY_FIRST_MS;
        for _ in 0..12 {
            backoff.failed("agent_a", now, "down".into());
            expected = (expected * 2).min(BIND_RETRY_MAX_MS);
            assert!(backoff.waiting("agent_a", now + expected - 1).is_some());
            assert_eq!(backoff.waiting("agent_a", now + expected), None);
            now += expected;
        }
        assert_eq!(expected, BIND_RETRY_MAX_MS);
        // Other agents are not held back. Readers that run for as long as the
        // last wait start over; a shorter run doesn't.
        assert_eq!(backoff.waiting("agent_b", now), None);
        backoff.running("agent_a", now + expected - 1);
        backoff.failed("agent_a", now, "down".into());
        assert!(backoff.waiting("agent_a", now + expected - 1).is_some());
        now += expected;
        backoff.running("agent_a", now + expected);
        backoff.failed("agent_a", now, "down".into());
        assert_eq!(backoff.waiting("agent_a", now + BIND_RETRY_FIRST_MS), None);
        // An agent no longer live is forgotten.
        backoff.retain(&HashSet::new());
        assert_eq!(backoff.waiting("agent_a", now), None);
    }
    #[tokio::test]
    async fn a_reader_that_ends_is_logged_and_waits_like_a_failed_bind() {
        let mut consumers = AgentConsumers::default();
        let mut now = 0;
        for delay in [BIND_RETRY_FIRST_MS, 2 * BIND_RETRY_FIRST_MS] {
            // The bind succeeded, and the reader ended at once.
            let reader = tokio::spawn(async { "cursor closed".to_owned() });
            while !reader.is_finished() {
                tokio::task::yield_now().await;
            }
            consumers
                .tasks
                .insert("agent_a".into(), AbortOnDrop(reader));
            consumers.peer_tasks.insert(
                "agent_a".into(),
                AbortOnDrop(tokio::spawn(std::future::pending::<String>())),
            );
            consumers.note_ended_readers("agent_a", now).await;
            assert!(consumers.tasks.is_empty());
            assert!(consumers.peer_tasks.contains_key("agent_a"));
            assert_eq!(
                consumers.bind_retry.waiting("agent_a", now + delay - 1),
                Some("wake reader ended: cursor closed")
            );
            now += delay;
            assert_eq!(consumers.bind_retry.waiting("agent_a", now), None);
        }
        // The line was written once, so a repeat is held back.
        let cause = "agent_a wake cursor closed";
        assert_eq!(
            crate::log_throttle::admit("bus.agent_reader_ended", cause),
            None
        );
        // Without an ended reader nothing waits.
        consumers.note_ended_readers("agent_b", now).await;
        assert_eq!(consumers.bind_retry.waiting("agent_b", now), None);
    }
    #[test]
    fn bus_agent_bind_wire_fixture() {
        let reply: BindReply = decode(vector("bind")).unwrap();
        assert_eq!(reply.durables.len(), 3);
    }
    #[test]
    fn bus_agent_delete_wire_fixture() {
        let reply: DeleteReply = decode(vector("delete")).unwrap();
        assert_eq!(reply.deleted.len(), 3);
    }
    #[test]
    fn bus_agent_list_wire_fixture() {
        let rows: Vec<ListedDurable> = decode(vector("list")).unwrap();
        assert_eq!(rows.len(), 3);
    }
    #[test]
    fn bus_agent_effects_pending_wire_fixture() {
        assert!(can_delete(
            vector("effects-pending"),
            "agent_test",
            "CK_BOX_TEST_EFFECT"
        )
        .unwrap());
        let mut pending = vector("effects-pending");
        pending["in_flight"] = json!(1);
        pending["pending"] = json!(1);
        assert!(!can_delete(pending, "agent_test", "CK_BOX_TEST_EFFECT").unwrap());
        // An unbound durable with nothing pending is still cleaned up.
        let mut unbound = vector("effects-pending");
        unbound["bound"] = json!(false);
        assert!(can_delete(unbound, "agent_test", "CK_BOX_TEST_EFFECT").unwrap());
    }
    #[test]
    fn bus_agent_malformed_census_never_authorizes_deletion() {
        for key in [
            "pending",
            "bound",
            "undelivered",
            "in_flight",
            "agent_id",
            "stream",
            "durable",
        ] {
            let mut value = vector("effects-pending");
            value.as_object_mut().unwrap().remove(key);
            assert!(
                can_delete(value, "agent_test", "CK_BOX_TEST_EFFECT").is_err(),
                "{key}"
            );
        }
        let mut value = vector("effects-pending");
        value["in_flight"] = json!(1);
        assert!(can_delete(value, "agent_test", "CK_BOX_TEST_EFFECT").is_err());
    }

    const WAKE: &str = "CK_BOX_TEST_WAKE";
    const EFFECT: &str = "CK_BOX_TEST_EFFECT";

    /// A ck-bus management surface that answers from a script and records
    /// every call it receives as `method agent_id`.
    #[derive(Default)]
    struct ScriptedBus {
        list: Option<Result<Value, String>>,
        census: HashMap<String, Value>,
        delete: HashMap<String, Result<Value, String>>,
        calls: std::sync::Mutex<Vec<String>>,
    }

    impl ScriptedBus {
        fn calls(&self, method: &str) -> Vec<String> {
            let prefix = format!("{method} ");
            self.calls
                .lock()
                .unwrap()
                .iter()
                .filter_map(|call| call.strip_prefix(&prefix).map(str::to_owned))
                .collect()
        }
    }

    impl DurableAdmin for ScriptedBus {
        fn call(
            &self,
            method: &str,
            params: Value,
        ) -> impl std::future::Future<Output = Result<Value, String>> + Send {
            std::future::ready(self.answer(method, &params))
        }
    }

    impl ScriptedBus {
        fn answer(&self, method: &str, params: &Value) -> Result<Value, String> {
            let agent = params["agent_id"].as_str().unwrap_or_default().to_owned();
            self.calls.lock().unwrap().push(format!("{method} {agent}"));
            let missing = || Err(format!("unscripted {method} {agent}"));
            match method {
                "ckbus.agent_durables_list" => self.list.clone().unwrap_or_else(missing),
                "ckbus.agent_effects_pending" => {
                    self.census.get(&agent).cloned().map_or_else(missing, Ok)
                }
                "ckbus.agent_durable_delete" => {
                    self.delete.get(&agent).cloned().unwrap_or_else(missing)
                }
                _ => missing(),
            }
        }
    }

    fn durable(agent: &str) -> String {
        cortexkit_bus_naming::AccountNames::consumer_name(agent).unwrap()
    }

    fn census(agent: &str, pending: u64) -> Value {
        let mut value = vector("effects-pending");
        value["agent_id"] = json!(agent);
        value["durable"] = json!(durable(agent));
        value["undelivered"] = json!(pending);
        value["pending"] = json!(pending);
        value
    }

    fn deleted(agent: &str) -> Result<Value, String> {
        let mut value = vector("delete");
        value["agent_id"] = json!(agent);
        Ok(value)
    }

    fn listed(agent: &str, durable: &str, pending: u64) -> Value {
        json!({"agent_id":agent,"stream":WAKE,"durable":durable,"pending":pending,
            "filter_subject":format!("ck.box_test.wake.{agent}.fire")})
    }

    #[tokio::test]
    async fn bus_agent_reconcile_isolates_a_bad_list_row_and_failed_deletes() {
        let mut rows = vector("list").as_array().unwrap().clone();
        // A row whose durable does not belong to its agent comes before a
        // healthy one; only the bad row may be dropped.
        rows.insert(0, listed("agent_poison", "c_someone_else", 7));
        rows.push(listed("agent_good", &durable("agent_good"), 3));
        let mut bus = ScriptedBus {
            list: Some(Ok(Value::Array(rows))),
            ..Default::default()
        };
        for agent in ["agent_mismatch", "agent_unreachable", "agent_ok"] {
            bus.census.insert(agent.into(), census(agent, 0));
        }
        bus.delete
            .insert("agent_mismatch".into(), deleted("agent_someone_else"));
        bus.delete
            .insert("agent_unreachable".into(), Err("route timeout".into()));
        bus.delete.insert("agent_ok".into(), deleted("agent_ok"));
        let mut consumers = AgentConsumers::default();

        let pass = consumers
            .reconcile(
                &bus,
                WAKE,
                EFFECT,
                ["agent_mismatch", "agent_unreachable", "agent_ok"],
            )
            .await;

        assert_eq!(
            pass.known,
            Some(HashSet::from([
                "agent_test".to_owned(),
                "agent_good".to_owned()
            ]))
        );
        // The poisoned row's pending count is not trusted into the lag.
        assert_eq!(pass.lag.unwrap()[WAKE], 2 + 3);
        assert!(pass.failures.is_empty(), "{:?}", pass.failures);
        assert_eq!(
            bus.calls("ckbus.agent_durable_delete"),
            ["agent_mismatch", "agent_unreachable", "agent_ok"]
        );
        assert_eq!(consumers.retired, HashSet::from(["agent_ok".to_owned()]));
    }

    #[tokio::test]
    async fn bus_agent_reconcile_still_retires_when_the_list_fails() {
        let mut bus = ScriptedBus {
            list: Some(Err("route timeout".into())),
            ..Default::default()
        };
        bus.census.insert("agent_ok".into(), census("agent_ok", 0));
        bus.delete.insert("agent_ok".into(), deleted("agent_ok"));
        let mut consumers = AgentConsumers::default();

        let pass = consumers.reconcile(&bus, WAKE, EFFECT, ["agent_ok"]).await;

        // Without an inventory, absence proves nothing: running consumers stay.
        assert_eq!(pass.known, None);
        assert_eq!(pass.lag, None);
        assert_eq!(pass.failures.len(), 1);
        assert_eq!(bus.calls("ckbus.agent_durable_delete"), ["agent_ok"]);
    }

    #[tokio::test]
    async fn bus_agent_reconcile_censuses_each_retired_agent_once() {
        let mut bus = ScriptedBus {
            list: Some(Ok(json!([]))),
            ..Default::default()
        };
        bus.census
            .insert("agent_done".into(), census("agent_done", 0));
        bus.delete
            .insert("agent_done".into(), deleted("agent_done"));
        // Effect work still pending keeps an agent under census.
        bus.census
            .insert("agent_busy".into(), census("agent_busy", 1));
        let mut consumers = AgentConsumers::default();

        for _ in 0..3 {
            consumers
                .reconcile(&bus, WAKE, EFFECT, ["agent_done", "agent_busy"])
                .await;
        }

        assert_eq!(
            bus.calls("ckbus.agent_effects_pending"),
            ["agent_done", "agent_busy", "agent_busy", "agent_busy"]
        );
        assert_eq!(bus.calls("ckbus.agent_durable_delete"), ["agent_done"]);

        // Once an agent leaves the terminal set it is forgotten, so it is
        // checked again if it ever ends a second time.
        consumers
            .reconcile(&bus, WAKE, EFFECT, ["agent_busy"])
            .await;
        consumers
            .reconcile(&bus, WAKE, EFFECT, ["agent_done"])
            .await;
        assert_eq!(
            bus.calls("ckbus.agent_durable_delete"),
            ["agent_done", "agent_done"]
        );
    }
}
