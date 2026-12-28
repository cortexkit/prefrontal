//! ck-bus owns agent consumers on all three agent streams. Core reconciles
//! registry identities and binds existing cursors, never creating production
//! consumers with its own credential. Deletion always fails closed on effect
//! census errors; a missing registry identity is not terminal evidence.
use super::{agent_binds::Binds, health, now_ms, AbortOnDrop, BusClient, CredentialRoute};
use crate::manager_runtime::ManagerRuntime;
use cortexkit_bus_nats::NatsStreamCursor;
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
    /// Agents whose PEER durable ck-bus listed. `None` when the listing itself
    /// failed: then a missing agent proves nothing, so running consumers stay.
    known: Option<HashSet<String>>,
    /// Pending messages per stream, summed over the agent rows that passed
    /// the identity check. `None` when the listing failed.
    lag: Option<HashMap<String, u64>>,
    /// Problems that should mark the peer readers unhealthy.
    failures: Vec<String>,
}

/// Read ck-bus's agent durable inventory. A row whose identity disagrees with
/// its agent is dropped on its own: its agent stays unknown, so the bind step
/// rebinds that agent and checks ck-bus's bind reply instead. One bad row never
/// hides the other agents' rows.
async fn list_inventory(
    admin: &impl DurableAdmin,
    peer_stream: &str,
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
        if row.stream == peer_stream {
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
    peer_tasks: HashMap<String, AbortOnDrop<String>>,
    /// Binds under way. The previous peer cursor may still be running.
    binds: Binds<Option<NatsStreamCursor>>,
    /// The hub confirmed these agents no longer need per-agent readers. Keep
    /// this for the connection; an empty inventory agrees with that reply.
    not_required: HashSet<String>,
    /// Served agents whose durables ck-bus no longer listed.
    rebind: HashSet<String>,
    next_reconcile: i64,
    inventory: Option<Inventory>,
    /// Problems of the last inventory, until the next pass reports them.
    inventory_failures: Vec<String>,
    /// Terminal agents whose durables ck-bus has confirmed deleted on this
    /// connection. Later reconciles skip them instead of repeating the effect
    /// census and delete for every agent that ever ended. The set is lost on
    /// reconnect or restart, which costs one more census per terminal agent.
    retired: HashSet<String>,
    /// Agents whose durables last failed to bind or whose reader ended, and
    /// when to try again.
    bind_retry: BindBackoff,
}

/// A reconcile pass under way. It is several calls to ck-bus, more after a
/// reconnect, and nothing else waits for them.
struct Inventory {
    /// Also returns the agents known to be retired.
    pass: AbortOnDrop<(Reconciled, HashSet<String>)>,
    /// Agents that were served when the pass began and weren't bound since. Only
    /// about these can the listing say that a durable is gone: another one may
    /// have been created after ck-bus wrote the listing.
    served: HashSet<String>,
}

/// Wait for the pass under way, or forever without one.
async fn inventory_done(
    inventory: &mut Option<Inventory>,
) -> Result<(Reconciled, HashSet<String>), String> {
    match inventory {
        Some(inventory) => (&mut inventory.pass.0)
            .await
            .map_err(|error| error.to_string()),
        None => std::future::pending().await,
    }
}

/// Per-agent backoff for failed durable binds. The bind step runs every
/// second, and each attempt calls ck-bus and opens a bus consumer, so an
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

/// Ask ck-bus for its durable inventory and retire terminal agents' durables,
/// except those in `retired`, where the ones that ck-bus now confirms are added.
/// Each problem is confined to its own row or agent: a bad list row, a failed
/// census or a failed delete never stops the other agents' cleanup.
async fn reconcile_durables(
    admin: &impl DurableAdmin,
    peer_stream: &str,
    effect_stream: &str,
    terminal: &[String],
    retired: &mut HashSet<String>,
) -> Reconciled {
    let mut failures = Vec::new();
    let (known, lag) = match list_inventory(admin, peer_stream).await {
        Ok((known, lag)) => (Some(known), Some(lag)),
        Err(error) => {
            crate::log_throttle::throttled!(warn, "bus.agent_durable_list", error.to_string(); error, "bus.agent_durable.list_failed");
            failures.push(format!("ckbus durable list: {error}"));
            (None, None)
        }
    };
    for agent in terminal {
        if retired.contains(agent) {
            continue;
        }
        // Terminal store rows authorize lifecycle cleanup; absence never
        // does. Any pending or error reply postpones deletion.
        match retire_agent(admin, agent, effect_stream).await {
            Ok(true) => {
                retired.insert(agent.clone());
            }
            Ok(false) => {}
            Err(error) => {
                crate::log_throttle::throttled!(warn, "bus.agent_durable_delete", format!("{agent} {error}"); agent, error, "bus.agent_durable.delete_deferred")
            }
        }
    }
    // An agent that is no longer terminal (or no longer in the registry)
    // must be checked again if it ever ends.
    retired.retain(|id| terminal.contains(id));
    Reconciled {
        known,
        lag,
        failures,
    }
}

/// A successful bind may explicitly say that per-agent readers are obsolete.
fn validate_bind(reply: &BindReply, id: &str, peer_stream: &str) -> Result<bool, String> {
    let durable =
        cortexkit_bus_naming::AccountNames::consumer_name(id).map_err(|e| e.to_string())?;
    if reply.agent_id != id
        || reply
            .durables
            .iter()
            .any(|row| row.durable != durable || row.filter_subject.is_empty())
    {
        return Err("ckbus bind identity mismatch".into());
    }
    if reply.durables.is_empty() {
        return Ok(false);
    }
    if !reply.durables.iter().any(|row| row.stream == peer_stream) {
        return Err("ckbus bind reply is missing the PEER durable".into());
    }
    Ok(true)
}

async fn bind_readers(
    bus: BusClient,
    route: Option<Arc<CredentialRoute>>,
    id: String,
) -> Result<Option<NatsStreamCursor>, String> {
    let streams = bus.account.streams();
    if let Some(route) = route {
        let reply: BindReply = decode(
            route
                .call("ckbus.agent_durable_bind", json!({"agent_id":id}))
                .await?,
        )?;
        if !validate_bind(&reply, &id, &streams.peer)? {
            return Ok(None);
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
        provision_test_agent(&bus, &id).await?;
    }
    bus.bind(&streams.peer, DurableOwner::Agent(&id))
        .await
        .map(Some)
}

impl AgentConsumers {
    /// Forget the agent's reader if it ended, write down why, and hold back the
    /// next bind like after one that failed.
    async fn note_ended_reader(&mut self, agent: &str, now: i64) {
        if let Some(reason) = end_reason(&mut self.peer_tasks, agent).await {
            let stream = "peer";
            crate::log_throttle::throttled!(warn, "bus.agent_reader_ended", format!("{agent} {stream} {reason}"); agent, stream, reason, "bus.agent_durable.reader_ended");
            self.bind_retry
                .failed(agent, now, format!("{stream} reader ended: {reason}"));
        }
    }

    /// Bring the consumers in line with the registry. The calls to ck-bus and the
    /// binds are only started here; [`Self::settle_next`] takes their results.
    pub(super) async fn refresh(
        &mut self,
        bus: &BusClient,
        manager: &Arc<ManagerRuntime>,
        route: Option<&Arc<CredentialRoute>>,
        health: &health::SharedHealth,
        now: i64,
    ) -> Result<(), String> {
        let reconcile = now >= self.next_reconcile && self.inventory.is_none();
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
        self.peer_tasks.retain(|id, _| live.contains(id));
        self.not_required.retain(|id| live.contains(id));
        self.bind_retry.retain(&live);
        self.rebind.retain(|id| live.contains(id));
        let stopped = self.binds.retain(&live);
        if reconcile {
            self.next_reconcile = now.saturating_add(30_000);
            if let Some(route) = route {
                // ck-bus may still be working on a bind that was stopped just
                // now, so those durables are deleted by the next pass.
                let terminal = agents
                    .iter()
                    .filter(|a| a.terminal.is_some() && !stopped.contains(&a.agent_id))
                    .map(|a| a.agent_id.clone())
                    .collect::<Vec<_>>();
                let served = live
                    .iter()
                    .filter(|id| self.in_inventory(id))
                    .cloned()
                    .collect();
                let route = Arc::clone(route);
                let streams = bus.account.streams();
                let (peer, effect) = (streams.peer.clone(), streams.effect.clone());
                let mut retired = std::mem::take(&mut self.retired);
                let pass = AbortOnDrop(tokio::spawn(async move {
                    let pass =
                        reconcile_durables(&*route, &peer, &effect, &terminal, &mut retired).await;
                    (pass, retired)
                }));
                self.inventory = Some(Inventory { pass, served });
            }
        }
        let mut failures = std::mem::take(&mut self.inventory_failures);
        for agent in agents.iter().filter(|a| a.terminal.is_none()) {
            let id = &agent.agent_id;
            if let Err(error) = super::tokens::validate_agent(id) {
                failures.push(error);
                continue;
            }
            self.note_ended_reader(id, now).await;
            let served = self.ready(id);
            if served {
                self.bind_retry.running(id, now);
            }
            if served || self.binds.contains(id) {
                continue;
            }
            if let Some(error) = self.bind_retry.waiting(id, now) {
                failures.push(format!("{id}: {error}"));
                continue;
            }
            self.rebind.remove(id);
            self.binds
                .start(id, bind_readers(bus.clone(), route.cloned(), id.clone()));
        }
        if !failures.is_empty() {
            health
                .lock()
                .unwrap()
                .peer_readers_down(now, failures.join("; "));
        } else if live.iter().all(|id| self.serves(id)) {
            // Until the first binds have ended, the state of before stays.
            health.lock().unwrap().peer_readers_up();
        }
        Ok(())
    }

    /// Whether the agent has its reader or the hub says it needs none.
    fn serves(&self, id: &str) -> bool {
        self.peer_tasks.contains_key(id) || self.not_required.contains(id)
    }

    fn ready(&self, id: &str) -> bool {
        self.serves(id) && !self.rebind.contains(id)
    }

    fn in_inventory(&self, id: &str) -> bool {
        self.peer_tasks.contains_key(id) && !self.binds.contains(id)
    }

    /// Take the next result of what [`Self::refresh`] started. Waits forever
    /// while nothing is under way. Dropping the future loses no result.
    pub(super) async fn settle_next(
        &mut self,
        bus: &BusClient,
        manager: &Arc<ManagerRuntime>,
        health: &health::SharedHealth,
    ) {
        tokio::select! {
            (id, bound) = self.binds.next() => match bound {
                Ok(Some(peer)) => self.install(bus, manager, id, peer),
                Ok(None) => self.confirm_no_reader(id),
                Err(error) => self.bind_retry.failed(&id, now_ms(), error),
            },
            done = inventory_done(&mut self.inventory) => {
                let served = self.inventory.take().map(|inventory| inventory.served);
                let (pass, retired) = match done {
                    Ok(done) => done,
                    Err(error) => {
                        self.inventory_failures.push(format!("ckbus durable list: {error}"));
                        return;
                    }
                };
                self.retired = retired;
                self.inventory_failures = pass.failures;
                if let Some(lag) = pass.lag {
                    health.lock().unwrap().consumer_lag = lag;
                }
                if let Some(known) = pass.known {
                    let missing = served.into_iter().flatten().filter(|id| !known.contains(id));
                    self.rebind.extend(missing);
                }
            }
        }
    }

    fn confirm_no_reader(&mut self, id: String) {
        if let Some(inventory) = &mut self.inventory {
            inventory.served.remove(&id);
        }
        self.peer_tasks.remove(&id);
        self.rebind.remove(&id);
        self.bind_retry.0.remove(&id);
        self.not_required.insert(id);
    }

    /// Start the agent's PEER reader, replacing the previous one.
    fn install(
        &mut self,
        bus: &BusClient,
        manager: &Arc<ManagerRuntime>,
        id: String,
        peer: NatsStreamCursor,
    ) {
        if let Some(inventory) = &mut self.inventory {
            inventory.served.remove(&id);
        }
        self.peer_tasks.insert(
            id.clone(),
            AbortOnDrop(tokio::spawn(super::peer_consumer::run(
                manager.clone(),
                id,
                bus.account.clone(),
                peer,
            ))),
        );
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
                .peer_tasks
                .insert("agent_a".into(), AbortOnDrop(reader));
            consumers.note_ended_reader("agent_a", now).await;
            assert!(consumers.peer_tasks.is_empty());
            assert_eq!(
                consumers.bind_retry.waiting("agent_a", now + delay - 1),
                Some("peer reader ended: cursor closed")
            );
            now += delay;
            assert_eq!(consumers.bind_retry.waiting("agent_a", now), None);
        }
        // The line was written once, so a repeat is held back.
        let cause = "agent_a peer cursor closed";
        assert_eq!(
            crate::log_throttle::admit("bus.agent_reader_ended", cause),
            None
        );
        // Without an ended reader nothing waits.
        consumers.note_ended_reader("agent_b", now).await;
        assert_eq!(consumers.bind_retry.waiting("agent_b", now), None);
    }
    #[test]
    fn bus_agent_bind_wire_fixture() {
        let reply: BindReply = decode(vector("bind")).unwrap();
        assert!(validate_bind(&reply, "agent_test", PEER).unwrap());
        let mut reply = reply;
        reply.durables.retain(|row| row.stream == PEER);
        assert!(validate_bind(&reply, "agent_test", PEER).unwrap());
        assert!(validate_bind(&reply, "someone_else", PEER).is_err());
        assert!(validate_bind(&reply, "agent_test", EFFECT).is_err());
    }

    #[tokio::test]
    async fn bus_agent_empty_bind_needs_no_reader_or_rebind() {
        let id = "agent_test";
        let reply = decode(json!({"agent_id":id,"durables":[]})).unwrap();
        assert!(!validate_bind(&reply, id, PEER).unwrap());
        assert!(validate_bind(&reply, "someone_else", PEER).is_err());

        let mut consumers = AgentConsumers::default();
        consumers.rebind.insert(id.into());
        consumers.bind_retry.failed(id, 1, "old failure".into());
        consumers.confirm_no_reader(id.into());
        assert!(consumers.peer_tasks.is_empty());
        assert!(consumers.serves(id), "health does not require a reader");
        assert!(consumers.ready(id), "refresh must not request another bind");
        assert_eq!(consumers.bind_retry.waiting(id, 2), None);

        let mut bus = ScriptedBus {
            list: Some(Ok(json!([]))),
            ..Default::default()
        };
        bus.census
            .insert("agent_retired".into(), census("agent_retired", 0));
        bus.delete.insert(
            "agent_retired".into(),
            Ok(json!({"agent_id":"agent_retired","deleted":[],"purged":{}})),
        );
        let pass = reconcile(&bus, &["agent_retired"], &mut consumers.retired).await;
        assert_eq!(pass.known, Some(HashSet::new()));
        assert!(pass.failures.is_empty());
        assert!(
            !consumers.in_inventory(id),
            "empty inventory must not rebind the agent"
        );
        assert!(consumers.retired.contains("agent_retired"));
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

    const PEER: &str = "CK_BOX_TEST_PEER";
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

    async fn reconcile(
        bus: &ScriptedBus,
        terminal: &[&str],
        retired: &mut HashSet<String>,
    ) -> Reconciled {
        let terminal: Vec<_> = terminal.iter().map(|id| (*id).to_owned()).collect();
        reconcile_durables(bus, PEER, EFFECT, &terminal, retired).await
    }

    fn listed(agent: &str, durable: &str, pending: u64) -> Value {
        json!({"agent_id":agent,"stream":PEER,"durable":durable,"pending":pending,
            "filter_subject":format!("ck.box_test.peer.{agent}.>")})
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
        let mut retired = HashSet::new();

        let pass = reconcile(
            &bus,
            &["agent_mismatch", "agent_unreachable", "agent_ok"],
            &mut retired,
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
        assert_eq!(pass.lag.unwrap()[PEER], 3);
        assert!(pass.failures.is_empty(), "{:?}", pass.failures);
        assert_eq!(
            bus.calls("ckbus.agent_durable_delete"),
            ["agent_mismatch", "agent_unreachable", "agent_ok"]
        );
        assert_eq!(retired, HashSet::from(["agent_ok".to_owned()]));
    }

    #[tokio::test]
    async fn bus_agent_reconcile_still_retires_when_the_list_fails() {
        let mut bus = ScriptedBus {
            list: Some(Err("route timeout".into())),
            ..Default::default()
        };
        bus.census.insert("agent_ok".into(), census("agent_ok", 0));
        bus.delete.insert("agent_ok".into(), deleted("agent_ok"));

        let pass = reconcile(&bus, &["agent_ok"], &mut HashSet::new()).await;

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
        let mut retired = HashSet::new();

        for _ in 0..3 {
            reconcile(&bus, &["agent_done", "agent_busy"], &mut retired).await;
        }

        assert_eq!(
            bus.calls("ckbus.agent_effects_pending"),
            ["agent_done", "agent_busy", "agent_busy", "agent_busy"]
        );
        assert_eq!(bus.calls("ckbus.agent_durable_delete"), ["agent_done"]);

        // Once an agent leaves the terminal set it is forgotten, so it is
        // checked again if it ever ends a second time.
        reconcile(&bus, &["agent_busy"], &mut retired).await;
        reconcile(&bus, &["agent_done"], &mut retired).await;
        assert_eq!(
            bus.calls("ckbus.agent_durable_delete"),
            ["agent_done", "agent_done"]
        );
    }
}
