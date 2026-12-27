//! Basal's flow-instance lifecycle events reach core through core's EVENT
//! durable (`m_prefrontal`). Its filter names Basal's five exact
//! `flow_instance_{created,extended,rescheduled,ended,expired}` subjects alongside
//! Broca's events; the bus refuses core a plain subscription to them.
//!
//! Broca's run events share that durable's consumer loop, and short calls wait
//! on them, so the loop does no template work: it validates a lifecycle
//! notice, queues it for the template task and acknowledges it. The template
//! task ([`TemplateTracker::run`]) applies queued notices one at a time, in
//! arrival order, fetching each body from basal.
//!
//! A reconcile against basal's live-instance snapshot runs at start, every 60
//! seconds, and early when a notice's body cannot be fetched. It is the
//! authority for template state: it rebuilds core's retained watches from that
//! snapshot, not from the bus's retained history.
use std::collections::{BTreeSet, HashSet};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex,
};
use std::time::Duration;

use cortexkit_bus_naming::AccountNames;
use cortexkit_bus_trait::{BusError, Message, StreamCursor, StreamDelivery};
use prefrontal_core_store::{
    flow_templates::{InstanceEvent, InstanceRecord, InstanceSnapshot},
    AlfonsoCoreStore,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::mpsc;

use crate::basal_core_client::{BasalCoreClient, BasalCoreError};
use crate::bus::event_readers::DeliveryFailures;
use crate::bus::module_events::{self, BodyFetcher, Notice};

#[derive(Debug, Clone, Default, Serialize, PartialEq)]
pub struct LiveReply {
    pub instances: Vec<InstanceRecord>,
    #[serde(skip)]
    unreadable: Vec<(Option<String>, String)>,
}

impl<'de> Deserialize<'de> for LiveReply {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        struct WireReply {
            instances: Vec<Value>,
        }

        let mut reply = Self::default();
        for row in WireReply::deserialize(deserializer)?.instances {
            let flow_id = row["flow_id"]
                .as_str()
                .filter(|id| !id.is_empty())
                .map(str::to_owned);
            match serde_json::from_value::<InstanceRecord>(row) {
                Ok(record) if record.is_valid() => reply.instances.push(record),
                outcome => {
                    let error = match outcome {
                        Ok(_) => "invalid instance fields".into(),
                        Err(error) => error.to_string(),
                    };
                    reply.unreadable.push((flow_id, error));
                }
            }
        }
        Ok(reply)
    }
}

pub const EVENTS: [InstanceEvent; 5] = [
    InstanceEvent::Created,
    InstanceEvent::Extended,
    InstanceEvent::Rescheduled,
    InstanceEvent::Ended,
    InstanceEvent::Expired,
];

/// How many validated lifecycle notices may wait for the template task. Past
/// that, the durable's consumer loop hands further notices back to the bus
/// for redelivery.
const QUEUE_CAPACITY: usize = 256;
/// How soon a notice refused by a full queue is redelivered.
const QUEUE_FULL_RETRY: Duration = Duration::from_secs(1);
const RECONCILE_INTERVAL: Duration = Duration::from_secs(60);
/// How long a reconcile waits for basal's live-instance snapshot. The
/// template task also applies queued notices, so a snapshot that never
/// answers must not stop it; a late one counts as unserved.
const SNAPSHOT_TIMEOUT: Duration = Duration::from_secs(30);

pub struct TemplateTracker {
    store: Arc<AlfonsoCoreStore>,
    client: Arc<BasalCoreClient>,
    unavailable_logged: AtomicBool,
    template_read_errors_logged: Mutex<BTreeSet<String>>,
    unreadable_logged: Mutex<HashSet<Option<String>>>,
    presence: Option<Arc<crate::flow_presence::FlowPresence>>,
    /// Notices validated by the durable's consumer loop, waiting for the
    /// template task.
    queue: mpsc::Sender<InstanceNotice>,
    /// The template task's end of `queue`. A task restarted with the bus
    /// connection takes it over, so queued notices survive the restart.
    queued: tokio::sync::Mutex<mpsc::Receiver<InstanceNotice>>,
    delivery_failures: DeliveryFailures,
}

/// Only a successful snapshot may infer that absent instances have ended.
/// Transport failures and basal releases that do not serve flow.instance.live
/// leave the durable rows intact, rather than treating an outage as an empty list.
pub fn finish_reconciliation(
    store: &AlfonsoCoreStore,
    snapshot: Result<LiveReply, BasalCoreError>,
    buffered: Vec<(InstanceEvent, InstanceRecord)>,
    now: i64,
) -> Result<(), String> {
    let snapshot = snapshot.ok();
    let mut unreadable_ids = Vec::new();
    let mut has_unidentified_row = false;
    if let Some(reply) = &snapshot {
        for (flow_id, _) in &reply.unreadable {
            if let Some(id) = flow_id {
                unreadable_ids.push(id.clone());
            } else {
                has_unidentified_row = true;
            }
        }
    }
    store
        .flow_template_reconcile_snapshot(
            snapshot.as_ref().map(|s| InstanceSnapshot {
                instances: &s.instances,
                unreadable_ids: &unreadable_ids,
                has_unidentified_row,
            }),
            &buffered,
            now,
        )
        .map_err(|e| e.to_string())
}

#[derive(Debug, Clone)]
struct InstanceNotice {
    notice: Notice,
    event: InstanceEvent,
    flow_id: String,
    agent_id: String,
    seq: i64,
}

/// The lifecycle event a delivery's subject names, if it is one of Basal's
/// five, either broadcast or addressed to core.
pub fn lifecycle_event(subject: &str, account: &AccountNames) -> Option<InstanceEvent> {
    let subject = account.parse_event_subject(subject).ok()?;
    if subject.module != crate::flow_relay::BASAL_MODULE_ID
        || subject.version != 1
        || subject
            .reader
            .as_deref()
            .is_some_and(|reader| !prefrontal_core::is_self(&reader))
    {
        return None;
    }
    EVENTS
        .into_iter()
        .find(|event| subject.event == event.name())
}

/// The bus backend has already taken the message id (`Nats-Msg-Id`) and the
/// content digest (`Ck-Content-Digest`) out of the headers; the remaining
/// headers carry the instance identity.
fn decode(message: &Message, event: InstanceEvent) -> Result<InstanceNotice, String> {
    let header = |name: &str| {
        message
            .headers
            .get(name)
            .map(String::as_str)
            .filter(|value| !value.is_empty())
            .ok_or_else(|| format!("template lifecycle notice requires a non-empty {name} header"))
    };
    let flow_id = header("flow_id")?.to_owned();
    let agent_id = header("agent")?.to_owned();
    let seq = header("seq")?
        .parse::<i64>()
        .ok()
        .filter(|seq| *seq >= 0)
        .ok_or("template lifecycle notice has invalid seq")?;
    if message.id != format!("{flow_id}:{seq}") {
        return Err("template lifecycle message id does not match flow_id:seq".into());
    }
    let mut headers = async_nats::HeaderMap::new();
    for (name, value) in &message.headers {
        headers.insert(name.as_str(), value.as_str());
    }
    Ok(InstanceNotice {
        notice: Notice {
            module_id: crate::flow_relay::BASAL_MODULE_ID.into(),
            event_name: event.name().into(),
            version: 1,
            event_key: message.id.clone(),
            digest: message.digest.to_string(),
            headers,
        },
        event,
        flow_id,
        agent_id,
        seq,
    })
}

fn notice_is_stale(store: &AlfonsoCoreStore, notice: &InstanceNotice) -> Result<bool, String> {
    let applied = store
        .flow_template_instance(&notice.flow_id)
        .map_err(|e| e.to_string())?
        .map(|row| row.record.seq);
    Ok(applied.is_some_and(|seq| notice.seq <= seq))
}

/// Fetch only after checking the notice's sequence. A stale redelivery must
/// not require a body that the publisher may have already retired.
async fn fetch_instance(
    store: &AlfonsoCoreStore,
    fetcher: &dyn BodyFetcher,
    notice: &InstanceNotice,
) -> Result<Option<InstanceRecord>, module_events::ReadError> {
    if notice_is_stale(store, notice).map_err(module_events::ReadError::Content)? {
        return Ok(None);
    }
    let reply = module_events::fetch_verified(fetcher, &notice.notice).await?;
    let record: InstanceRecord = serde_json::from_str(&reply.body)
        .map_err(|e| module_events::ReadError::Content(e.to_string()))?;
    if record.flow_id != notice.flow_id
        || record.agent_id != notice.agent_id
        || record.seq != notice.seq
    {
        return Err(module_events::ReadError::Content(
            "template event body does not match notice headers".into(),
        ));
    }
    Ok(Some(record))
}

#[derive(Debug, PartialEq, Eq)]
enum NoticeOutcome {
    /// Already reflected, or refused by its publisher: acknowledge.
    Dropped,
    /// Applied to the store: acknowledge.
    Applied,
    /// Not applied yet: try again after a backoff.
    Retry,
    /// Not applied, and the fetch budget is spent: give the notice up and
    /// rebuild from basal's snapshot instead.
    Reconcile,
}

/// `attempt` counts this notice's tries, from 1; at
/// [`module_events::FETCH_ATTEMPT_LIMIT`] a failure gives the notice up.
async fn consume_notice(
    store: &AlfonsoCoreStore,
    fetcher: &dyn BodyFetcher,
    notice: &InstanceNotice,
    attempt: u64,
    now: i64,
) -> NoticeOutcome {
    let started = std::time::Instant::now();
    let failed = |error: &str| {
        tracing::warn!(%error, event_key=%notice.notice.event_key, attempt, "flow.template.event_retry");
        if attempt >= module_events::FETCH_ATTEMPT_LIMIT {
            NoticeOutcome::Reconcile
        } else {
            NoticeOutcome::Retry
        }
    };
    match fetch_instance(store, fetcher, notice).await {
        Ok(None) => NoticeOutcome::Dropped,
        Ok(Some(record)) => {
            let elapsed = started.elapsed().as_millis().min(i64::MAX as u128) as i64;
            match store.flow_template_apply_event(
                notice.event,
                &record,
                now.saturating_add(elapsed),
            ) {
                Ok(true) => NoticeOutcome::Applied,
                Ok(false) => NoticeOutcome::Dropped,
                Err(error) => failed(&error.to_string()),
            }
        }
        Err(error) if error.is_name_mismatch() => {
            tracing::warn!(%error, event_key=%notice.notice.event_key, "flow.template.event_name_mismatch");
            NoticeOutcome::Dropped
        }
        Err(error) => failed(&error.to_string()),
    }
}

impl TemplateTracker {
    pub fn basal_client(&self) -> &Arc<BasalCoreClient> {
        &self.client
    }

    pub async fn template_choices(
        &self,
    ) -> Result<crate::basal_core_client::TemplateChoices, crate::basal_core_client::BasalCoreError>
    {
        let reply = self.client.templates().await;
        if let Err(error) = &reply {
            let first = self
                .template_read_errors_logged
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .insert(error.to_string());
            if first {
                // BasalCoreError also displays the code on a refusal.
                tracing::warn!(%error, "flow.templates unavailable");
            }
        }
        reply
    }

    pub fn new(store: Arc<AlfonsoCoreStore>, client: Arc<BasalCoreClient>) -> Arc<Self> {
        Self::with_queue_capacity(store, client, QUEUE_CAPACITY)
    }

    pub fn with_queue_capacity(
        store: Arc<AlfonsoCoreStore>,
        client: Arc<BasalCoreClient>,
        capacity: usize,
    ) -> Arc<Self> {
        let (queue, queued) = mpsc::channel(capacity);
        Arc::new(Self {
            store,
            client,
            unavailable_logged: AtomicBool::new(false),
            template_read_errors_logged: Mutex::default(),
            unreadable_logged: Mutex::default(),
            presence: None,
            queue,
            queued: tokio::sync::Mutex::new(queued),
            delivery_failures: DeliveryFailures::default(),
        })
    }

    pub fn with_presence(
        mut self: Arc<Self>,
        presence: Arc<crate::flow_presence::FlowPresence>,
    ) -> Arc<Self> {
        Arc::get_mut(&mut self)
            .expect("tracker must not yet be shared")
            .presence = Some(presence);
        self
    }

    /// Settle one delivery from core's EVENT durable whose subject is one of
    /// Basal's lifecycle events, without waiting on basal: the durable's
    /// consumer loop also carries Broca's run events. A valid notice is queued
    /// for the template task and acknowledged. A malformed one is acknowledged
    /// with a logged reason, since redelivering it can never make it valid.
    /// A notice the full queue refuses is redelivered shortly.
    pub async fn consume_delivery<C: StreamCursor>(
        &self,
        cursor: &mut C,
        delivery: &StreamDelivery,
        event: InstanceEvent,
    ) -> Result<(), BusError> {
        let notice = match decode(&delivery.message, event) {
            Ok(notice) => notice,
            Err(error) => {
                tracing::warn!(%error, subject=%delivery.message.subject, event_key=%delivery.message.id, "flow.template.notice_invalid");
                return cursor.ack().await;
            }
        };
        match self.queue.try_send(notice) {
            Ok(()) => {
                // Acknowledged before the template task applies it. That is
                // safe because basal's snapshot, not the bus, is the authority
                // for template state: a notice lost after this ack (core stops
                // first, or its body cannot be fetched) is restored by the
                // reconcile that always runs when the template task starts, by
                // the early reconcile on give-up, or by the 60-second one.
                cursor.ack().await
            }
            Err(mpsc::error::TrySendError::Full(_) | mpsc::error::TrySendError::Closed(_)) => {
                self.delivery_failures
                    .retry_or_term(
                        cursor,
                        delivery,
                        "flow_template",
                        QUEUE_FULL_RETRY,
                        "template notice queue unavailable",
                    )
                    .await
            }
        }
    }

    /// The template task: reconcile at start and every 60 seconds, and apply
    /// queued lifecycle notices one at a time, in arrival order.
    pub async fn run(&self) -> Result<(), String> {
        let mut queued = self.queued.lock().await;
        let mut presence = self.check_presence().await;
        let mut reconcile_failed = false;
        if !presence.absent {
            self.reconcile(&mut reconcile_failed).await;
        }
        let mut slow = tokio::time::interval(RECONCILE_INTERVAL);
        slow.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        slow.tick().await;
        loop {
            tokio::select! {
                _ = slow.tick(), if !presence.absent || !presence.watch_open => {
                    presence = self.check_presence().await;
                    if !presence.absent { self.reconcile(&mut reconcile_failed).await; }
                },
                _ = async {
                    match presence.changes.as_mut() {
                        Some(changes) => { let _ = changes.changed().await; },
                        None => std::future::pending().await,
                    }
                } => {
                    let next = self.check_presence().await;
                    let reconcile = next.template_route_changed_from(&presence);
                    presence = next;
                    if reconcile { self.reconcile(&mut reconcile_failed).await; }
                },
                notice = queued.recv() => {
                    let notice = notice.ok_or_else(|| "template notice queue closed".to_owned())?;
                    if !presence.absent { self.apply_queued(&notice, &mut reconcile_failed).await; }
                }
            }
        }
    }

    async fn check_presence(&self) -> crate::flow_presence::Presence {
        match &self.presence {
            Some(presence) => presence.check().await,
            None => crate::flow_presence::Presence {
                absent: false,
                changes: None,
                watch_open: false,
                template_providers: None,
                connection_epoch: None,
            },
        }
    }

    /// Apply one notice, retrying its body fetch with a backoff. Reconciles
    /// run on this same task, never while a notice is being applied, so a
    /// reconcile cannot mark an instance ended merely because basal's
    /// live-instance snapshot was taken before that instance was created.
    async fn apply_queued(&self, notice: &InstanceNotice, reconcile_failed: &mut bool) {
        let mut attempt = 1;
        loop {
            let now = crate::bus::time::now_ms();
            match consume_notice(&self.store, self.client.as_ref(), notice, attempt, now).await {
                NoticeOutcome::Applied | NoticeOutcome::Dropped => return,
                NoticeOutcome::Retry => {
                    tokio::time::sleep(module_events::retry_delay(attempt)).await;
                    attempt += 1;
                }
                NoticeOutcome::Reconcile => {
                    tracing::warn!(event_key=%notice.notice.event_key, attempt, "flow.template.event_given_up; reconciling from basal's snapshot");
                    self.reconcile(reconcile_failed).await;
                    return;
                }
            }
        }
    }

    async fn reconcile(&self, failed: &mut bool) {
        if self.check_presence().await.absent {
            return;
        }
        // A timed-out snapshot is handled like an unserved one: rows are kept
        // and the next tick asks again.
        let reply = tokio::time::timeout(SNAPSHOT_TIMEOUT, self.client.instance_live())
            .await
            .unwrap_or_else(|_| {
                Err(BasalCoreError::RouteLost(format!(
                    "flow.instance.live did not answer within {}s",
                    SNAPSHOT_TIMEOUT.as_secs()
                )))
            });
        if let Err(error) = &reply {
            if !self.unavailable_logged.swap(true, Ordering::Relaxed) {
                tracing::warn!(%error, "flow.instance.live unavailable; retaining rows and retrying on the slow tick");
            }
        }
        if let Ok(reply) = &reply {
            let mut logged = self
                .unreadable_logged
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            for (flow_id, error) in &reply.unreadable {
                if logged.insert(flow_id.clone()) {
                    tracing::warn!(flow_id = flow_id.as_deref().unwrap_or("<unknown>"), %error,
                        "flow.instance.live ignored an unreadable row");
                }
            }
        }
        // Read the clock after the snapshot arrived, so local expiry is not
        // derived from the time it was requested.
        match finish_reconciliation(&self.store, reply, Vec::new(), crate::bus::time::now_ms()) {
            Ok(()) => *failed = false,
            Err(error) => {
                if !*failed {
                    tracing::warn!(%error, "flow.template.reconcile_failed; retrying on the slow tick");
                }
                *failed = true;
            }
        }
    }
}

#[cfg(test)]
mod tests;
