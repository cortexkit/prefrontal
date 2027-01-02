//! Follow which computer Entorhinal says hosts each head and retire stale local residences.

use cortexkit_agent_identity::{
    AgentWhereEntry, AgentWhereManyParams, AgentWhereParams, AgentWhereReply, Outcome, Presence,
    Request, WhereStatus,
};
use prefrontal_core_store::{
    agent_registry::LocalMachineIdSource,
    entorhinal_residence::{
        EntorhinalResidence, RemoteHeadEnd, RemoteHeadRetirement, WaitingModule,
        WaitingModuleDetail,
    },
    restored::RestoreStep,
    room_hub::HubWakeResidence,
    AlfonsoCoreStore,
};
use serde::{Deserialize, Deserializer};
use serde_json::{json, Map, Value};
use std::{
    collections::{HashMap, HashSet},
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};
use subc_client_rs::SubscribeOptions;
use subc_protocol::{BindIdentity, RouteTarget};
use tokio::{sync::Notify, time::Instant};

use crate::entorhinal_session_service::{
    call_error_variant, end_session, is_archived, EndOutcome, EndSession, SessionService, WHERE,
    WHERE_MANY as MANY,
};

const BATCH_SIZE: usize = 64;
const SETTLING: Duration = Duration::from_secs(300);

#[derive(Deserialize)]
struct WhereEntry {
    #[serde(flatten)]
    entry: AgentWhereEntry,
    holder_box: Option<String>,
    #[serde(default, deserialize_with = "decode_waiting_modules")]
    waiting_modules: Vec<WaitingModule>,
}

#[derive(Deserialize)]
struct WaitingModuleEntry {
    module: String,
    since_ms: i64,
    reason: String,
    #[serde(default, deserialize_with = "present_waiting_detail")]
    detail: Option<WaitingModuleDetail>,
}

fn present_waiting_detail<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<WaitingModuleDetail>, D::Error> {
    let detail = Map::deserialize(deserializer)?;
    serde_json::from_value(Value::Object(detail))
        .map(Some)
        .map_err(serde::de::Error::custom)
}

fn decode_waiting_modules<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Vec<WaitingModule>, D::Error> {
    let entries = Vec::<Value>::deserialize(deserializer)?;
    // A malformed waiting entry must not hide valid entries or agents' locations.
    Ok(entries
        .into_iter()
        .enumerate()
        .filter_map(|(index, entry)| match Map::deserialize(entry).and_then(|object| {
            serde_json::from_value::<WaitingModuleEntry>(Value::Object(object))
        }) {
            Ok(entry) => Some(WaitingModule {
                module: entry.module,
                since_ms: entry.since_ms,
                reason: entry.reason,
                detail: entry.detail,
            }),
            Err(error) => {
                tracing::warn!(index, %error, "ignoring malformed Entorhinal waiting module entry");
                None
            }
        })
        .collect())
}

#[derive(Deserialize)]
struct WhereManyReply {
    agents: Vec<WhereEntry>,
}

enum WhereManyError {
    Refusal {
        gone: bool,
        deleted: bool,
        error: String,
    },
    Other(String),
}

impl WhereManyError {
    fn refused(variant: &str, code: &str, message: &str, detail: Option<&Value>) -> Self {
        let error = format!("{variant}: {code}: {message}");
        let gone = code == "gone";
        Self::Refusal {
            gone,
            deleted: gone && detail.and_then(|detail| detail["reason"].as_str()) == Some("deleted"),
            error,
        }
    }
}

async fn read_where_many(
    service: &dyn SessionService,
    batch: &[String],
) -> Result<(Vec<WhereEntry>, Vec<String>), WhereManyError> {
    let request = Request::new(MANY, AgentWhereManyParams::new(batch.to_vec()));
    let bytes = service
        .call(
            &request.method,
            serde_json::to_value(request.params)
                .map_err(|e| WhereManyError::Other(e.to_string()))?,
        )
        .await
        .map_err(|e| {
            if matches!(
                e.code.as_str(),
                "transport_failure" | "entorhinal_unavailable" | "timeout"
            ) {
                WhereManyError::Other(format!("SessionService::call: {}: {}", e.code, e.message))
            } else {
                WhereManyError::refused(
                    "SessionService::call",
                    &e.code,
                    &e.message,
                    e.detail.as_ref(),
                )
            }
        })?;
    let entries = match serde_json::from_slice::<Outcome<WhereManyReply>>(&bytes)
        .map_err(|e| WhereManyError::Other(e.to_string()))?
    {
        Outcome::Success(reply) => reply.result.agents,
        Outcome::Refusal(error) => {
            return Err(WhereManyError::refused(
                "Outcome::Refusal",
                &String::from(error.code),
                &error.message,
                error.detail.as_ref(),
            ));
        }
        _ => return Err(WhereManyError::Other("unknown whereabouts outcome".into())),
    };
    let mut returned = HashSet::new();
    for entry in &entries {
        if !batch.contains(&entry.entry.agent_id) || !returned.insert(entry.entry.agent_id.as_str())
        {
            return Err(WhereManyError::Other(
                "where_many returned a duplicate or unrequested agent".into(),
            ));
        }
    }
    let omitted = batch
        .iter()
        .filter(|agent| !returned.contains(agent.as_str()))
        .cloned()
        .collect();
    Ok((entries, omitted))
}

#[derive(Default)]
struct WhereBatch {
    entries: Vec<WhereEntry>,
    gone: HashMap<String, String>,
    refused: Vec<(String, String)>,
}

async fn read_locations(
    store: &AlfonsoCoreStore,
    service: &dyn SessionService,
    agents: &[String],
) -> Result<(WhereBatch, bool), String> {
    let memberships = store
        .hub_room_wake_memberships(agents)
        .map_err(|e| e.to_string())?;
    let mut result = WhereBatch::default();
    let mut cleared = false;
    for batch in agents.chunks(BATCH_SIZE) {
        let mut pending = vec![batch];
        while let Some(batch) = pending.pop() {
            match read_where_many(service, batch).await {
                Ok((entries, omitted)) => {
                    store.hub_room_note_wake_deletions(
                        &memberships,
                        entries.iter().map(|entry| entry.entry.agent_id.as_str()),
                        std::iter::empty(),
                    );
                    cleared |= store
                        .clear_entorhinal_residence_claims(omitted.iter().map(String::as_str))
                        .map_err(|e| e.to_string())?;
                    result.entries.extend(entries);
                }
                Err(WhereManyError::Refusal {
                    deleted: true,
                    error,
                    ..
                }) if batch.len() == 1 => {
                    let agent = batch[0].as_str();
                    cleared |= store
                        .record_confirmed_residence_deletion(agent, crate::clock::now_ms())
                        .map_err(|e| e.to_string())?;
                    store.hub_room_note_wake_deletions(
                        &memberships,
                        std::iter::empty(),
                        std::iter::once(agent),
                    );
                    result.gone.insert(batch[0].clone(), error);
                }
                Err(WhereManyError::Refusal { error, .. }) if batch.len() == 1 => {
                    result.refused.push((batch[0].clone(), error));
                }
                Err(WhereManyError::Refusal { gone: true, .. }) => {
                    // This refusal can come from one retired agent. Visit each
                    // half once: at most 2n−1 requests for n agents.
                    let (left, right) = batch.split_at(batch.len() / 2);
                    pending.extend([right, left]);
                }
                Err(WhereManyError::Refusal { error, .. } | WhereManyError::Other(error)) => {
                    return Err(error)
                }
            }
        }
    }
    Ok((result, cleared))
}

pub(crate) async fn room_wake_readings(
    store: &AlfonsoCoreStore,
    service: &dyn SessionService,
    batch: &[String],
) -> Result<Vec<(String, HubWakeResidence)>, String> {
    let (
        WhereBatch {
            entries,
            gone,
            refused,
            ..
        },
        _,
    ) = read_locations(store, service, batch).await?;
    let mut readings = entries
        .into_iter()
        .map(|entry| {
            let view = entry.entry.whereabouts;
            let reading = if !view.known || view.stale {
                HubWakeResidence::Unknown
            } else if (matches!(view.status, WhereStatus::Unclaimed)
                || (view.epoch > 0 && is_archived(&view.status)))
                && view.holder.is_none()
                && entry.holder_box.is_none()
            {
                HubWakeResidence::Unclaimed
            } else if matches!(
                view.status,
                WhereStatus::HeldHere | WhereStatus::HeldElsewhere
            ) && view.epoch > 0
            {
                match entry.holder_box.filter(|box_id| {
                    prefrontal_core_store::fed_handoff::valid_box(&box_id.to_ascii_lowercase())
                }) {
                    Some(holder_box) => HubWakeResidence::Held {
                        holder_box,
                        generation: view.epoch,
                    },
                    None => HubWakeResidence::Unknown,
                }
            } else {
                HubWakeResidence::Unknown
            };
            (entry.entry.agent_id, reading)
        })
        .collect::<HashMap<_, _>>();
    for (agent, error) in gone {
        tracing::debug!(agent_id=%agent, %error, "Entorhinal reports this room member is gone");
        readings.insert(agent, HubWakeResidence::Gone);
    }
    for (agent, error) in refused {
        tracing::debug!(agent_id=%agent, %error, "Entorhinal refused this room member's location");
    }
    Ok(batch
        .iter()
        .map(|agent| {
            (
                agent.clone(),
                readings.remove(agent).unwrap_or(HubWakeResidence::Unknown),
            )
        })
        .collect())
}

#[derive(Deserialize)]
struct WhereReply {
    #[serde(flatten)]
    view: AgentWhereReply,
    holder_box: Option<String>,
}

async fn confirm_retirement(
    service: &dyn SessionService,
    head: &RemoteHeadRetirement,
) -> Result<(), String> {
    let request = Request::new(WHERE, AgentWhereParams::new(head.agent_id.clone()));
    let bytes = service
        .call(
            &request.method,
            serde_json::to_value(request.params).map_err(|e| e.to_string())?,
        )
        .await
        .map_err(|e| format!("{}: {}", e.code, e.message))?;
    let WhereReply { view, holder_box } =
        match serde_json::from_slice::<Outcome<WhereReply>>(&bytes).map_err(|e| e.to_string())? {
            Outcome::Success(reply) => reply.result,
            Outcome::Refusal(error) => {
                return Err(format!("{}: {}", String::from(error.code), error.message));
            }
            _ => return Err("unknown_outcome".into()),
        };
    let archived = is_archived(&view.status)
        && view.epoch > 0
        && view.holder.is_none()
        && holder_box.is_none();
    let reason = if !view.known {
        "claim_unknown"
    } else if view.stale {
        "claim_stale"
    } else if head.holder_box.is_some() && archived {
        "claim_archived"
    } else if head.holder_box.is_none() && !archived {
        "not_archived"
    } else if head.holder_box.is_some() && !matches!(view.status, WhereStatus::HeldElsewhere) {
        "not_held_elsewhere"
    } else if view.epoch != head.claim_epoch {
        "epoch_changed"
    } else if names_box(view.holder.as_deref(), &head.local_box) {
        "holder_is_local"
    } else if head
        .holder_box
        .as_deref()
        .is_some_and(|expected| !names_box(holder_box.as_deref(), expected))
    {
        "holder_box_changed"
    } else {
        return Ok(());
    };
    Err(reason.into())
}

fn names_box(holder: Option<&str>, machine_id: &str) -> bool {
    holder.is_some_and(|id| id.eq_ignore_ascii_case(machine_id))
}

#[derive(Deserialize)]
struct Notice {
    kind: String,
    cursor: Option<WatchCursor>,
    #[serde(rename = "where", default)]
    claims: Vec<WhereEntry>,
}

#[derive(Clone, Deserialize)]
struct WatchCursor {
    incarnation: String,
    seq: u64,
}

/// Survives the residence task so the next connection can resume its watch.
#[derive(Clone, Default)]
pub struct WatchPosition(Arc<Mutex<Option<WatchCursor>>>);

impl WatchPosition {
    fn params(&self) -> serde_json::Value {
        // Entorhinal watches.rs:169 and 586–600: an old incarnation or
        // sequence receives a resync on the installed watch, not a refusal.
        match &*self.0.lock().unwrap() {
            Some(cursor) => {
                json!({"cursor": {"incarnation": cursor.incarnation, "seq": cursor.seq}})
            }
            None => json!({}),
        }
    }

    async fn resync(
        &self,
        cursor: Option<WatchCursor>,
        baseline: impl std::future::Future<Output = Result<(), String>>,
    ) -> Result<(), String> {
        baseline.await?;
        // Do not acknowledge a notice whose read failed or was cut short.
        if let Some(cursor) = cursor {
            *self.0.lock().unwrap() = Some(cursor);
        }
        Ok(())
    }
}

pub struct Follower {
    pub store: Arc<AlfonsoCoreStore>,
    changed: Arc<Notify>,
    warned: HashSet<(String, String)>,
    stale: HashSet<String>,
    warned_stale: HashSet<String>,
    settle_until: Instant,
    breaker: RetirementBreaker,
    position: WatchPosition,
}

enum RetirementBreaker {
    Armed,
    NoticePending,
    Tripped,
}

impl Follower {
    fn new(store: Arc<AlfonsoCoreStore>, changed: Arc<Notify>) -> Self {
        Self {
            store,
            changed,
            warned: HashSet::new(),
            stale: HashSet::new(),
            warned_stale: HashSet::new(),
            settle_until: Instant::now() + SETTLING,
            breaker: RetirementBreaker::Armed,
            position: WatchPosition::default(),
        }
    }

    fn restart_settling(&mut self) {
        self.settle_until = Instant::now() + SETTLING;
    }

    fn apply(&mut self, entries: Vec<WhereEntry>, requested_at_ms: i64) -> Result<bool, String> {
        let heads: HashSet<_> = self
            .store
            .entorhinal_residence_agents()
            .map_err(|e| e.to_string())?
            .into_iter()
            .collect();
        let local_box = match self.store.local_machine_id_source() {
            LocalMachineIdSource::Daemon(id) => Some(id),
            _ => None,
        };
        self.stale.retain(|agent| heads.contains(agent));
        let mut claims = Vec::with_capacity(entries.len());
        for WhereEntry {
            entry,
            holder_box,
            waiting_modules,
        } in entries
        {
            if !heads.contains(&entry.agent_id) {
                continue;
            }
            let view = entry.whereabouts;
            if view.stale {
                if self.warned_stale.insert(entry.agent_id.clone()) {
                    tracing::warn!(agent_id=%entry.agent_id, reason="claim_stale", "Entorhinal's location for this head is stale, so prefrontal keeps its stored claim and won't end the head's session until a fresh reading arrives");
                }
                self.stale.insert(entry.agent_id);
                continue;
            }
            let raw_status = String::from(view.status);
            let status = match raw_status.as_str() {
                "held_elsewhere"
                    if local_box.as_deref().is_some_and(|own| {
                        names_box(view.holder.as_deref(), own)
                            || names_box(holder_box.as_deref(), own)
                    }) =>
                {
                    "held_here"
                }
                "held_here" | "held_elsewhere" | "unclaimed" | "archived" => raw_status.as_str(),
                _ => {
                    if self
                        .warned
                        .insert((entry.agent_id.clone(), raw_status.clone()))
                    {
                        tracing::warn!(agent_id=%entry.agent_id, status=%raw_status, "unknown Entorhinal residence status; retaining any known claim");
                    }
                    "unknown"
                }
            };
            // An unread claim or malformed ownership verdict is not evidence
            // that a previously observed remote holder has released the agent.
            if view.epoch < 0
                || (status != "unknown"
                    && (!view.known
                        || (status == "unclaimed" && view.holder.is_some())
                        || (status == "archived"
                            && (view.epoch == 0 || view.holder.is_some() || holder_box.is_some()))
                        || (matches!(status, "held_here" | "held_elsewhere")
                            && (view.epoch == 0
                                || view.holder.as_deref().is_none_or(str::is_empty)))))
            {
                continue;
            }
            if status == "unclaimed"
                && view.epoch == 0
                && self
                    .store
                    .entorhinal_residence(&entry.agent_id)
                    .map_err(|e| e.to_string())?
                    .is_some_and(|old| old.epoch > 0)
                && self
                    .warned
                    .insert((entry.agent_id.clone(), "stale_unclaimed".into()))
            {
                tracing::warn!(agent_id=%entry.agent_id, "ignoring stale epoch-zero unclaimed observation after a positive Entorhinal claim");
            }
            // Every move and every restore of an archive names its cut in the claim.
            let without_move = view.cut_id.is_none();
            let claim = EntorhinalResidence {
                agent_id: entry.agent_id,
                status: status.into(),
                holder: view.holder,
                holder_box,
                holder_name: view.holder_name,
                epoch: view.epoch,
                observed_at_ms: requested_at_ms,
            };
            claims.push((
                claim,
                matches!(view.moving, Presence::Present(_)),
                waiting_modules,
                without_move,
            ));
        }
        let recorded = self
            .store
            .record_entorhinal_residence_batch(claims.iter().map(
                |(claim, moving, waiting, without_move)| {
                    (
                        claim,
                        Some(*moving),
                        Some(waiting.as_slice()),
                        *without_move,
                    )
                },
            ))
            .map_err(|e| e.to_string())?;
        let mut changed = false;
        for ((claim, _, _, _), recorded) in claims.into_iter().zip(recorded) {
            changed |= recorded;
            if recorded && claim.status != "unknown" {
                self.stale.remove(&claim.agent_id);
            }
        }
        Ok(changed)
    }

    async fn read_updates(
        &mut self,
        service: &dyn SessionService,
        agents: &[String],
    ) -> Result<(), String> {
        let result = self.try_read_updates(service, agents).await;
        if result.is_err() {
            self.invalidate_waiting_modules();
        }
        result
    }

    fn invalidate_waiting_modules(&self) {
        if let Err(error) = self.store.invalidate_waiting_modules() {
            tracing::warn!(%error, "could not clear unconfirmed Entorhinal waiting modules");
        }
    }

    async fn try_read_updates(
        &mut self,
        service: &dyn SessionService,
        agents: &[String],
    ) -> Result<(), String> {
        let mut incomplete = None;
        let mut residence_changed = false;
        for ids in agents.chunks(BATCH_SIZE) {
            // A read already in flight when the computer became kept cannot
            // release an inbox for that verdict.
            let requested_at_ms = crate::clock::now_ms();
            let (batch, cleared) = read_locations(&self.store, service, ids).await?;
            let applied = self.apply(batch.entries, requested_at_ms);
            if cleared || matches!(applied, Ok(true)) {
                self.changed.notify_one();
                residence_changed = true;
            }
            applied?;
            for (agent, error) in batch.gone {
                tracing::warn!(agent_id=%agent, %error, "Entorhinal reports this agent is gone");
                self.stale.remove(&agent);
            }
            for (agent, error) in batch.refused {
                self.store.set_entorhinal_residence_current(false);
                incomplete.get_or_insert_with(|| format!("{agent}: {error}"));
            }
        }
        if residence_changed
            && self
                .store
                .restored_marker()
                .is_ok_and(|marker| marker.is_some())
        {
            crate::scope_pokes::scope_set_changed();
        }
        incomplete.map_or(Ok(()), Err)
    }

    fn raise_breaker_notice(&mut self) -> Result<(), String> {
        self.store
            .raise_remote_head_retirement_breaker(crate::clock::now_ms())
            .map_err(|e| e.to_string())?;
        self.breaker = RetirementBreaker::Tripped;
        Ok(())
    }

    async fn retire_away_heads(&mut self, service: &dyn SessionService) -> Result<(), String> {
        use prefrontal_core_store::replaced_computer::ReplacementState;
        let replacement = self.store.replaced_computer().map_err(|e| e.to_string())?;
        let state = replacement.map(|row| row.replacement.state);
        if state == Some(ReplacementState::Replaced) {
            return Ok(());
        }
        let kept = state == Some(ReplacementState::Kept);
        let restore = self
            .store
            .restored_marker()
            .map_err(|e| e.to_string())?
            .filter(|marker| marker.is_done(RestoreStep::Machine));
        if let Some(marker) = restore
            .as_ref()
            .filter(|m| !m.is_done(RestoreStep::Residence))
        {
            if self.store.entorhinal_residence_is_current() {
                self.store
                    .mark_restore_step_done(
                        &marker.run,
                        RestoreStep::Residence,
                        crate::clock::now_ms(),
                    )
                    .map_err(|e| e.to_string())?;
            }
        }
        let settled = Instant::now() >= self.settle_until;
        if !settled && !kept && restore.is_none() {
            return Ok(());
        }
        // Archived heads have no destination, so they cannot trip the remote-move breaker.
        if settled {
            for head in self
                .store
                .archived_head_retirements()
                .map_err(|e| e.to_string())?
            {
                if !self.stale.contains(&head.agent_id) {
                    self.retire_remote_head(service, &head).await?;
                }
            }
        }
        if !kept {
            match self.breaker {
                RetirementBreaker::Armed => {}
                RetirementBreaker::NoticePending => return self.raise_breaker_notice(),
                RetirementBreaker::Tripped => return Ok(()),
            }
        }
        let mut heads: Vec<_> = self
            .store
            .remote_head_retirements()
            .map_err(|e| e.to_string())?
            .into_iter()
            .filter(|head| !self.stale.contains(&head.agent_id))
            .collect();
        if kept {
            for head in &heads {
                self.retire_remote_head(service, head).await?;
            }
            return Ok(());
        }
        if let Some(marker) = restore {
            for head in heads
                .iter()
                .filter(|head| marker.fonsos.contains(&head.agent_id))
            {
                self.retire_remote_head(service, head).await?;
            }
            heads.retain(|head| !marker.fonsos.contains(&head.agent_id));
        }
        if !settled {
            return Ok(());
        }
        match heads.as_slice() {
            [] => return Ok(()),
            [head] => self.retire_remote_head(service, head).await,
            _ => {
                let agents: Vec<_> = heads.iter().map(|head| &head.agent_id).collect();
                tracing::error!(?agents, reason = "retirement_breaker_tripped", "more than one head reads as held on another computer in the same pass; prefrontal ended none of their sessions and won't end any head's session for a move until it restarts");
                self.breaker = RetirementBreaker::NoticePending;
                self.raise_breaker_notice()
            }
        }
    }

    async fn retire_remote_head(
        &self,
        service: &dyn SessionService,
        head: &RemoteHeadRetirement,
    ) -> Result<(), String> {
        if !service.end_session_advertised().await {
            return Ok(());
        }
        let agent = &head.agent_id;
        if let Err(reason) = confirm_retirement(service, head).await {
            if head.holder_box.is_some() && reason != "claim_archived" {
                tracing::warn!(agent_id=%agent, %reason, "a fresh location read didn't confirm that this head moved to another computer, so its local session stays");
            }
            return Ok(());
        }
        if !self
            .store
            .remote_head_retirement_is_current(head)
            .map_err(|e| e.to_string())?
        {
            tracing::warn!(agent_id=%agent, reason="retirement_candidate_changed", "the head's residence or location claim changed during the check, so its local session stays");
            return Ok(());
        }
        let end = if head.end_recorded {
            None
        } else {
            let request = EndSession {
                harness: head.harness.clone(),
                session: head.session.clone(),
                runner: head.runner.clone(),
            };
            Some(match end_session(service, &request).await {
                Ok(EndOutcome::Ended { ended_at_ms }) => RemoteHeadEnd::Ended {
                    ended_at_ms: Some(ended_at_ms),
                },
                Ok(EndOutcome::NotFound) => RemoteHeadEnd::NotFound,
                Ok(EndOutcome::RunnerMismatch { .. }) => RemoteHeadEnd::RunnerMismatch,
                Err(error) if error.code == "already_ended" => {
                    RemoteHeadEnd::Ended { ended_at_ms: None }
                }
                Err(error) if error.code == "not_found" => RemoteHeadEnd::NotFound,
                Err(error) => {
                    if head.holder_box.is_some() {
                        tracing::warn!(agent_id=%agent, code=%error.code, message=%error.message, "couldn't end the local session of a head now held on another computer; retrying on the next whereabouts pass");
                    } else {
                        tracing::warn!(agent_id=%agent, code=%error.code, message=%error.message, "couldn't end the Entorhinal session of an archived agent; retrying on the next whereabouts pass");
                    }
                    return Ok(());
                }
            })
        };
        if self
            .store
            .finish_remote_head_retirement(head, end, crate::clock::now_ms())
            .map_err(|e| e.to_string())?
        {
            // The app shows no program for this Fonso from now on, so say why. INFO tracing is
            // filtered out of prefrontal's log.
            let why = head.holder_box.as_deref().map_or_else(
                || "it was archived".to_owned(),
                |computer| format!("computer {computer} holds it"),
            );
            eprintln!(
                "[prefrontal] INFO: the record of agent {}'s chat on this computer ended: {why}",
                head.agent_id
            );
            // Let the liveness writer remove the key in order with its other
            // writes. If a write leaves stale data, it also removes the
            // `_reconciled` marker, which tells Entorhinal the bucket is complete.
            self.changed.notify_one();
        }
        Ok(())
    }

    pub async fn snapshot(&mut self, service: &dyn SessionService) -> Result<(), String> {
        self.store.set_entorhinal_residence_current(false);
        match self.read_snapshot(service).await {
            Ok(agents) => {
                self.store.set_entorhinal_residence_current(true);
                // INFO tracing is filtered out of prefrontal's log, so write this one line directly.
                eprintln!("[prefrontal] INFO: Entorhinal residence watch connected and its full read stored {agents} agents' locations; hand-offs to agents held here are accepted again");
            }
            Err(error) => {
                tracing::warn!(%error, "Entorhinal residence full read failed, so hand-offs for agents here wait on the bus; reconnecting the watch to read again");
                return Err(error);
            }
        }
        self.retire_away_heads(service).await
    }

    async fn read_snapshot(&mut self, service: &dyn SessionService) -> Result<usize, String> {
        let agents = self
            .store
            .entorhinal_residence_agents()
            .map_err(|e| e.to_string())?;
        self.read_updates(service, &agents).await?;
        Ok(agents.len())
    }

    async fn notice(&mut self, bytes: &[u8], service: &dyn SessionService) -> Result<(), String> {
        let notice: Notice = serde_json::from_slice(bytes).map_err(|e| e.to_string())?;
        match notice.kind.as_str() {
            "resync" => {
                self.restart_settling();
                self.position
                    .clone()
                    .resync(notice.cursor, self.snapshot(service))
                    .await
            }
            "changes" => {
                // The watch says what changed, not who holds the claim now.
                let mut ids = self
                    .store
                    .entorhinal_residence_agents()
                    .map_err(|e| e.to_string())?;
                let changed: HashSet<_> = notice
                    .claims
                    .into_iter()
                    .map(|claim| claim.entry.agent_id)
                    .collect();
                ids.retain(|id| changed.contains(id));
                self.read_updates(service, &ids).await?;
                self.retire_away_heads(service).await
            }
            _ => Err("unknown whereabouts watch notice".into()),
        }
    }
}

async fn install_with_fresh_baseline<T>(
    install: impl std::future::Future<Output = Result<T, String>>,
    baseline: impl std::future::Future<Output = Result<(), String>>,
) -> Result<T, String> {
    // Install before reading; changes made during the snapshot stay queued.
    let watch = install.await?;
    baseline.await?;
    Ok(watch)
}

pub fn spawn(
    store: Arc<AlfonsoCoreStore>,
    connection_file: PathBuf,
    service: impl SessionService + 'static,
    projects: crate::projects_consumer::SharedProjectsConsumer,
    closed: impl std::future::Future<Output = ()> + Send + 'static,
    position: WatchPosition,
    agent_waiting: Arc<Notify>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut follower = Follower::new(store, projects.placement_changed.clone());
        follower.position = position.clone();
        let work = async {
            let mut backoff = Duration::from_secs(1);
            loop {
                let watch: Result<(), String> = async {
                    // A subscription can end without invalidating the SDK's
                    // cached route. Open a new connection for the next watch.
                    let consumer = crate::catalog_follower::CatalogConsumer::connect(
                        &connection_file,
                        Default::default(),
                    )
                    .await
                    .map_err(|e| format!("Connect: {e}"))?;
                    let mut watch = install_with_fresh_baseline(
                        async {
                            crate::route_open::subscribe(
                                &consumer,
                                RouteTarget::ManagementSurface {
                                    module_id: "entorhinal".into(),
                                },
                                BindIdentity::new(
                                    prefrontal_core::MODULE_ID,
                                    "agent-residence-watch",
                                ),
                                crate::entorhinal_session_service::request_bytes(
                                    "agent.where_watch",
                                    position.params(),
                                ),
                                SubscribeOptions::default(),
                            )
                            .await
                            .map_err(|e| format!("{}: {e}", call_error_variant(&e)))
                        },
                        async {
                            // A current cursor receives no initial notice. Read
                            // after install to restore freshness even on quiet wires.
                            follower.restart_settling();
                            follower.snapshot(&service).await
                        },
                    )
                    .await?;
                    let mut backstop = tokio::time::interval_at(follower.settle_until, SETTLING);
                    loop {
                        tokio::select! {
                            event = watch.events().recv() => {
                                let Some(bytes) = event else {
                                    return Err(match watch.closed().await {
                                        Ok(()) => "whereabouts watch ended".into(),
                                        Err(error) => format!("{}: {error}", call_error_variant(&error)),
                                    });
                                };
                                let old_deadline = follower.settle_until;
                                follower.notice(&bytes, &service).await?;
                                if follower.settle_until != old_deadline {
                                    backstop.reset_at(follower.settle_until);
                                }
                                backoff = Duration::from_secs(1);
                            }
                            _ = agent_waiting.notified() => {
                                // The marker names no agents; re-read the known agents' claims.
                                follower.read_snapshot(&service).await?;
                                follower.retire_away_heads(&service).await?;
                            }
                            _ = backstop.tick() => follower.snapshot(&service).await?,
                        }
                    }
                }
                .await;
                follower.store.set_entorhinal_residence_current(false);
                follower.invalidate_waiting_modules();
                if let Err(error) = watch {
                    tracing::warn!(%error, "Entorhinal residence watch lost; reconnecting from the last applied cursor");
                }
                tokio::time::sleep(backoff).await;
                backoff = (backoff * 2).min(Duration::from_secs(30));
            }
        };
        tokio::select! { biased; _ = closed => {}, _ = work => {} }
        follower.store.set_entorhinal_residence_current(false);
        follower.invalidate_waiting_modules();
    })
}

#[cfg(any(test, feature = "test-support"))]
#[path = "entorhinal_residence/fixture_tests.rs"]
pub mod fixture;
#[cfg(test)]
mod tests;

#[cfg(test)]
mod reopen_tests {
    use super::*;
    use tokio::sync::mpsc;

    #[tokio::test]
    async fn a_fresh_location_watch_covers_a_write_during_the_baseline() {
        assert_eq!(WatchPosition::default().params(), json!({}));
        let previous =
            install_with_fresh_baseline(async { Ok(mpsc::unbounded_channel::<u64>()) }, async {
                Ok(())
            })
            .await
            .unwrap();
        drop(previous);
        let installed = std::sync::Mutex::new(None);
        let (send, reopened) = mpsc::unbounded_channel();
        let mut watch = install_with_fresh_baseline(
            async {
                *installed.lock().unwrap() = Some(send);
                Ok(reopened)
            },
            async {
                // The snapshot was taken before revision 2 committed. Only
                // the installed watch can see it without another write.
                installed
                    .lock()
                    .unwrap()
                    .as_ref()
                    .expect("watch installed before baseline")
                    .send(2)
                    .unwrap();
                Ok(())
            },
        )
        .await
        .unwrap();
        assert_eq!(watch.try_recv(), Ok(2));
    }

    #[tokio::test]
    async fn a_reopened_location_watch_sends_the_cursor_until_the_resync_read_succeeds() {
        let sample: serde_json::Value = serde_json::from_slice(include_bytes!(
            "../../../test-vectors/entorhinal-residence-v1/where-resync.json"
        ))
        .unwrap();
        let notice = sample[0]["frames"][0]["body"].clone();
        let original = WatchPosition::default();
        let known = serde_json::from_value::<Notice>(notice.clone())
            .unwrap()
            .cursor;
        original.resync(known, async { Ok(()) }).await.unwrap();

        let reopened = original.clone();
        drop(original);
        let old_request = json!({"cursor": notice["cursor"]});
        assert_eq!(reopened.params(), old_request);

        let mut additive = notice;
        prefrontal_test_support::add_unknown_members(&mut additive);
        let additive_cursor = serde_json::from_value::<Notice>(additive).unwrap().cursor;
        let additive_position = WatchPosition::default();
        additive_position
            .resync(additive_cursor, async { Ok(()) })
            .await
            .unwrap();
        assert_eq!(additive_position.params(), old_request);

        // Replacement Entorhinal has a different incarnation, so it answers
        // the saved cursor with resync after installing the replacement watch.
        let replacement = json!({"incarnation": "fedcba9876543210", "seq": 3});
        let expired =
            serde_json::from_value::<Notice>(json!({"kind": "resync", "cursor": replacement}))
                .unwrap();
        assert!(reopened
            .resync(expired.cursor.clone(), async { Err("read lost".into()) })
            .await
            .is_err());
        assert_eq!(reopened.params(), old_request);
        reopened
            .resync(expired.cursor, async {
                assert_eq!(
                    reopened.params(),
                    old_request,
                    "do not advance the cursor before observing the write"
                );
                Ok(())
            })
            .await
            .unwrap();
        assert_eq!(reopened.params(), json!({"cursor": replacement}));
    }
}
