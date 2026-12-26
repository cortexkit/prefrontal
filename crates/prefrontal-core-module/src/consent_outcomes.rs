//! Durable dispositions for the orchestrator feed, separate from owner action
//! receipts. A queued notice is an obligation, not an execution permission.
use super::{now_ms, system_reminder, ManagerRuntime};
use crate::consent_client::{ConsentClient, ConsentTransport, OutcomePoll};
use crate::head_directory::{CallerRefusal, HeadDirectory};
#[cfg(test)]
use prefrontal_core::ask::types::AskPurpose;
use prefrontal_core::manager::store::ManagerTaskStore;
use prefrontal_core_store::residence_session_for_display;
use prefrontal_core_store::AlfonsoCoreStore;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use subc_protocol::ErrorBody;

const OUTBOX_KEY: &str = "consent_outcomes/v1";
pub(crate) const CAP_OUTCOMES_LATE: &str = "consent-outcomes-late/v1";
/// The reason of a card in a state that this version doesn't know.
const UNKNOWN_STATE: &str = "unknown_state";

fn unavailable(e: impl std::fmt::Display) -> ErrorBody {
    ErrorBody::new("consent_unavailable", e.to_string())
}

#[derive(Clone, Serialize, Deserialize)]
struct Notice {
    agent: String,
    session: String,
    text: String,
}

#[derive(Clone, Serialize, Deserialize)]
struct Disposition {
    provider: String,
    #[serde(default)]
    elicitation_id: Option<String>,
    owner: Option<String>,
    reason: String,
    #[serde(default)]
    resolution_kind: Option<String>,
    notice: Option<Notice>,
    delivered: bool,
    /// When core first saw this record. Missing in outboxes written before
    /// records were pruned; [`ConsentRuntime::load`] fills it in.
    #[serde(default)]
    recorded_at_ms: Option<i64>,
    /// With [`UNKNOWN_STATE`], the position from which the feed names the card
    /// again. A newer version reads it from there after its start.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    read_again_from: Option<u64>,
}

#[derive(Default, Serialize, Deserialize)]
struct Outbox {
    records: BTreeMap<String, Disposition>,
}

pub struct ConsentRuntime {
    pub(crate) client: Arc<ConsentClient>,
    gate: tokio::sync::Mutex<()>,
    unavailable: std::sync::Mutex<bool>,
    /// Whether this start has asked again about the cards it didn't understand.
    asked_again: std::sync::atomic::AtomicBool,
    #[cfg(any(test, feature = "test-support"))]
    pub log_lines: std::sync::Mutex<Vec<String>>,
}

impl ConsentRuntime {
    pub(crate) fn new(
        store: Arc<AlfonsoCoreStore>,
        transport: Arc<dyn ConsentTransport>,
    ) -> Result<Self, ErrorBody> {
        let client = Arc::new(ConsentClient::new(store, transport)?);
        // Prefrontal no longer reads answers to flow and package install cards
        // (Basal owns those). Clear the work counts cached for them, so stale
        // counts don't stop consent from choosing a replacement provider.
        client.update(now_ms(), |ledger| {
            for work in ledger.outstanding.values_mut() {
                work.pending_intents = 0;
                work.unprocessed_answers = 0;
                work.unreported_executions = 0;
            }
            Ok(())
        })?;
        Ok(Self {
            client,
            gate: tokio::sync::Mutex::new(()),
            unavailable: std::sync::Mutex::new(false),
            asked_again: false.into(),
            #[cfg(any(test, feature = "test-support"))]
            log_lines: std::sync::Mutex::new(Vec::new()),
        })
    }

    fn load(store: &AlfonsoCoreStore, now: i64) -> Result<Outbox, ErrorBody> {
        let mut outbox: Outbox = store
            .load_module_config(OUTBOX_KEY)
            .map_err(unavailable)?
            .map(|raw| serde_json::from_str(&raw).map_err(unavailable))
            .transpose()
            .map(|value| value.unwrap_or_default())?;
        // Older outboxes encoded the card id only in their machine/provider/id key.
        // Recover it so a queued notice also uses the shared delivery fence.
        for (key, disposition) in &mut outbox.records {
            disposition.recorded_at_ms.get_or_insert(now);
            if disposition.elicitation_id.is_none() {
                disposition.elicitation_id = key
                    .strip_prefix("consent-notice-")
                    .and_then(|parts| serde_json::from_str::<[String; 3]>(parts).ok())
                    .map(|[_, _, id]| id);
            }
        }
        Ok(outbox)
    }

    /// Save the outbox, first dropping delivered records older than the
    /// outcome feed's retention: the feed can no longer replay them, so
    /// nothing needs them to recognize a duplicate.
    fn save(store: &AlfonsoCoreStore, outbox: &mut Outbox, now: i64) -> Result<(), ErrorBody> {
        outbox.records.retain(|_, disposition| {
            !disposition.delivered
                || disposition.reason == UNKNOWN_STATE
                || disposition
                    .recorded_at_ms
                    .is_none_or(|at| now.saturating_sub(at) < crate::consent_client::OUTCOME_GAP_MS)
        });
        store
            .inbox_save_consent_outbox(
                OUTBOX_KEY,
                &serde_json::to_string(outbox).map_err(unavailable)?,
                now,
            )
            .map_err(unavailable)
    }

    fn emit_log(&self, line: String) {
        eprintln!("{line}");
        #[cfg(any(test, feature = "test-support"))]
        self.log_lines
            .lock()
            .expect("consent log capture poisoned")
            .push(line);
    }

    fn log_transition(&self, result: Result<(), ErrorBody>) {
        // Tolerate poisoning: this flag only throttles log lines, and a
        // panic here would end the recovery pass that applies card answers.
        let mut unavailable = self
            .unavailable
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match result {
            Err(error) if !*unavailable => {
                *unavailable = true;
                self.emit_log(format!(
                    "[consent] unavailable: {}: {}",
                    error.code, error.message
                ));
            }
            Ok(()) if *unavailable => {
                *unavailable = false;
                self.emit_log("[consent] recovered".into());
            }
            _ => {}
        }
    }

    /// No cursor crosses an undecoded record or a failed disposition commit.
    /// A crash between the outbox commit and cursor commit simply replays the page.
    async fn poll(&self, rt: &ManagerRuntime, now: i64) -> Result<(), ErrorBody> {
        let mut outbox = Self::load(&rt.store, now)?;
        self.sync_health(&outbox, now)?;
        self.client.refresh_catalog(now).await?;
        // The call refreshes the catalog again. Keep the provider used for the
        // cursor and outbox keys fixed until the page is durably disposed.
        let _generation = self.client.pin_generation().await;
        let provider = self.client.readiness()?;
        // An idle provider that has never served the feed establishes no gap
        // clock. Durable work starts monitoring even when its first poll fails.
        self.client.update(now, |l| {
            if l.has_outstanding_work() {
                l.outcome_poll.get_or_insert(OutcomePoll {
                    last_success_ms: now,
                    cursor_start: 0,
                    cursor_end: 0,
                    owners: Vec::new(),
                });
            }
            Ok(())
        })?;
        self.sync_health(&outbox, now)?;
        let since = self
            .client
            .health
            .load()
            .feeds
            .get(&provider)
            .and_then(|f| f.get("outcomes"))
            .map_or(0, |f| f.safe);
        let mut changed = false;
        let mut since = since;
        if !self.asked_again.load(std::sync::atomic::Ordering::SeqCst) {
            outbox.records.retain(|_, disposition| {
                let unknown =
                    disposition.reason == UNKNOWN_STATE && disposition.provider == provider;
                if unknown {
                    since = since.min(disposition.read_again_from.unwrap_or(0));
                    changed = true;
                }
                !unknown
            });
        }
        let (batch, capabilities) = self
            .client
            .call_with_capabilities("consent.outcomes", json!({"since":since}), None, now)
            .await?;
        let late_aware = capabilities.iter().any(|cap| cap == CAP_OUTCOMES_LATE);
        let cursor = batch["cursor"]
            .as_u64()
            .ok_or_else(|| unavailable("outcomes cursor missing"))?;
        let records = batch["records"]
            .as_array()
            .ok_or_else(|| unavailable("outcomes records missing"))?;
        self.client.update(now, |l| {
            let poll = l.outcome_poll.get_or_insert(OutcomePoll {
                last_success_ms: now,
                cursor_start: since,
                cursor_end: cursor,
                owners: Vec::new(),
            });
            poll.cursor_start = since;
            poll.cursor_end = cursor;
            Ok(())
        })?;
        let machine = rt
            .store
            .ensure_local_machine_binding()
            .map_err(unavailable)?
            .machine_id;
        let mut read = |record: &Value| -> Result<(), ErrorBody> {
            let id = record["elicitation_id"]
                .as_str()
                .filter(|s| !s.is_empty())
                .ok_or_else(|| unavailable("outcomes id missing"))?;
            let key = format!("consent-notice-{}", json!([machine, provider, id]));
            if !outbox.records.contains_key(&key) {
                let mut disposition = disposition(rt, &provider, record, late_aware)?;
                disposition.recorded_at_ms = Some(now);
                if disposition.reason == UNKNOWN_STATE {
                    disposition.read_again_from = Some(since);
                    self.emit_log(format!(
                        "[consent] card {} is in a state that this version doesn't know; it's read again at the next start",
                        prefrontal_core::wakes::render::sanitize_wake_value(id)
                    ));
                }
                outbox.records.insert(key, disposition);
                changed = true;
            }
            Ok(())
        };
        // One card that can't be read doesn't hold up those behind it.
        let decoded = records
            .iter()
            .fold(Ok(()), |so_far, record| so_far.and(read(record)));
        // Commit valid records before returning a malformed record's error so
        // their notices can still be delivered. Only a fully decoded and saved
        // page may advance the cursor.
        if changed {
            Self::save(&rt.store, &mut outbox, now)?;
        }
        self.asked_again
            .store(true, std::sync::atomic::Ordering::SeqCst);
        decoded?;
        self.sync_health(&outbox, now)?;
        self.client.mark_safe(&provider, "outcomes", cursor, now)?;
        if self
            .client
            .health
            .load()
            .outcome_poll
            .as_ref()
            .is_some_and(|poll| {
                now.saturating_sub(poll.last_success_ms) > crate::consent_client::OUTCOME_GAP_MS
            })
        {
            // The cross-owner feed can lose cards twenty-four hours after their
            // owner's ack. Report the polling gap, but keep consuming newer cards.
            self.emit_log("[consent] outcome reads stopped for over 24 hours; cards settled in that gap may be missing".into());
        }
        self.client.record_outcome_poll_success(now)
    }

    fn sync_health(&self, outbox: &Outbox, now: i64) -> Result<(), ErrorBody> {
        let owners: Vec<_> = outbox
            .records
            .values()
            .filter_map(|d| d.owner.clone())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        self.client.update(now, |l| {
            let progress = l
                .generation
                .as_ref()
                .and_then(|g| l.feeds.get(g))
                .and_then(|f| f.get("outcomes"));
            let (start, end) = progress.map_or((0, 0), |p| (p.safe, p.observed));
            if let Some(poll) = &mut l.outcome_poll {
                poll.cursor_start = start;
                poll.cursor_end = end;
                poll.owners = owners;
            }
            if let Some(generation) = &l.generation {
                l.outstanding.entry(generation.clone()).or_default();
            }
            for (generation, work) in &mut l.outstanding {
                work.unconsumed_outcomes = outbox
                    .records
                    .values()
                    .filter(|d| &d.provider == generation && !d.delivered)
                    .count() as u64;
            }
            Ok(())
        })
    }

    async fn deliver(&self, rt: &ManagerRuntime, now: i64) -> Result<(), ErrorBody> {
        let mut outbox = Self::load(&rt.store, now)?;
        let mut changed = false;
        for (key, disposition) in &mut outbox.records {
            if disposition.delivered {
                continue;
            }
            let Some(notice) = &disposition.notice else {
                continue;
            };
            let effect = disposition
                .elicitation_id
                .as_deref()
                .filter(|_| disposition.provider == "cingulate")
                .map(provider_consent_notice_key)
                .unwrap_or_else(|| key.clone());
            if rt
                .store
                .inbox_consent_notice_done(
                    &disposition.provider,
                    disposition.elicitation_id.as_deref().unwrap_or(key),
                    &notice.agent,
                    &effect,
                )
                .map_err(unavailable)?
            {
                disposition.delivered = true;
                changed = true;
            }
        }
        if changed {
            Self::save(&rt.store, &mut outbox, now)?;
        }
        self.sync_health(&outbox, now)
    }
}

/// Resolve only registry authority, not provider-private routing fields. A
/// correlation reference cannot redirect a subject onto another agent's head.
fn resolve_head(
    rt: &ManagerRuntime,
    agent: &str,
    reference: Option<&str>,
) -> Result<Option<String>, ErrorBody> {
    let Some(row) = rt.store.get_agent_row(agent).map_err(unavailable)? else {
        return Ok(None);
    };
    let Some(residence) = row.residence else {
        return Ok(None);
    };
    // The candidate session for the downstream head check, read through the
    // shared display extractor. Only the canonical `session` key is read;
    // liveness is enforced by `resolve_head` below, not the parse.
    let Some(session) = residence_session_for_display(&residence) else {
        return Ok(None);
    };
    if reference.is_some_and(|r| r != session) {
        return Ok(None);
    }
    match rt.store.resolve_head(session.as_str()) {
        Ok(head) if head.agent_id == agent => Ok(Some(session.into())),
        // Nobody knows yet whether the Fonso is there.
        Err(CallerRefusal::Unresolved { detail, .. }) => Err(unavailable(detail)),
        Err(CallerRefusal::ResidenceNotLive { .. }) if move_is_open(rt, agent)? => {
            Err(unavailable("the Fonso is moving"))
        }
        _ => Ok(None),
    }
}

/// Whether the Fonso is on its way to or from another computer, or to another
/// program on this one.
fn move_is_open(rt: &ManagerRuntime, agent: &str) -> Result<bool, ErrorBody> {
    let store = &rt.store;
    Ok(store.agent_move_leaving(agent).map_err(unavailable)?
        || store.agent_move_reserved(agent).map_err(unavailable)?
        || store.runner_head_switch_open(agent).map_err(unavailable)?)
}

fn disposition(
    rt: &ManagerRuntime,
    provider: &str,
    record: &Value,
    late_aware: bool,
) -> Result<Disposition, ErrorBody> {
    let state = record["state"]
        .as_str()
        .ok_or_else(|| unavailable("outcomes state missing"))?;
    let known = matches!(state, "answered" | "expired" | "withdrawn");
    let owner = record
        .get("requester")
        .map(|v| {
            v.as_str()
                .map(str::to_owned)
                .ok_or_else(|| unavailable("outcomes requester invalid"))
        })
        .transpose()?;
    let mut result = Disposition {
        provider: provider.into(),
        elicitation_id: record["elicitation_id"].as_str().map(str::to_owned),
        owner: owner.clone(),
        reason: "no_subject".into(),
        resolution_kind: Some(state.into()),
        notice: None,
        delivered: true,
        recorded_at_ms: None,
        read_again_from: None,
    };
    if !known {
        result.reason = UNKNOWN_STATE.into();
        return Ok(result);
    }
    if record["kind"] == "flow_install"
        && owner
            .as_deref()
            .is_some_and(prefrontal_core::identity::is_self_principal)
    {
        result.reason = "core_install_receipt".into();
        return Ok(result);
    }
    if record["kind"] == "flow_decision" {
        result.reason = "operator_decision".into();
        return Ok(result);
    }
    // Retention tombstones have no subject or owner. They convey no authority
    // and never become a fabricated head notice.
    let Some(subject) = record.get("subject").filter(|s| !s.is_null()) else {
        return Ok(result);
    };
    let agent = subject.get("agent_id").and_then(Value::as_str);
    let Some(agent) = agent else {
        return Ok(result);
    };
    let reference = record
        .get("session_ref")
        .filter(|v| !v.is_null())
        .map(|v| {
            v.as_str()
                .ok_or_else(|| unavailable("outcomes session_ref invalid"))
        })
        .transpose()?;
    let Some(session) = resolve_head(rt, agent, reference)? else {
        result.reason = "head_unresolvable".into();
        return Ok(result);
    };
    let call_key = outcome_call_key(rt, record, agent, &session)?;
    // The provider orders detach and settlement in one transaction. Without
    // that contract, a settled card alone cannot establish an in-call answer.
    let late = late_aware && optional_bool(record, "late")?;
    if late_aware && !late {
        result.reason = "settled_while_attached".into();
        return Ok(result);
    }
    result.reason = "queued".into();
    result.notice = Some(Notice {
        agent: agent.into(),
        session,
        text: render_notice(record, call_key.as_deref(), late)?,
    });
    result.delivered = false;
    Ok(result)
}

fn outcome_call_key(
    rt: &ManagerRuntime,
    record: &Value,
    agent: &str,
    session: &str,
) -> Result<Option<String>, ErrorBody> {
    let Some(reference) = record.get("requester_ref") else {
        return Ok(None);
    };
    let key = reference.as_str();
    let relay = match key.and_then(|key| key.strip_prefix("pf:")) {
        Some(id) => rt.store.relay_record(id).map_err(unavailable)?,
        None => None,
    };
    if let Some(relay) = relay {
        if key == Some(relay.call_key().as_str())
            && record["requester"].as_str() == Some(format!("reserved:{}", relay.provider).as_str())
            && relay.context.session == session
            && relay.context.facts["agentProjectId"].as_str() == Some(agent)
        {
            return Ok(Some(relay.call_key()));
        }
    }
    rt.log_consent_line(format!(
        "[consent] outcomes requester_ref mismatch for card {}",
        prefrontal_core::wakes::render::sanitize_wake_value(
            record["elicitation_id"].as_str().unwrap_or_default()
        )
    ));
    Ok(None)
}

fn optional_bool(record: &Value, key: &str) -> Result<bool, ErrorBody> {
    record.get(key).map_or(Ok(false), |value| {
        value
            .as_bool()
            .ok_or_else(|| unavailable(format!("outcomes {key} invalid")))
    })
}

/// Both the outcomes feed and Cingulate's late-answer notice describe the same
/// card. Sharing the durable effect identity also covers racing arrivals/retries.
pub(crate) fn provider_consent_notice_key(elicitation_id: &str) -> String {
    format!("consent-answered-{elicitation_id}")
}

fn render_notice(record: &Value, call_key: Option<&str>, late: bool) -> Result<String, ErrorBody> {
    use prefrontal_core::wakes::render::sanitize_wake_value as clean;
    let string = |key: &str| {
        record[key]
            .as_str()
            .ok_or_else(|| unavailable(format!("outcomes {key} invalid")))
    };
    let title = string("title")?;
    let target = record
        .pointer("/target/label")
        .and_then(Value::as_str)
        .ok_or_else(|| unavailable("outcomes target invalid"))?;
    let label = record
        .pointer("/subject/label")
        .and_then(Value::as_str)
        .ok_or_else(|| unavailable("outcomes subject label invalid"))?;
    let options = record["options"]
        .as_array()
        .ok_or_else(|| unavailable("outcomes options invalid"))?;
    for o in options {
        if ["id", "label", "effect"].iter().any(|k| !o[k].is_string()) {
            return Err(unavailable("outcomes option invalid"));
        }
    }
    let choice_id = record
        .get("answered_choice_id")
        .filter(|v| !v.is_null())
        .map(|v| {
            v.as_str()
                .ok_or_else(|| unavailable("outcomes choice invalid"))
        })
        .transpose()?;
    let choice = options.iter().find(|o| o["id"].as_str() == choice_id);
    let effect = if string("state")? == "answered" {
        choice.and_then(|o| o["effect"].as_str())
    } else {
        None
    };
    let outcome = match string("state")? {
        "answered" => match effect {
            Some("grant") => "granted",
            Some("decline") => "declined",
            _ => "answered; outcome not recognised",
        },
        "expired" => "expired unanswered; the tool call did not run",
        "withdrawn" => "withdrawn",
        _ => "outcome not recognised",
    };
    let single_use = optional_bool(record, "single_use")?;
    let late_execution = string("late_execution")?;
    let call_ended = late || late_execution == "notify_only";
    let next = match (call_ended, effect) {
        (true, Some("grant")) if single_use => {
            "Call the tool again with the same arguments to use this approval; it is single-use."
        }
        (true, Some("grant")) => "Call the tool again to continue.",
        (true, Some("decline")) => "Do not retry; the person declined.",
        (true, _) => "The tool call already returned; no approval was recorded.",
        _ => "The waiting tool call continues on its own; do not call it again.",
    };
    let choice_label = choice
        .and_then(|o| o["label"].as_str())
        .map(|s| format!(" ({})", clean(s)))
        .unwrap_or_default();
    let call = call_key
        .map(|key| format!("\nCall: {}.", clean(key)))
        .unwrap_or_default();
    Ok(system_reminder(&format!("Your provider consent question has been settled.\nCard: \"{}\" ({}), for {}.{call}\nOutcome: {outcome}{choice_label}.\n{next}", clean(title), clean(target), clean(label))))
}

impl ManagerRuntime {
    fn log_consent_line(&self, line: String) {
        if let Some(runtime) = &self.consent {
            runtime.emit_log(line);
        } else {
            eprintln!("{line}");
        }
    }

    /// Carrier sync, bus health and action intake must share one ledger writer.
    pub fn consent_client(&self) -> Option<Arc<ConsentClient>> {
        self.consent
            .as_ref()
            .map(|runtime| Arc::clone(&runtime.client))
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn set_consent_transport(&mut self, transport: Arc<dyn ConsentTransport>) {
        self.consent = Some(Arc::new(
            ConsentRuntime::new(Arc::clone(&self.store), transport).unwrap(),
        ));
    }

    #[cfg(any(test, feature = "test-support"))]
    pub async fn poll_consent_outcomes(&self, now: i64) -> Result<(), ErrorBody> {
        let runtime = self.consent.as_ref().unwrap();
        let _gate = runtime.gate.lock().await;
        let result = runtime.poll(self, now).await;
        runtime.deliver(self, now).await?;
        result
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn refresh_consent_work_for_tests(&self, now: i64) -> Result<(), ErrorBody> {
        let runtime = self
            .consent
            .as_ref()
            .ok_or_else(|| unavailable("consent fixture not configured"))?;
        runtime.sync_health(&ConsentRuntime::load(&self.store, now)?, now)
    }

    pub(crate) async fn run_consent_recovery(&self, now: i64) {
        let Some(runtime) = &self.consent else {
            return;
        };
        let _gate = runtime.gate.lock().await;
        let result = runtime.poll(self, now).await;
        // Delivery retries are independent of provider liveness and retention.
        let delivery = runtime.deliver(self, now).await;
        runtime.log_transition(result.and(delivery));
    }

    pub(crate) async fn read_consent_event(&self, now: i64) -> Result<(), ErrorBody> {
        let runtime = self
            .consent
            .as_ref()
            .ok_or_else(|| unavailable("the consent reader isn't running"))?;
        let _gate = runtime.gate.lock().await;
        runtime.poll(self, now).await?;
        runtime.deliver(self, now).await
    }
}

#[cfg(any(test, feature = "test-support"))]
pub mod fixtures {
    use super::*;
    use crate::consent_client::ConsentCatalog;
    use std::sync::Mutex;
    #[derive(Default)]
    pub struct Wire {
        pub records: Mutex<Vec<Value>>,
        pub outcomes_reply: Mutex<Option<Value>>,
        pub cursor: Mutex<u64>,
        pub down: Mutex<bool>,
        pub absent: Mutex<bool>,
        pub calls: Mutex<Vec<Value>>,
        pub hold_next_call: Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
        pub late_aware: std::sync::atomic::AtomicBool,
        pub replace_on_second_catalog: std::sync::atomic::AtomicBool,
        catalog_calls: std::sync::atomic::AtomicUsize,
    }
    #[subc_client_rs::async_trait]
    impl ConsentTransport for Wire {
        async fn catalog(&self) -> Result<ConsentCatalog, ErrorBody> {
            if *self.absent.lock().unwrap() {
                return Ok(ConsentCatalog::default());
            }
            let ordinal = self
                .catalog_calls
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let provider = if ordinal > 0
                && self
                    .replace_on_second_catalog
                    .load(std::sync::atomic::Ordering::SeqCst)
            {
                "replacement"
            } else {
                "cingulate"
            };
            let mut provides = vec!["consent/v1"];
            if self.late_aware.load(std::sync::atomic::Ordering::SeqCst) {
                provides.push("consent-outcomes-late/v1");
            }
            Ok(ConsentCatalog::from_modules(&[
                json!({"module_id":provider,"capabilities":{"provides":provides}}),
            ]))
        }

        async fn call(
            &self,
            _: &str,
            _: Option<&subc_protocol::scope::ScopeStamp>,
            body: Value,
        ) -> Result<Value, ErrorBody> {
            self.calls.lock().unwrap().push(body.clone());
            let hold = self.hold_next_call.lock().unwrap().take();
            if let Some(hold) = hold {
                hold.await.unwrap();
            }
            if *self.down.lock().unwrap() {
                return Err(unavailable("provider down"));
            }
            let result = match body["method"].as_str().unwrap() {
                // Replay is intentional: even a provider returning duplicate
                // records must not duplicate a notice.
                "consent.outcomes" => {
                    if let Some(reply) = self.outcomes_reply.lock().unwrap().as_ref() {
                        return Ok(reply.clone());
                    }
                    json!({"records":*self.records.lock().unwrap(),"cursor":*self.cursor.lock().unwrap()})
                }
                method => panic!("unexpected new-plane call {method}"),
            };
            Ok(json!({"result":result}))
        }
    }
    pub fn outcome(agent: &str) -> Value {
        json!({"elicitation_id":"provider-card","requester":"reserved:cerebellum","kind":"consent",
            "subject":{"agent_id":agent,"label":"ALF"},"session_ref":"ses_head",
            "state":"answered","answered_choice_id":"allow","title":"Capture login?",
            "target":{"kind":"site","label":"example.com"},"late_execution":"notify_only",
            "options":[{"id":"allow","label":"Allow once","effect":"grant"},{"id":"deny","label":"Don't allow","effect":"decline"}]})
    }
    pub fn outcome_vector(name: &str) -> Value {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../test-vectors/consent-outcomes-refs-v1")
            .join(name);
        serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
    }
}

#[cfg(test)]
mod outcome_vector_tests {
    use super::*;

    #[test]
    fn consent_outcomes_served_single_use_flag_selects_retry_wording() {
        for (file, single_use) in [
            ("single-use-outcomes-reply.json", true),
            ("attached-ref-outcomes-reply.json", false),
            ("neither-field-outcomes-reply.json", false),
        ] {
            let reply = fixtures::outcome_vector(file);
            let record = &reply["result"]["records"][0];
            assert_eq!(optional_bool(record, "single_use").unwrap(), single_use);
            // Isolate guidance for a call that ended; attached cards are separately
            // tested not to reach delivery under the late-answer capability.
            let text = render_notice(record, None, true).unwrap();
            let expected = if single_use {
                "Call the tool again with the same arguments to use this approval; it is single-use."
            } else {
                "Call the tool again to continue."
            };
            assert!(
                text.ends_with(&format!("\n{expected}\n</system-reminder>")),
                "{file}: {text}"
            );
        }
    }
}

#[cfg(test)]
mod notice_wake_tests {
    use super::*;
    use crate::consent_client::ConsentCatalog;

    #[derive(Default)]
    struct CardWire {
        panic_next_outcomes: std::sync::atomic::AtomicBool,
    }

    #[subc_client_rs::async_trait]
    impl ConsentTransport for CardWire {
        async fn catalog(&self) -> Result<ConsentCatalog, ErrorBody> {
            Ok(ConsentCatalog::from_modules(&[
                json!({"module_id":"cingulate","capabilities":{"provides":["consent/v1"]}}),
            ]))
        }

        async fn call(
            &self,
            _: &str,
            _: Option<&subc_protocol::scope::ScopeStamp>,
            body: Value,
        ) -> Result<Value, ErrorBody> {
            let result = match body["method"].as_str().unwrap() {
                "consent.outcomes" => {
                    if self
                        .panic_next_outcomes
                        .swap(false, std::sync::atomic::Ordering::SeqCst)
                    {
                        panic!("injected fault inside a consent recovery pass");
                    }
                    json!({"records":[],"cursor":1})
                }
                method => panic!("unexpected consent call {method}"),
            };
            Ok(json!({"result":result}))
        }
    }

    fn runtime() -> (
        prefrontal_core_store::ScratchDir,
        Arc<ManagerRuntime>,
        String,
        Arc<CardWire>,
    ) {
        let (dir, mut rt, agent) = crate::consent_test_support::runtime();
        std::fs::create_dir_all(&rt.core_ctx.project_root).unwrap();
        let wire = Arc::new(CardWire::default());
        Arc::get_mut(&mut rt)
            .unwrap()
            .set_consent_transport(wire.clone());
        (dir, rt, agent, wire)
    }

    /// Wait for the scheduled consent recovery owner to be released, bounded so
    /// a claim that never clears fails the test instead of hanging it.
    async fn owner_released(in_flight: &std::sync::atomic::AtomicBool) -> bool {
        for _ in 0..500 {
            if !in_flight.load(std::sync::atomic::Ordering::Acquire) {
                return true;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        false
    }

    fn schedule_consent_recovery(
        rt: &Arc<ManagerRuntime>,
        in_flight: &Arc<std::sync::atomic::AtomicBool>,
    ) {
        let rt = Arc::clone(rt);
        // The same single-flight launch the residual recovery timer uses.
        crate::schedule_driver_contract::claim_and_spawn_single_flight(
            "consent_recovery",
            in_flight,
            move || async move {
                rt.run_consent_recovery(now_ms()).await;
            },
        );
    }

    #[tokio::test]
    async fn panicking_consent_recovery_pass_does_not_stop_the_next_scheduled_pass() {
        let (_dir, rt, _agent, wire) = runtime();
        let in_flight = Arc::new(std::sync::atomic::AtomicBool::new(false));
        wire.panic_next_outcomes
            .store(true, std::sync::atomic::Ordering::SeqCst);
        schedule_consent_recovery(&rt, &in_flight);
        assert!(
            owner_released(&in_flight).await,
            "a consent recovery pass that panicked must release its single-flight claim"
        );
        assert!(
            !wire
                .panic_next_outcomes
                .load(std::sync::atomic::Ordering::SeqCst),
            "the first pass reached the injected panic"
        );

        schedule_consent_recovery(&rt, &in_flight);
        assert!(owner_released(&in_flight).await, "the next pass finishes");
        assert_eq!(
            rt.consent_client().unwrap().health.load().feeds["cingulate"]["outcomes"].safe,
            1
        );
    }

    /// Every purpose a producer can name decodes into the wake record, and its
    /// label matches its serde spelling (the projection decodes the label).
    #[test]
    fn every_ask_purpose_round_trips() {
        // Stops compiling when a variant is added without being listed below.
        let _listed = |purpose: AskPurpose| match purpose {
            AskPurpose::General
            | AskPurpose::CampaignApproval
            | AskPurpose::ProviderConsent
            | AskPurpose::ToolPermission
            | AskPurpose::HireDecision
            | AskPurpose::FlowInstallPolicy => (),
        };
        for purpose in [
            AskPurpose::General,
            AskPurpose::CampaignApproval,
            AskPurpose::ProviderConsent,
            AskPurpose::ToolPermission,
            AskPurpose::HireDecision,
            AskPurpose::FlowInstallPolicy,
        ] {
            assert_eq!(
                serde_json::to_value(purpose).unwrap(),
                json!(purpose.as_str())
            );
            assert_eq!(AskPurpose::parse(purpose.as_str()), Some(purpose));
        }
    }
}

#[cfg(test)]
mod recovery_tests {
    use super::*;
    use fixtures::Wire;
    use subc_client_rs::{HealthReport, HealthStatus};

    fn durable_ledger(rt: &ManagerRuntime) -> crate::consent_client::ConsentLedger {
        serde_json::from_str(
            &rt.store
                .load_module_config("consent_client/v1")
                .unwrap()
                .unwrap(),
        )
        .unwrap()
    }

    #[tokio::test]
    async fn idle_recovery_commits_only_when_the_success_stamp_is_stale() {
        const FIRST: i64 = 100;
        const HOUR_MS: i64 = 60 * 60 * 1000;
        let (_dir, mut rt, _) = crate::consent_test_support::runtime();
        let wire = Arc::new(Wire::default());
        *wire.cursor.lock().unwrap() = 7;
        Arc::get_mut(&mut rt)
            .unwrap()
            .set_consent_transport(wire.clone());
        rt.run_consent_recovery(FIRST).await;
        let observer = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        observer
            .execute_batch(
                "CREATE TABLE config_writes(key TEXT);
                 CREATE TRIGGER count_config_updates AFTER UPDATE ON module_config
                 BEGIN INSERT INTO config_writes VALUES (new.key); END;
                 CREATE TRIGGER count_config_inserts AFTER INSERT ON module_config
                 BEGIN INSERT INTO config_writes VALUES (new.key); END;",
            )
            .unwrap();
        let writes = || -> Vec<String> {
            observer
                .prepare("SELECT key FROM config_writes")
                .unwrap()
                .query_map([], |row| row.get(0))
                .unwrap()
                .collect::<Result<_, _>>()
                .unwrap()
        };
        let client = rt.consent_client().unwrap();
        let live_success = || {
            client
                .health
                .load()
                .outcome_poll
                .as_ref()
                .unwrap()
                .last_success_ms
        };
        let before = data_version(&observer);
        for now in (1..=10)
            .map(|pass| FIRST + pass * 30_000)
            .chain([FIRST + HOUR_MS])
        {
            rt.run_consent_recovery(now).await;
            assert_eq!(live_success(), now);
        }
        assert!(
            writes().is_empty(),
            "a fresh stamp must not rewrite module config"
        );
        assert_eq!(data_version(&observer), before);
        assert_eq!(
            durable_ledger(&rt).outcome_poll.unwrap().last_success_ms,
            FIRST
        );

        let stale = FIRST + HOUR_MS + 1;
        rt.run_consent_recovery(stale).await;
        assert_eq!(writes(), ["consent_client/v1"]);
        assert_eq!(
            durable_ledger(&rt).outcome_poll.unwrap().last_success_ms,
            stale
        );

        let after = data_version(&observer);
        rt.run_consent_recovery(stale + 30_000).await;
        assert_eq!(live_success(), stale + 30_000);
        assert_eq!(data_version(&observer), after);
        assert_eq!(wire.calls.lock().unwrap().len(), 14);
    }

    #[tokio::test]
    async fn settled_card_commits_the_outbox_and_cursor_with_a_fresh_stamp() {
        let (_dir, mut rt, _) = crate::consent_test_support::runtime();
        let wire = Arc::new(Wire::default());
        *wire.cursor.lock().unwrap() = 7;
        Arc::get_mut(&mut rt)
            .unwrap()
            .set_consent_transport(wire.clone());
        rt.read_consent_event(100).await.unwrap();

        *wire.cursor.lock().unwrap() = 8;
        *wire.records.lock().unwrap() = vec![json!({"elicitation_id":"settled","state":"expired"})];
        rt.read_consent_event(130).await.unwrap();
        let outbox = ConsentRuntime::load(&rt.store, 130).unwrap();
        assert_eq!(outbox.records.len(), 1);
        let record = outbox.records.values().next().unwrap();
        assert_eq!(record.elicitation_id.as_deref(), Some("settled"));
        assert_eq!(record.provider, "cingulate");
        let ledger = durable_ledger(&rt);
        assert_eq!(ledger.feeds["cingulate"]["outcomes"].safe, 8);
        assert_eq!(ledger.outcome_poll.unwrap().last_success_ms, 100);
    }

    #[tokio::test]
    async fn a_restored_provider_with_a_lower_position_is_read_on_from_there() {
        let (_dir, mut rt, _) = crate::consent_test_support::runtime();
        let wire = Arc::new(Wire::default());
        let settled = |id: &str| json!({"elicitation_id":id,"state":"expired"});
        *wire.records.lock().unwrap() = vec![settled("known")];
        *wire.cursor.lock().unwrap() = 10;
        Arc::get_mut(&mut rt)
            .unwrap()
            .set_consent_transport(wire.clone());
        rt.read_consent_event(100).await.unwrap();

        *wire.records.lock().unwrap() = vec![settled("known"), settled("new")];
        *wire.cursor.lock().unwrap() = 3;
        rt.read_consent_event(130).await.unwrap();
        let outbox = ConsentRuntime::load(&rt.store, 130).unwrap();
        let first_seen: Vec<_> = outbox
            .records
            .values()
            .map(|record| (record.elicitation_id.as_deref(), record.recorded_at_ms))
            .collect();
        // The known record keeps its first time: it wasn't handled again.
        assert_eq!(
            first_seen,
            [(Some("known"), Some(100)), (Some("new"), Some(130))]
        );

        rt.read_consent_event(131).await.unwrap();
        let asked_from: Vec<_> = wire
            .calls
            .lock()
            .unwrap()
            .iter()
            .map(|call| call["params"]["since"].as_u64().unwrap())
            .collect();
        assert_eq!(asked_from, [0, 10, 3]);
        assert!(rt
            .consent_client()
            .unwrap()
            .health
            .load()
            .findings(131)
            .is_empty());
    }

    fn reasons(rt: &ManagerRuntime) -> Vec<(String, String)> {
        let outbox = ConsentRuntime::load(&rt.store, 0).unwrap();
        outbox
            .records
            .into_values()
            .map(|record| (record.elicitation_id.unwrap(), record.reason))
            .collect()
    }

    fn position(rt: &ManagerRuntime) -> Option<u64> {
        let ledger = rt.consent_client().unwrap().health.load();
        let feeds = ledger.feeds.get("cingulate");
        feeds.and_then(|feeds| Some(feeds.get("outcomes")?.safe))
    }

    #[tokio::test]
    async fn a_card_waits_while_its_fonso_can_t_be_looked_up_or_moves() {
        static DENIED: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        for case in ["unreadable", "moving"] {
            let (_dir, mut rt, agent) = crate::consent_test_support::runtime();
            let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
            if case == "moving" {
                conn.execute_batch(&format!(
                    "UPDATE agent SET residence_state='migrating' WHERE agent_id='{agent}';
                     INSERT INTO agent_move_cut(cut_id,agent_id,refs_json,step,last_request_at_ms)
                     VALUES('cut','{agent}','[]','prepared',1);
                     INSERT INTO agent_move_freeze(agent_id,cut_id,inbox_cutoff,entorhinal_epoch)
                     VALUES('{agent}','cut',0,1);"
                ))
                .unwrap();
            } else {
                rt.store.deny_sql_table_read("manager_task", &DENIED);
            }
            let wire = Arc::new(Wire::default());
            *wire.records.lock().unwrap() = vec![
                fixtures::outcome(&agent),
                json!({"elicitation_id":"behind","state":"expired"}),
            ];
            *wire.cursor.lock().unwrap() = 2;
            Arc::get_mut(&mut rt).unwrap().set_consent_transport(wire);
            rt.read_consent_event(100).await.unwrap_err();
            assert_eq!(
                reasons(&rt),
                [("behind".to_owned(), "no_subject".to_owned())],
                "{case}"
            );
            assert_eq!(position(&rt).unwrap_or(0), 0, "{case}");
        }
    }

    #[tokio::test]
    async fn a_card_in_an_unknown_state_is_read_again_only_after_a_start() {
        let (_dir, mut rt, agent) = crate::consent_test_support::runtime();
        let wire = Arc::new(Wire::default());
        let mut card = fixtures::outcome(&agent);
        card["state"] = json!("postponed");
        *wire.records.lock().unwrap() =
            vec![card, json!({"elicitation_id":"behind","state":"expired"})];
        *wire.cursor.lock().unwrap() = 2;
        Arc::get_mut(&mut rt)
            .unwrap()
            .set_consent_transport(wire.clone());
        rt.read_consent_event(100).await.unwrap();
        rt.read_consent_event(101).await.unwrap();
        assert_eq!(position(&rt), Some(2));
        assert_eq!(
            rt.consent.as_ref().unwrap().log_lines.lock().unwrap().len(),
            1
        );
        assert!(reasons(&rt).contains(&("behind".to_owned(), "no_subject".to_owned())));

        // The next version knows the state.
        wire.records.lock().unwrap()[0]["state"] = json!("answered");
        Arc::get_mut(&mut rt)
            .unwrap()
            .set_consent_transport(wire.clone());
        rt.read_consent_event(102).await.unwrap();
        assert!(reasons(&rt).contains(&("provider-card".to_owned(), "queued".to_owned())));
        let calls = wire.calls.lock().unwrap();
        let asked_from: Vec<_> = calls
            .iter()
            .map(|call| call["params"]["since"].as_u64().unwrap())
            .collect();
        assert_eq!(asked_from, [0, 2, 0]);
    }

    #[tokio::test]
    async fn recovery_and_card_event_passes_exclude_each_other() {
        use std::{future::Future, task::Poll};

        let (_dir, mut rt, _) = crate::consent_test_support::runtime();
        let wire = Arc::new(Wire::default());
        let (release, hold) = tokio::sync::oneshot::channel();
        *wire.hold_next_call.lock().unwrap() = Some(hold);
        Arc::get_mut(&mut rt)
            .unwrap()
            .set_consent_transport(wire.clone());

        let recovery = rt.run_consent_recovery(100);
        let event = rt.read_consent_event(101);
        tokio::pin!(recovery, event);
        std::future::poll_fn(|cx| {
            assert!(recovery.as_mut().poll(cx).is_pending());
            assert_eq!(wire.calls.lock().unwrap().len(), 1);
            assert!(event.as_mut().poll(cx).is_pending());
            assert_eq!(wire.calls.lock().unwrap().len(), 1);
            Poll::Ready(())
        })
        .await;
        assert_eq!(
            durable_ledger(&rt).outstanding["cingulate"].unconsumed_outcomes,
            0
        );

        release.send(()).unwrap();
        recovery.await;
        event.await.unwrap();
        assert_eq!(wire.calls.lock().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn a_card_event_is_confirmed_while_the_feed_is_still_being_read() {
        use crate::bus::event_readers::EventReader;
        use futures_util::FutureExt;

        async fn calls_reach(wire: &Wire, count: usize) -> bool {
            for _ in 0..500 {
                if wire.calls.lock().unwrap().len() >= count {
                    return true;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            false
        }

        let (_dir, mut rt, _) = crate::consent_test_support::runtime();
        let wire = Arc::new(Wire::default());
        let (release, hold) = tokio::sync::oneshot::channel();
        *wire.hold_next_call.lock().unwrap() = Some(hold);
        Arc::get_mut(&mut rt)
            .unwrap()
            .set_consent_transport(wire.clone());
        let backstop = std::time::Duration::from_secs(600);

        for _ in 0..2 {
            assert_eq!(rt.card_settled().now_or_never(), Some(Ok(())));
        }
        let reader = tokio::spawn(Arc::clone(&rt).serve_settled_cards());
        assert!(calls_reach(&wire, 1).await);
        // The provider holds its answer, and the next event is confirmed anyway.
        assert_eq!(rt.card_settled().now_or_never(), Some(Ok(())));
        assert!(rt.event_cadence.backstop_due("consent", backstop));

        release.send(()).unwrap();
        assert!(calls_reach(&wire, 2).await);
        assert!(!rt.event_cadence.backstop_due("consent", backstop));
        reader.abort();
    }

    #[tokio::test]
    async fn card_event_commits_outcomes_without_polling_install_answers() {
        let (_dir, mut rt, _) = crate::consent_test_support::runtime();
        let wire = Arc::new(Wire::default());
        *wire.cursor.lock().unwrap() = 7;
        Arc::get_mut(&mut rt)
            .unwrap()
            .set_consent_transport(wire.clone());
        rt.read_consent_event(100).await.unwrap();
        let ledger = rt.consent_client().unwrap().health.load();
        assert_eq!(ledger.feeds["cingulate"]["outcomes"].safe, 7);
        drop(ledger);
        rt.read_consent_event(101).await.unwrap();
        let calls = wire.calls.lock().unwrap();
        assert_eq!(
            calls
                .iter()
                .map(|call| call["method"].as_str().unwrap())
                .collect::<Vec<_>>(),
            ["consent.outcomes", "consent.outcomes"]
        );
    }

    #[tokio::test]
    async fn delivered_outcomes_past_feed_retention_are_pruned_at_the_next_save() {
        let (_dir, mut rt, _) = crate::consent_test_support::runtime();
        let wire = Arc::new(Wire::default());
        // These expired records have no subject, so nothing is queued for a head.
        *wire.records.lock().unwrap() = vec![
            json!({"elicitation_id":"old-1","state":"expired"}),
            json!({"elicitation_id":"old-2","state":"expired"}),
        ];
        *wire.cursor.lock().unwrap() = 2;
        Arc::get_mut(&mut rt)
            .unwrap()
            .set_consent_transport(wire.clone());
        rt.read_consent_event(100).await.unwrap();
        let ids = |rt: &ManagerRuntime| -> Vec<String> {
            let outbox = ConsentRuntime::load(&rt.store, 0).unwrap();
            outbox
                .records
                .values()
                .filter_map(|record| record.elicitation_id.clone())
                .collect()
        };
        assert_eq!(ids(&rt), ["old-1", "old-2"]);
        *wire.records.lock().unwrap() = vec![json!({"elicitation_id":"new-1","state":"expired"})];
        *wire.cursor.lock().unwrap() = 3;
        rt.read_consent_event(100 + crate::consent_client::OUTCOME_GAP_MS)
            .await
            .unwrap();
        assert_eq!(ids(&rt), ["new-1"]);
    }

    #[tokio::test]
    async fn card_event_logs_retention_gap_but_keeps_reading() {
        let (_dir, mut rt, _) = crate::consent_test_support::runtime();
        let wire = Arc::new(Wire::default());
        Arc::get_mut(&mut rt).unwrap().set_consent_transport(wire);
        rt.read_consent_event(100).await.unwrap();
        let now = 101 + crate::consent_client::OUTCOME_GAP_MS;
        rt.read_consent_event(now).await.unwrap();
        rt.read_consent_event(now + 1).await.unwrap();
        assert_eq!(
            rt.consent
                .as_ref()
                .unwrap()
                .log_lines
                .lock()
                .unwrap()
                .as_slice(),
            ["[consent] outcome reads stopped for over 24 hours; cards settled in that gap may be missing"]
        );
        assert_eq!(
            rt.consent_client()
                .unwrap()
                .health
                .load()
                .outcome_poll
                .as_ref()
                .unwrap()
                .last_success_ms,
            now + 1
        );
    }

    fn health(rt: &ManagerRuntime, now: i64) -> HealthReport {
        let client = rt.consent_client().unwrap();
        let bus = Arc::new(std::sync::Mutex::new(crate::bus::health::BusHealth {
            consent: Some(Arc::clone(&client.health)),
            ..Default::default()
        }));
        let mut report = HealthReport::ok();
        crate::bus::health::augment(&mut report, &bus, now);
        report
    }

    fn data_version(observer: &rusqlite::Connection) -> i64 {
        observer
            .query_row("PRAGMA data_version", [], |row| row.get(0))
            .unwrap()
    }

    #[tokio::test]
    async fn absent_provider_idle_recovery_logs_once_stays_healthy_and_never_writes() {
        let (_dir, mut rt, _) = crate::consent_test_support::runtime();
        let wire = Arc::new(Wire::default());
        *wire.absent.lock().unwrap() = true;
        Arc::get_mut(&mut rt)
            .unwrap()
            .set_consent_transport(wire.clone());
        let observer = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        let before = data_version(&observer);
        // Include an outage longer than retention: absence has never established
        // a feed, so it must not invent a retention gap or touch a cursor clock.
        let now = crate::consent_client::OUTCOME_GAP_MS + 102;
        for at in [100, 101, 102, now - 1, now] {
            rt.run_consent_recovery(at).await;
        }
        let lines = rt
            .consent
            .as_ref()
            .unwrap()
            .log_lines
            .lock()
            .unwrap()
            .clone();
        let report = health(&rt, now);
        let writes = data_version(&observer) - before;
        assert_eq!(
            (lines.len(), report.status, writes),
            (1, HealthStatus::Ok, 0)
        );
        assert!(lines[0].contains("[consent] unavailable: consent_not_bound:"));
        assert!(wire.calls.lock().unwrap().is_empty());
        assert!(rt
            .store
            .load_module_config("consent_client/v1")
            .unwrap()
            .is_none());
        assert!(rt.store.load_module_config(OUTBOX_KEY).unwrap().is_none());
        assert!(rt
            .consent_client()
            .unwrap()
            .health
            .load()
            .outcome_poll
            .is_none());
    }

    #[tokio::test]
    async fn absent_provider_recovery_logs_one_recovered_transition() {
        let (_dir, mut rt, _) = crate::consent_test_support::runtime();
        let wire = Arc::new(Wire::default());
        *wire.absent.lock().unwrap() = true;
        Arc::get_mut(&mut rt)
            .unwrap()
            .set_consent_transport(wire.clone());
        rt.run_consent_recovery(100).await;
        rt.run_consent_recovery(101).await;
        *wire.absent.lock().unwrap() = false;
        for at in [102, 103, 104] {
            rt.run_consent_recovery(at).await;
        }
        let lines = rt
            .consent
            .as_ref()
            .unwrap()
            .log_lines
            .lock()
            .unwrap()
            .clone();
        assert_eq!(lines.len(), 2);
        assert!(lines[0].contains("consent_not_bound"));
        assert_eq!(lines[1], "[consent] recovered");
        assert_eq!(health(&rt, 104).status, HealthStatus::Ok);
    }

    #[tokio::test]
    async fn provider_that_has_never_served_idle_feed_logs_once_without_a_phantom_gap() {
        let (_dir, mut rt, _) = crate::consent_test_support::runtime();
        let wire = Arc::new(Wire::default());
        *wire.down.lock().unwrap() = true;
        Arc::get_mut(&mut rt)
            .unwrap()
            .set_consent_transport(wire.clone());
        let now = crate::consent_client::OUTCOME_GAP_MS + 102;
        for at in [100, 101, now] {
            rt.run_consent_recovery(at).await;
        }
        assert_eq!(health(&rt, now).status, HealthStatus::Ok);
        assert!(rt
            .consent_client()
            .unwrap()
            .health
            .load()
            .outcome_poll
            .is_none());
        assert_eq!(
            rt.consent.as_ref().unwrap().log_lines.lock().unwrap().len(),
            1
        );
        *wire.down.lock().unwrap() = false;
        rt.run_consent_recovery(now + 1).await;
        let lines = rt
            .consent
            .as_ref()
            .unwrap()
            .log_lines
            .lock()
            .unwrap()
            .clone();
        assert_eq!(lines.len(), 2);
        assert_eq!(lines[1], "[consent] recovered");
        assert_eq!(
            rt.consent_client()
                .unwrap()
                .health
                .load()
                .outcome_poll
                .as_ref()
                .unwrap()
                .last_success_ms,
            now + 1
        );
    }

    #[tokio::test]
    async fn absent_provider_with_drained_historical_feed_has_no_health_gap_or_writes() {
        let (_dir, mut rt, _) = crate::consent_test_support::runtime();
        let wire = Arc::new(Wire::default());
        *wire.absent.lock().unwrap() = true;
        Arc::get_mut(&mut rt).unwrap().set_consent_transport(wire);
        rt.consent_client()
            .unwrap()
            .update(1, |l| {
                l.generation = Some("cingulate".into());
                l.outstanding.entry("cingulate".into()).or_default();
                l.feeds.entry("cingulate".into()).or_default().insert(
                    "outcomes".into(),
                    crate::consent_client::FeedProgress {
                        safe: 4,
                        observed: 4,
                    },
                );
                l.outcome_poll = Some(OutcomePoll {
                    last_success_ms: 1,
                    cursor_start: 4,
                    cursor_end: 4,
                    owners: Vec::new(),
                });
                Ok(())
            })
            .unwrap();
        let observer = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        let before = data_version(&observer);
        let now = crate::consent_client::OUTCOME_GAP_MS + 2;
        rt.run_consent_recovery(now).await;
        assert_eq!(health(&rt, now).status, HealthStatus::Ok);
        assert_eq!(data_version(&observer), before);
        assert_eq!(
            rt.consent_client()
                .unwrap()
                .health
                .load()
                .outcome_poll
                .as_ref()
                .unwrap()
                .last_success_ms,
            1
        );
    }
}
