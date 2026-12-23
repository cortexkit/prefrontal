use std::collections::BTreeMap;

use rusqlite::{params, types::Value as SqlValue, Connection, OptionalExtension};
use serde::{de::DeserializeOwned, Deserialize, Deserializer};
use serde_json::{Map, Value};

use super::super::{
    content::Candidates, encode, error, first_send, journal, state, Baseline, CatalogFingerprints,
    FixedMemberChange, HeadDetails, HeadState, JournalEntry, JournalProjection, Outcome,
    PendingFailure, Policy, PreparedFirstSend, PreparedPlan, PreparedText, ProviderAbsence,
    ProviderDiagnostic, RefreshEffects, RefreshRequest, Reservation, ScopePark, TextSnapshot,
};
use crate::CoreStoreError;

type Object = Map<String, Value>;

#[derive(PartialEq, Eq)]
pub(super) struct Header {
    pub runner_module: String,
    pub harness: String,
    pub native_session: String,
    updated_at_ms: i64,
    plan_identity: String,
    terminal: bool,
    blocked: bool,
}

impl Header {
    pub(super) fn read(conn: &Connection, agent: &str) -> rusqlite::Result<Option<Self>> {
        // A completed agent has no conversion row. Check it first so a concurrent
        // pass never reads the legacy column after finalization drops it.
        conn.query_row(
            "SELECT b.runner_module,b.harness,b.native_session,b.updated_at_ms,b.plan_identity,
                EXISTS (SELECT 1 FROM agent a WHERE a.agent_id=b.agent_id AND a.terminal_reason IS NOT NULL),
                c.state='blocked'
             FROM runner_head_conversion_state c JOIN runner_head_binding b USING(agent_id)
             WHERE c.agent_id=?1",
            [agent],
            |r| Ok(Self {
                runner_module:r.get(0)?, harness:r.get(1)?, native_session:r.get(2)?,
                updated_at_ms:r.get(3)?, plan_identity:r.get(4)?, terminal:r.get(5)?, blocked:r.get(6)?,
            }),
        )
        .optional()
        .map(|header| header.filter(|h| !h.blocked || h.terminal))
    }
}

pub(super) struct Input {
    pub header: Header,
    payload: Option<Payload>,
}

struct Payload {
    document: SqlValue,
    inline_plan: SqlValue,
    history: Vec<Option<History>>,
}

impl Input {
    pub(super) fn read(conn: &Connection, agent: &str) -> rusqlite::Result<Option<Self>> {
        let Some(header) = Header::read(conn, agent)? else {
            return Ok(None);
        };
        let payload = if header.terminal {
            None
        } else {
            let (document, inline_plan) = conn.query_row(
                "SELECT refresh_json,plan_json FROM runner_head_binding WHERE agent_id=?1",
                [agent],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?;
            let history = conn.prepare(
                "SELECT h.generation,h.outcome,h.requested_at_ms,h.deferred_at_ms,h.policy,h.immediate,
                        h.plan_identity,h.original_send_policy,h.snapshot_id,t.text_json
                 FROM runner_head_refresh_history h LEFT JOIN runner_head_refresh_text t USING(snapshot_id)
                 WHERE h.agent_id=?1 ORDER BY h.generation",
            )?.query_map([agent], |r| {
                // Bad SQLite field types are malformed legacy data for this agent.
                let decode = || -> rusqlite::Result<_> { Ok(History {
                    generation:r.get(0)?, outcome:r.get(1)?, requested_at_ms:r.get(2)?, deferred_at_ms:r.get(3)?,
                    policy:r.get(4)?, immediate:r.get(5)?, plan_identity:r.get(6)?, original_send_policy:r.get(7)?,
                    snapshot_id:r.get(8)?, text:r.get(9)?,
                }) };
                Ok(decode().ok())
            })?.collect::<rusqlite::Result<Vec<_>>>()?;
            Some(Payload {
                document,
                inline_plan,
                history,
            })
        };
        Ok(Some(Self { header, payload }))
    }

    pub(super) fn document_unchanged(
        &self,
        conn: &Connection,
        agent: &str,
    ) -> rusqlite::Result<bool> {
        let Some(payload) = &self.payload else {
            return Ok(true);
        };
        // Some old writers did not advance updated_at_ms. Also compare the
        // bytes, without parsing JSON or reading another agent's data.
        conn.query_row(
            "SELECT refresh_json IS ?2 AND plan_json IS ?3 FROM runner_head_binding WHERE agent_id=?1",
            params![agent, payload.document, payload.inline_plan],
            |r| r.get(0),
        )
    }

    pub(super) fn prepare(&self) -> Prepared {
        let Some(payload) = &self.payload else {
            return Prepared::Discard;
        };
        match payload.prepare(&self.header.plan_identity) {
            Ok(typed) => Prepared::Import(Box::new(typed)),
            Err(_) => Prepared::Blocked,
        }
    }
}

pub(super) enum Prepared {
    Discard,
    Blocked,
    Import(Box<Typed>),
}

#[derive(Default)]
pub(super) struct Typed {
    head: HeadState,
    journal: BTreeMap<i64, JournalEntry>,
    plans: BTreeMap<i64, PreparedPlan>,
    text: BTreeMap<String, PreparedText>,
    providers: BTreeMap<String, ProviderAbsence>,
    awaited: Option<String>,
    first_send: Option<PreparedFirstSend>,
    app_server: Option<String>,
}

struct History {
    generation: i64,
    outcome: Option<Outcome>,
    requested_at_ms: Option<i64>,
    deferred_at_ms: Option<i64>,
    policy: Option<Policy>,
    immediate: i64,
    plan_identity: Option<String>,
    original_send_policy: Option<Policy>,
    snapshot_id: Option<i64>,
    text: Option<String>,
}

#[cfg(feature = "test-support")]
pub(super) fn rehearsal_prepare(
    old: &super::rehearsal::FrozenBinding,
) -> Result<(), CoreStoreError> {
    let history = old
        .history
        .iter()
        .map(|row| {
            Ok(Some(History {
                generation: serde_json::from_value(row["generation"].clone()).map_err(error)?,
                outcome: serde_json::from_value(row["outcome"].clone()).map_err(error)?,
                requested_at_ms: row["requested_at_ms"].as_i64(),
                deferred_at_ms: row["deferred_at_ms"].as_i64(),
                policy: serde_json::from_value(row["policy"].clone()).map_err(error)?,
                immediate: serde_json::from_value(row["immediate"].clone()).map_err(error)?,
                plan_identity: row["plan_identity"].as_str().map(str::to_owned),
                original_send_policy: serde_json::from_value(row["original_send_policy"].clone())
                    .map_err(error)?,
                snapshot_id: (row["has_snapshot"] == 1).then_some(1),
                text: (row["has_snapshot"] == 1).then(|| row["snapshot"].to_string()),
            }))
        })
        .collect::<Result<_, CoreStoreError>>()?;
    let payload = Payload {
        document: SqlValue::Text(old.document.to_string()),
        inline_plan: SqlValue::Text(old.plan.to_string()),
        history,
    };
    payload.prepare(&identity(&old.plan)?).map(|_| ())
}

fn present<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Value>, D::Error> {
    Value::deserialize(d).map(Some)
}

fn object<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Object>, D::Error> {
    Object::deserialize(d).map(Some)
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Document {
    generation: Option<i64>,
    plan_identity: Option<String>,
    #[serde(deserialize_with = "object")]
    plan: Option<Object>,
    outcome: Option<Outcome>,
    policy: Option<Policy>,
    original_send_policy: Option<Policy>,
    policy_escalation: Option<PolicyEscalation>,
    urgency: Option<String>,
    urgency_cause: Option<String>,
    system_note: Option<String>,
    required: Option<bool>,
    newly_required: Option<bool>,
    refetch: Option<Vec<String>>,
    flush: Option<bool>,
    reply: Option<Object>,
    refused_runner_capabilities: Option<Vec<String>>,
    policy_outcome: Option<Object>,
    flush_outcome: Option<Object>,
    flush_complete: Option<bool>,
    requested_at_ms: Option<i64>,
    deferred_at_ms: Option<i64>,
    removed_tools: Option<Vec<(String, String)>>,
    provider_fingerprints: Option<CatalogFingerprints>,
    system_text: Option<Vec<Value>>,
    system_text_unavailable: Option<bool>,

    accepted_plans: Option<BTreeMap<i64, Object>>,
    accepted_fingerprints: Option<BTreeMap<i64, CatalogFingerprints>>,
    applied_plan: Option<Object>,
    applied_plan_assumed: Option<bool>,
    applied_generation: Option<i64>,
    #[serde(rename = "history")]
    _history: Option<Vec<Object>>,
    #[serde(rename = "history_pending")]
    _history_pending: Option<Object>,

    baseline: Option<Baseline>,
    observed_generation: Option<i64>,
    pending_failure: Option<PendingFailure>,
    applied_provider_fingerprints: Option<CatalogFingerprints>,
    required_generation: Option<i64>,
    unapplied_since_ms: Option<i64>,
    system_text_deferred_since_ms: Option<i64>,
    returned_to_applied_generation: Option<i64>,
    catalog_change_generation: Option<i64>,
    catalog_change_since_ms: Option<i64>,
    checked_at_ms: Option<i64>,
    fixed_member: Option<String>,
    fixed_member_since_ms: Option<i64>,
    fixed_member_changes: Option<BTreeMap<String, FixedMemberChange>>,
    fixed_member_outcome: Option<String>,
    rejected_plan_identity: Option<String>,
    #[serde(deserialize_with = "present")]
    applied_system_text: Option<Value>,
    system_text_fetch_failed: Option<bool>,
    system_text_fetch_error: Option<Object>,
    system_text_fetch_micros: Option<u64>,
    schema_change_attempts: Option<BTreeMap<String, Option<String>>>,
    scope_park: Option<ScopePark>,

    awaiting_first_send: Option<String>,
    #[serde(deserialize_with = "object")]
    first_send: Option<Object>,
    app_server: Option<Object>,
    provider_absent_since_ms: Option<BTreeMap<String, i64>>,
    provider_refresh_diagnostics: Option<BTreeMap<String, ProviderDiagnostic>>,
}

#[derive(Deserialize)]
struct PolicyEscalation {
    previous_policy: Policy,
}

fn decode<T: DeserializeOwned>(value: &SqlValue) -> Result<T, CoreStoreError> {
    match value {
        SqlValue::Text(text) => serde_json::from_str(text).map_err(error),
        _ => Err(error("invalid legacy runner-head JSON storage type")),
    }
}

fn generation(value: i64) -> Result<i64, CoreStoreError> {
    if value < 0 {
        Err(error("negative legacy runner-head generation"))
    } else {
        Ok(value)
    }
}

fn identity(plan: &Value) -> Result<String, CoreStoreError> {
    prefrontal_core::rfc8785::canonical_digest(plan).map_err(error)
}

impl Payload {
    fn prepare(&self, binding_identity: &str) -> Result<Typed, CoreStoreError> {
        if !matches!(&self.document, SqlValue::Text(text) if text.trim_start().starts_with('{')) {
            return Err(error("legacy runner-head document is not an object"));
        }
        let mut old: Document = decode(&self.document)?;
        let inline_plan = Value::Object(decode(&self.inline_plan)?);
        let mut typed = Typed::default();
        for row in &self.history {
            let row = row
                .as_ref()
                .ok_or_else(|| error("invalid legacy journal row"))?;
            typed.add_history(row)?;
        }

        let active = old.generation.map(generation).transpose()?;
        if let Some(g) = active {
            let archived = typed.journal.remove(&g).and_then(|row| row.archived);
            if archived
                .as_ref()
                .is_some_and(|row| row.plan_identity != old.plan_identity)
            {
                return Err(error(
                    "legacy history and active attempt disagree on plan identity",
                ));
            }
            let plan = Value::Object(
                old.plan
                    .take()
                    .ok_or_else(|| error("active attempt has no plan"))?,
            );
            let outcome = old
                .outcome
                .ok_or_else(|| error("active attempt has no outcome"))?;
            if outcome == Outcome::Unknown && old.policy.is_none() {
                return Err(error("uncertain active attempt has no replay policy"));
            }
            let plan_identity = old
                .plan_identity
                .take()
                .map_or_else(|| identity(&plan), Ok)?;
            let snapshot = match old.system_text.take() {
                Some(items) => typed.add_text(&items)?,
                None if old.system_text_unavailable == Some(true) => TextSnapshot::Unavailable,
                None => TextSnapshot::Absent,
            };
            let mut row = JournalEntry {
                generation: g,
                plan_identity: Some(plan_identity.clone()),
                request: Some(RefreshRequest {
                    option_only: None,
                    urgency: old.urgency.take(),
                    urgency_cause: old.urgency_cause.take(),
                    system_note: old.system_note.take(),
                    required: old.required,
                    newly_required: old.newly_required,
                    refetch: old.refetch.take(),
                    flush: old.flush,
                    internal_only_fallback: None,
                }),
                policy: old.policy,
                original_send_policy: old.original_send_policy,
                previous_policy: old.policy_escalation.take().map(|p| p.previous_policy),
                fingerprints: old.provider_fingerprints.take(),
                snapshot,
                outcome: Some(outcome),
                effects: RefreshEffects {
                    reply: old.reply.take().map(Value::Object),
                    refused_runner_capabilities: old
                        .refused_runner_capabilities
                        .take()
                        .map(Value::from),
                    policy_outcome: old.policy_outcome.take().map(Value::Object),
                    flush_outcome: old.flush_outcome.take().map(Value::Object),
                    flush_complete: old.flush_complete,
                },
                requested_at_ms: old.requested_at_ms,
                deferred_at_ms: old.deferred_at_ms,
                removed_tools: old.removed_tools.take(),
                archived,
                ..JournalEntry::default()
            };
            row.update_immediate();
            typed.journal.insert(g, row);
            typed.add_plan(g, PreparedPlan::new(&plan_identity, &plan)?)?;
            typed.head.reservation = Some(Reservation {
                generation: g,
                outcome,
            });
        } else if old.plan.is_some() || old.outcome.is_some() {
            return Err(error("legacy attempt has no generation"));
        }

        for (key, plan) in old.accepted_plans.take().unwrap_or_default() {
            typed.add_accepted_plan(generation(key)?, Value::Object(plan), active)?;
        }
        let applied = old
            .applied_generation
            .map(generation)
            .transpose()?
            .unwrap_or(0);
        let assumed = old.applied_plan_assumed == Some(true);
        let have_applied = old.applied_plan.is_some() && !assumed;
        if let Some(plan) = old.applied_plan.take().filter(|_| !assumed) {
            typed.add_accepted_plan(applied, Value::Object(plan), active)?;
        }
        if active.is_none() {
            typed.ensure_accepted_row(0, binding_identity.to_owned(), active);
            typed.add_plan(0, PreparedPlan::new(binding_identity, &inline_plan)?)?;
        }
        for (key, fingerprints) in old.accepted_fingerprints.take().unwrap_or_default() {
            if let Some(row) = typed.journal.get_mut(&generation(key)?) {
                row.fingerprints.get_or_insert(fingerprints);
            }
        }
        typed.head.details = old.head_details();
        typed.head.details.applied_plan_unknown = assumed || (active.is_some() && !have_applied);
        if !typed.head.details.applied_plan_unknown {
            typed.head.applied_ref = if have_applied { Some(applied) } else { Some(0) };
        }
        typed.head.applied_system_text = match old.applied_system_text {
            None => TextSnapshot::Absent,
            Some(Value::Null) => TextSnapshot::Unavailable,
            Some(Value::Array(items)) => typed.add_text(&items)?,
            _ => return Err(error("invalid legacy applied system-text snapshot")),
        };
        typed.awaited = old.awaiting_first_send;
        if let Some(fields) = old.first_send {
            let request = Value::Object(fields);
            let plan_identity = identity(&request["plan"])?;
            typed.first_send = Some(PreparedFirstSend::new(&plan_identity, &request)?);
        }
        typed.app_server = old
            .app_server
            .as_ref()
            .map(encode)
            .transpose()
            .map_err(error)?;
        for (provider, since) in old.provider_absent_since_ms.unwrap_or_default() {
            typed.providers.entry(provider).or_default().absent_since_ms = Some(since);
        }
        for (provider, diagnostics) in old.provider_refresh_diagnostics.unwrap_or_default() {
            typed.providers.entry(provider).or_default().diagnostics = Some(diagnostics);
        }
        Ok(typed)
    }
}

impl Document {
    fn head_details(&mut self) -> HeadDetails {
        HeadDetails {
            baseline: self.baseline.take(),
            observed_generation: self.observed_generation,
            pending_failure: self.pending_failure.take(),
            applied_provider_fingerprints: self.applied_provider_fingerprints.take(),
            required_generation: self.required_generation,
            unapplied_since_ms: self.unapplied_since_ms,
            next_view_policy: None,
            system_text_deferred_since_ms: self.system_text_deferred_since_ms,
            returned_to_applied_generation: self.returned_to_applied_generation,
            catalog_change_generation: self.catalog_change_generation,
            catalog_change_since_ms: self.catalog_change_since_ms,
            checked_at_ms: self.checked_at_ms,
            fixed_member: self.fixed_member.take(),
            fixed_member_since_ms: self.fixed_member_since_ms,
            fixed_member_changes: self.fixed_member_changes.take(),
            fixed_member_outcome: self.fixed_member_outcome.take(),
            rejected_plan_identity: self.rejected_plan_identity.take(),
            system_text_fetch_failed: self.system_text_fetch_failed,
            system_text_fetch_error: self.system_text_fetch_error.take().map(Value::Object),
            system_text_fetch_micros: self.system_text_fetch_micros,
            schema_change_attempts: self.schema_change_attempts.take(),
            scope_park: self.scope_park.take(),
            applied_plan_unknown: false,
        }
    }
}

impl Typed {
    fn add_history(&mut self, old: &History) -> Result<(), CoreStoreError> {
        let generation = generation(old.generation)?;
        let snapshot = match (old.snapshot_id, &old.text) {
            (None, None) => TextSnapshot::Absent,
            (Some(_), Some(text)) => {
                match serde_json::from_str::<Option<Vec<Value>>>(text).map_err(error)? {
                    Some(items) => self.add_text(&items)?,
                    None => TextSnapshot::Unavailable,
                }
            }
            _ => return Err(error("legacy history snapshot is missing")),
        };
        let immediate = match old.immediate {
            0 => false,
            1 => true,
            _ => return Err(error("invalid legacy history immediate flag")),
        };
        let projection = JournalProjection {
            plan_identity: old.plan_identity.clone(),
            outcome: old.outcome,
            policy: old.policy,
            original_send_policy: old.original_send_policy,
            immediate,
            requested_at_ms: old.requested_at_ms,
            deferred_at_ms: old.deferred_at_ms,
            snapshot: snapshot.clone(),
        };
        self.journal.insert(
            generation,
            JournalEntry {
                generation,
                plan_identity: old.plan_identity.clone(),
                outcome: old.outcome,
                policy: old.policy,
                original_send_policy: old.original_send_policy,
                immediate,
                requested_at_ms: old.requested_at_ms,
                deferred_at_ms: old.deferred_at_ms,
                snapshot,
                archived: Some(projection),
                ..JournalEntry::default()
            },
        );
        Ok(())
    }

    fn add_text(&mut self, items: &[Value]) -> Result<TextSnapshot, CoreStoreError> {
        let text = PreparedText::new(items)?;
        let snapshot = text.snapshot();
        self.text.entry(text.key().to_owned()).or_insert(text);
        Ok(snapshot)
    }

    fn add_accepted_plan(
        &mut self,
        g: i64,
        plan: Value,
        active: Option<i64>,
    ) -> Result<(), CoreStoreError> {
        let identity = match self
            .journal
            .get(&g)
            .and_then(|row| row.plan_identity.clone())
        {
            Some(identity) => identity,
            None => identity(&plan)?,
        };
        self.ensure_accepted_row(g, identity.clone(), active);
        self.add_plan(g, PreparedPlan::new(&identity, &plan)?)
    }

    fn ensure_accepted_row(&mut self, g: i64, identity: String, active: Option<i64>) {
        let row = self.journal.entry(g).or_insert_with(|| JournalEntry {
            generation: g,
            plan_identity: Some(identity),
            ..JournalEntry::default()
        });
        // A saved accepted plan can prove acceptance after history recorded an
        // uncertain outcome. Keep that original outcome in the history entry.
        if active != Some(g) {
            row.outcome = Some(Outcome::Accepted);
        }
    }

    fn add_plan(&mut self, g: i64, plan: PreparedPlan) -> Result<(), CoreStoreError> {
        if self
            .plans
            .get(&g)
            .is_some_and(|previous| previous.key() != plan.key())
        {
            return Err(error("legacy plan sources disagree on content key"));
        }
        self.journal
            .get_mut(&g)
            .expect("plan has a journal row")
            .plan_key = Some(plan.key().to_owned());
        self.plans.entry(g).or_insert(plan);
        Ok(())
    }

    pub(super) fn insert(&self, conn: &Connection, agent: &str) -> rusqlite::Result<()> {
        let mut candidates = Candidates::default();
        for plan in self.plans.values() {
            plan.insert(conn)?;
            candidates.plan(Some(plan.key().to_owned()));
        }
        for text in self.text.values() {
            text.insert(conn)?;
            candidates.snapshot(&text.snapshot());
        }
        state::insert(conn, agent, &self.head)?;
        for row in self.journal.values() {
            journal::insert(conn, agent, row)?;
        }
        if let Some(identity) = self.awaited.as_deref() {
            first_send::put_awaited(conn, agent, identity)?;
        }
        if let Some(request) = &self.first_send {
            first_send::put_request(conn, agent, request)?;
            candidates.plan(Some(request.plan().key().to_owned()));
        }
        if let Some(app_server) = &self.app_server {
            first_send::put_app_server(conn, agent, app_server)?;
        }
        for (provider, absence) in &self.providers {
            state::write_provider(conn, agent, provider, absence)?;
        }
        candidates.collect(conn)
    }
}
