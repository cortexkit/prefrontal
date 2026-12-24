//! In-memory custody and composition for the cross-module status line.
//!
//! Publishers retain ownership of their wording. This module validates
//! inputs, assigns connection epochs, applies revision/TTL ordering, and joins
//! current segments without persisting them.

use prefrontal_core::held_memory::HeldBytes;
use std::collections::{HashMap, HashSet, VecDeque};
use std::hash::Hash;
use std::sync::RwLock;

use prefrontal_core::failure_detail::render_failure_detail;
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub const DEFAULT_LINE_CAP: usize = 200;
pub const STATUS_TEXT_CAP: usize = 200;

const STATUS_STAMP_MIN_INTERVAL_MS: u64 = 60_000;
const COMPLETED_DECISION_CAP: usize = 4_096;
const REVIEW_STATUS_GRACE_MS: i64 = 2 * 60 * 60 * 1_000;
/// How long state keyed by a session, a read scope or a publisher connection
/// survives without activity. Nothing tells the holder that a session ended or
/// a route closed, so without an age limit these maps grow for the life of the
/// daemon, one entry per session, polled scope and reconnect. A day is far past
/// any in-flight message and any publisher's "is anyone reading" threshold,
/// so forgetting after it changes no live answer.
const IDLE_STATE_RETENTION_MS: u64 = 24 * 60 * 60 * 1_000;
/// Minimum gap between two sweeps for idle state. A sweep walks every entry, so
/// it runs at most once a minute on a write path rather than on every call.
const IDLE_SWEEP_INTERVAL_MS: u64 = 60_000;

pub fn unreviewed_delivery_status_token(count: usize) -> String {
    if count == 0 {
        String::new()
    } else {
        format!("WK R{count}")
    }
}

pub fn agent_review_status_token(
    store: &prefrontal_core_store::AlfonsoCoreStore,
    agent: &str,
    now_ms: u64,
) -> Result<String, String> {
    // The token deliberately trails the waiting list by the grace window. Both
    // use the same launch-owner selection, so the token never counts hidden rows.
    let cutoff = i64::try_from(now_ms)
        .unwrap_or(i64::MAX)
        .saturating_sub(REVIEW_STATUS_GRACE_MS);
    store
        .waiting_work_count(agent, cutoff)
        .map(unreviewed_delivery_status_token)
}

pub fn append_status_part(mut line: String, token: &str) -> String {
    if !token.is_empty() {
        if !line.is_empty() {
            line.push_str(" • ");
        }
        line.push_str(token);
    }
    line
}

/// Append pending digest counts in alphabetical group/tag order so unchanged
/// items keep identical prompt bytes, regardless of flow insertion order.
pub fn append_flow_status_counts(existing: String, counts: &[(String, String, i64)]) -> String {
    let mut groups =
        std::collections::BTreeMap::<&str, std::collections::BTreeMap<&str, i64>>::new();
    for (group, tag, count) in counts {
        // Core's GitHub event consumer already supplies GH counts in the existing
        // text. Keep those counts authoritative until that consumer is removed,
        // rather than double-counting notifications also emitted as flow digests.
        // The same precedence applies to any group already present in the text.
        if *count > 0 && !existing.split_whitespace().any(|token| token == group) {
            *groups.entry(group).or_default().entry(tag).or_default() += count;
        }
    }
    let mut segments = Vec::new();
    if !existing.is_empty() {
        segments.push(existing);
    }
    for (group, tags) in groups {
        let tokens = tags
            .into_iter()
            .map(|(tag, count)| format!("{tag}{count}"))
            .collect::<Vec<_>>();
        segments.push(format!("{group} {}", tokens.join(" ")));
    }
    segments.join(" ")
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum StatusConnectionId {
    Internal(String),
}

impl StatusConnectionId {
    pub fn new(id: impl Into<String>) -> Self {
        Self::Internal(id.into())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StatusLineError {
    pub code: &'static str,
    pub message: String,
}

impl StatusLineError {
    fn invalid(message: impl Into<String>) -> Self {
        Self {
            code: "invalid_request",
            message: message.into(),
        }
    }
}

#[derive(Debug, Clone)]
struct PublishParams {
    module: String,
    scope: String,
    text: String,
    ttl_ms: u64,
    revision: u64,
    epoch: Option<u64>,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct PublishAck {
    pub epoch: u64,
    pub accepted_revision: u64,
    /// When a reader last asked for the published scope's line, or None if
    /// nothing has read it in this process. A live route proves a publisher,
    /// not a reader: on a host where nothing reads the holder, a publisher that
    /// hides its own bar because its route is up leaves no bar at all. The publisher decides
    /// from this whether anyone is showing what it publishes.
    pub last_read_at_ms: Option<u64>,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct StatusSegment {
    pub module: String,
    pub scope: String,
    pub text: String,
}
prefrontal_core::held_bytes!(serialized: StatusSegment);

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct StatusLine {
    pub line: String,
    pub segments: Vec<StatusSegment>,
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct AskFiledParams {
    session_id: String,
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct TurnCompleteParams {
    session_id: String,
    message_id: String,
    part_id: String,
    text: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case")]
enum StatusStampParams {
    AskFiled(AskFiledParams),
    TurnComplete(TurnCompleteParams),
}

/// The scopes a head's status line is composed from: everything published
/// globally plus everything published for the head's project root.
pub fn head_status_scopes(project_root: &str) -> Vec<String> {
    vec!["global".to_owned(), format!("project:{project_root}")]
}

/// The earliest moment a head last shown a line at `shown_at_ms` may be shown
/// a different one.
pub fn next_line_change_at(shown_at_ms: u64) -> u64 {
    shown_at_ms.saturating_add(STATUS_STAMP_MIN_INTERVAL_MS)
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
struct AskFiledReply {
    acknowledged: bool,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
struct TurnCompleteReply {
    has_final_user_question: bool,
    record_question_leak: bool,
    question_leak_id: Option<String>,
    observed_at_ms: u64,
    duplicate: bool,
    decision_id: String,
}
prefrontal_core::held_bytes!(serialized: TurnCompleteReply);

#[derive(Debug, Clone)]
struct CompletedTurnDecision {
    input: TurnCompleteParams,
    reply: TurnCompleteReply,
}
prefrontal_core::held_bytes!(CompletedTurnDecision { reply });

#[derive(Debug, Clone)]
struct HeldSegment {
    segment: StatusSegment,
    epoch: u64,
    revision: u64,
    expires_at_ms: u64,
}
prefrontal_core::held_bytes!(HeldSegment { segment });

/// A publisher connection's epoch and when it last published, so a connection
/// that has gone quiet can be forgotten (see [`HolderState::sweep_idle`]).
#[derive(Debug, Clone, Copy)]
struct ConnectionEpoch {
    epoch: u64,
    last_published_at_ms: u64,
}

/// Completed decisions bounded at [`COMPLETED_DECISION_CAP`], evicting the
/// oldest insertion first. A plain `HashMap` evicted whichever key its iterator
/// yielded first, which could drop the decision just recorded while keeping one
/// from hours ago, so a prompt replay would be decided a second time.
#[derive(Debug)]
struct DecisionCache<K, V> {
    entries: HashMap<K, V>,
    /// Keys in insertion order. Entries leave only through eviction, so this
    /// holds exactly the keys of `entries`.
    order: VecDeque<K>,
}

impl<K: prefrontal_core::held_memory::HeldBytes, V: prefrontal_core::held_memory::HeldBytes>
    prefrontal_core::held_memory::HeldBytes for DecisionCache<K, V>
{
    fn held_bytes(&self, meter: &mut prefrontal_core::held_memory::Meter) -> usize {
        self.entries.held_bytes(meter) + self.order.held_bytes(meter)
    }
}

impl<K, V> Default for DecisionCache<K, V> {
    fn default() -> Self {
        Self {
            entries: HashMap::new(),
            order: VecDeque::new(),
        }
    }
}

impl<K: Clone + Eq + Hash, V> DecisionCache<K, V> {
    fn get(&self, key: &K) -> Option<&V> {
        self.entries.get(key)
    }

    fn insert(&mut self, key: K, value: V) {
        if let Some(existing) = self.entries.get_mut(&key) {
            *existing = value;
            return;
        }
        while self.entries.len() >= COMPLETED_DECISION_CAP {
            let Some(oldest) = self.order.pop_front() else {
                break;
            };
            self.entries.remove(&oldest);
        }
        self.order.push_back(key.clone());
        self.entries.insert(key, value);
    }
}

#[derive(Debug, Default)]
struct HolderState {
    next_epoch: u64,
    connection_epochs: HashMap<StatusConnectionId, ConnectionEpoch>,
    /// Held segments bucketed by scope, then module, so a poll only visits
    /// the scopes it requests instead of scanning all retained scopes.
    segments: HashMap<String, HashMap<String, HeldSegment>>,
    /// Sessions that filed an ask in the current turn, with when they filed it.
    asks_filed_by_session: HashMap<String, u64>,
    completed_turn_decisions: DecisionCache<(String, String), CompletedTurnDecision>,
    /// Earliest time the next idle sweep may run; 0 until the first sweep.
    next_sweep_at_ms: u64,
}
prefrontal_core::held_bytes!(HolderState {
    segments,
    asks_filed_by_session,
    completed_turn_decisions
});

impl HolderState {
    /// Forget state that has seen no activity for [`IDLE_STATE_RETENTION_MS`].
    /// Runs on write paths, which already hold the exclusive lock, at most once
    /// per [`IDLE_SWEEP_INTERVAL_MS`].
    ///
    /// - A segment is dropped a retention period after it expired. Until then it
    ///   still carries its (epoch, revision), so a late publish with an older
    ///   revision is refused rather than shown.
    /// - A connection's epoch is dropped once it has not published for a
    ///   retention period and no held segment carries its epoch. If that
    ///   connection publishes again it receives a new, newest epoch; a day of
    ///   silence is far past any late in-flight message the epoch order guards
    ///   against.
    /// - An ask filed by a session whose turn never completed is dropped a
    ///   retention period after it was filed.
    fn sweep_idle(&mut self, now_ms: u64) {
        if now_ms < self.next_sweep_at_ms {
            return;
        }
        self.next_sweep_at_ms = now_ms.saturating_add(IDLE_SWEEP_INTERVAL_MS);
        let Some(cutoff) = now_ms.checked_sub(IDLE_STATE_RETENTION_MS) else {
            return;
        };
        self.segments.retain(|_, bucket| {
            bucket.retain(|_, held| held.expires_at_ms > cutoff);
            !bucket.is_empty()
        });
        let held_epochs = self
            .segments
            .values()
            .flat_map(HashMap::values)
            .map(|held| held.epoch)
            .collect::<HashSet<_>>();
        self.connection_epochs.retain(|_, connection| {
            connection.last_published_at_ms > cutoff || held_epochs.contains(&connection.epoch)
        });
        self.asks_filed_by_session
            .retain(|_, filed_at_ms| *filed_at_ms > cutoff);
    }
}

/// When each scope was last read, and when the next idle sweep may run.
#[derive(Debug, Default)]
struct ReadClock {
    by_scope: HashMap<String, u64>,
    next_sweep_at_ms: u64,
}

impl ReadClock {
    /// Forget scopes no reader has named for [`IDLE_STATE_RETENTION_MS`], at most
    /// once per [`IDLE_SWEEP_INTERVAL_MS`]. A publish for a forgotten scope
    /// reports no read, the same answer a publisher draws from a day-old read.
    fn sweep_idle(&mut self, now_ms: u64) {
        if now_ms < self.next_sweep_at_ms {
            return;
        }
        self.next_sweep_at_ms = now_ms.saturating_add(IDLE_SWEEP_INTERVAL_MS);
        if let Some(cutoff) = now_ms.checked_sub(IDLE_STATE_RETENTION_MS) {
            self.by_scope.retain(|_, read_at_ms| *read_at_ms > cutoff);
        }
    }
}

#[derive(Debug)]
pub struct StatusLineHolder {
    pub presence: std::sync::Arc<crate::presence::Presence>,
    /// Whether status lines carry the user's presence segment (`U:C*` and the
    /// like). Heads learn what that segment means from the head persona, so it
    /// stays off until the persona that explains it is active; push routing
    /// reads presence either way.
    show_presence: std::sync::atomic::AtomicBool,
    /// Test-only instrument: buckets `line` visited, so the lookup-work pin
    /// reads what the read path did rather than the storage shape.
    #[cfg(test)]
    buckets_visited: std::sync::atomic::AtomicUsize,
    state: RwLock<HolderState>,
    /// Last `line` read per scope, kept apart from `state` so a read never
    /// takes the publishers' write lock. Only scopes some reader named are
    /// here, so it grows with readers, not with every published scope, and a
    /// scope no reader has named for a day is forgotten.
    last_read_by_scope: std::sync::Mutex<ReadClock>,
    line_cap: usize,
    /// Signals a change to live segment text or a presence notification. One
    /// stored permit is enough: a reader can recompose with the latest inputs.
    changed: tokio::sync::Notify,
}

impl StatusLineHolder {
    pub fn held_memory(&self, report: &mut prefrontal_core::held_memory::HeldReport) {
        report.measured("wake.status_line", &self.state, |state, meter| {
            let entries = state.segments.len()
                + state.asks_filed_by_session.len()
                + state.completed_turn_decisions.entries.len();
            (entries, state.held_bytes(meter))
        });
        report.measured(
            "wake.status_line_reads",
            &self.last_read_by_scope,
            |clock, meter| (clock.by_scope.len(), clock.by_scope.held_bytes(meter)),
        );
    }
}

impl Default for StatusLineHolder {
    fn default() -> Self {
        Self::with_line_cap(DEFAULT_LINE_CAP)
    }
}

impl StatusLineHolder {
    pub fn with_line_cap(line_cap: usize) -> Self {
        Self {
            presence: Default::default(),
            show_presence: std::sync::atomic::AtomicBool::new(false),
            #[cfg(test)]
            buckets_visited: std::sync::atomic::AtomicUsize::new(0),
            state: RwLock::new(HolderState::default()),
            last_read_by_scope: std::sync::Mutex::new(ReadClock::default()),
            line_cap,
            changed: tokio::sync::Notify::new(),
        }
    }

    /// Wait for a status text or presence notification, including one already pending.
    pub async fn changed(&self) {
        self.changed.notified().await;
    }

    pub fn stamp_json(&self, params: Value, now_ms: u64) -> Result<Value, StatusLineError> {
        let params: StatusStampParams = serde_json::from_value(params).map_err(|error| {
            StatusLineError::invalid(format!("invalid status.stamp params: {error}"))
        })?;
        let result = match params {
            StatusStampParams::AskFiled(params) => {
                validate_identity("session_id", &params.session_id)?;
                let mut state = self.state.write().expect("status line holder poisoned");
                state.sweep_idle(now_ms);
                state
                    .asks_filed_by_session
                    .insert(params.session_id, now_ms);
                serde_json::to_value(AskFiledReply { acknowledged: true })
            }
            StatusStampParams::TurnComplete(params) => {
                serde_json::to_value(self.evaluate_turn(params, now_ms)?)
            }
        };
        result.map_err(|error| StatusLineError {
            code: "encode_failed",
            message: error.to_string(),
        })
    }

    pub fn publish_segment(
        &self,
        connection: &StatusConnectionId,
        module: impl Into<String>,
        scope: impl Into<String>,
        text: impl Into<String>,
        ttl_ms: u64,
        revision: u64,
        epoch: Option<u64>,
        now_ms: u64,
    ) -> Result<PublishAck, StatusLineError> {
        self.publish(
            connection,
            PublishParams {
                module: module.into(),
                scope: scope.into(),
                text: text.into(),
                ttl_ms,
                revision,
                epoch,
            },
            now_ms,
        )
    }

    pub fn line(&self, scopes: &[String], now_ms: u64) -> Result<StatusLine, StatusLineError> {
        for scope in scopes {
            validate_scope(scope)?;
        }
        let selected = scopes.iter().map(String::as_str).collect::<HashSet<_>>();
        {
            let mut reads = self
                .last_read_by_scope
                .lock()
                .expect("status line read clock poisoned");
            for scope in &selected {
                reads.by_scope.insert((*scope).to_owned(), now_ms);
            }
            reads.sweep_idle(now_ms);
        }
        // Readers share the lock and hold it only long enough to
        // clone the selected raw segments; sanitizing, sorting, and composing
        // happen after the guard is dropped, and publishers alone take it
        // exclusively. Only the requested scopes' buckets are visited.
        let mut segments = {
            let state = self.state.read().expect("status line holder poisoned");
            selected
                .iter()
                .filter_map(|scope| state.segments.get(*scope))
                .inspect(|_| {
                    #[cfg(test)]
                    self.buckets_visited
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                })
                .flat_map(|bucket| bucket.values())
                .filter(|held| held.expires_at_ms > now_ms)
                .map(|held| held.segment.clone())
                .collect::<Vec<_>>()
        };
        for segment in &mut segments {
            segment.text = render_failure_detail(&segment.text);
        }
        segments.sort_by(|left, right| {
            left.module
                .starts_with("flow:")
                .cmp(&right.module.starts_with("flow:"))
                .then_with(|| left.module.cmp(&right.module))
                .then_with(|| scope_sort_key(&left.scope).cmp(&scope_sort_key(&right.scope)))
                .then_with(|| left.scope.cmp(&right.scope))
        });

        let mut line = String::new();
        let mut previous_module: Option<&str> = None;
        for segment in segments.iter().filter(|segment| !segment.text.is_empty()) {
            // The module id keys supersede/sort but never renders: publishers
            // self-label their text ("GH NI3"), so showing it too would label
            // the segment twice. Same-module scopes still join with a
            // mid-dot so a project segment reads beside its global sibling.
            let rendered = if segment.module.starts_with("flow:") {
                segment.text.chars().take(40).collect::<String>()
            } else {
                segment.text.clone()
            };
            // Same-module scopes join with a mid-dot; the module boundary is
            // a bullet so a foreign publisher's block reads as its own unit
            // ("AFT ... | ... T0 \u{2022} GH NI3" - the AFT segment keeps its
            // internal pipes, the bullet marks where its bytes end).
            let separator = if line.is_empty() {
                ""
            } else if previous_module == Some(segment.module.as_str()) {
                " \u{00b7} "
            } else {
                " \u{2022} "
            };
            previous_module = Some(segment.module.as_str());
            let next_len = line
                .chars()
                .count()
                .saturating_add(separator.chars().count())
                .saturating_add(rendered.chars().count());
            if next_len > self.line_cap {
                break;
            }
            line.push_str(separator);
            line.push_str(&rendered);
        }

        Ok(StatusLine { line, segments })
    }

    fn evaluate_turn(
        &self,
        params: TurnCompleteParams,
        now_ms: u64,
    ) -> Result<TurnCompleteReply, StatusLineError> {
        validate_identity("session_id", &params.session_id)?;
        validate_identity("message_id", &params.message_id)?;
        validate_identity("part_id", &params.part_id)?;
        let request_id = format!("{}-{}", params.message_id, params.part_id);
        let key = (params.session_id.clone(), request_id.clone());
        let decision_id = format!("turn:{}:{request_id}", params.session_id);
        let mut state = self.state.write().expect("status line holder poisoned");
        state.sweep_idle(now_ms);
        if let Some(completed) = state.completed_turn_decisions.get(&key) {
            if completed.input != params {
                return Err(StatusLineError {
                    code: "conflicting_stamp",
                    message: format!(
                        "status.stamp turn '{}' was replayed with conflicting text",
                        key.1
                    ),
                });
            }
            return Ok(TurnCompleteReply {
                has_final_user_question: completed.reply.has_final_user_question,
                record_question_leak: false,
                question_leak_id: None,
                observed_at_ms: completed.reply.observed_at_ms,
                duplicate: true,
                decision_id: completed.reply.decision_id.clone(),
            });
        }

        let ask_filed = state
            .asks_filed_by_session
            .remove(&params.session_id)
            .is_some();
        let has_final_user_question = has_turn_final_user_question(&params.text);
        let record_question_leak = !ask_filed && has_final_user_question;
        let question_leak_id = record_question_leak.then(|| {
            format!(
                "question-leak-{}-{}",
                safe_id(&params.message_id),
                safe_id(&params.part_id)
            )
        });
        let reply = TurnCompleteReply {
            has_final_user_question,
            record_question_leak,
            question_leak_id,
            observed_at_ms: now_ms,
            duplicate: false,
            decision_id,
        };
        state.completed_turn_decisions.insert(
            key,
            CompletedTurnDecision {
                input: params,
                reply: reply.clone(),
            },
        );
        Ok(reply)
    }

    fn publish(
        &self,
        connection: &StatusConnectionId,
        params: PublishParams,
        now_ms: u64,
    ) -> Result<PublishAck, StatusLineError> {
        validate_module(&params.module)?;
        self.publish_validated(connection, params, now_ms)
    }

    pub fn publish_flow_segment(
        &self,
        flow_id: &str,
        scope: String,
        text: String,
        ttl_ms: u64,
        revision: u64,
        now_ms: u64,
    ) -> Result<PublishAck, StatusLineError> {
        if flow_id.is_empty()
            || flow_id.chars().count() > 128
            || flow_id.chars().any(char::is_control)
        {
            return Err(StatusLineError::invalid("invalid flow id"));
        }
        let module = format!("flow:{flow_id}");
        self.publish_validated(
            &StatusConnectionId::Internal(module.clone()),
            PublishParams {
                module,
                scope,
                text,
                ttl_ms,
                revision,
                epoch: None,
            },
            now_ms,
        )
    }

    pub fn presence_changed(&self) {
        self.changed.notify_one();
    }

    /// Turn on the presence segment in status lines. Call it once the active
    /// head persona explains the segment.
    pub fn show_presence_in_status(&self) {
        self.show_presence
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }

    fn presence_segment(&self, agent: Option<&str>, now_ms: u64) -> Option<String> {
        if !self
            .show_presence
            .load(std::sync::atomic::Ordering::Relaxed)
        {
            return None;
        }
        self.presence
            .segment(agent.unwrap_or_default(), now_ms as i64)
    }

    pub fn append_presence(&self, mut line: String, agent: Option<&str>, now_ms: u64) -> String {
        if let Some(segment) = self.presence_segment(agent, now_ms) {
            if !line.is_empty() {
                line.push_str(" • ");
            }
            line.push_str(&segment);
        }
        line
    }

    fn publish_validated(
        &self,
        connection: &StatusConnectionId,
        params: PublishParams,
        now_ms: u64,
    ) -> Result<PublishAck, StatusLineError> {
        validate_scope(&params.scope)?;
        if params.text.chars().count() > STATUS_TEXT_CAP {
            return Err(StatusLineError::invalid(format!(
                "status text exceeds the {STATUS_TEXT_CAP}-character ingest cap"
            )));
        }

        let last_read_at_ms = self
            .last_read_by_scope
            .lock()
            .expect("status line read clock poisoned")
            .by_scope
            .get(&params.scope)
            .copied();
        let mut state = self.state.write().expect("status line holder poisoned");
        state.sweep_idle(now_ms);
        let connection_epoch = match state.connection_epochs.get_mut(connection) {
            Some(known) => {
                known.last_published_at_ms = now_ms;
                known.epoch
            }
            None => {
                state.next_epoch = state.next_epoch.saturating_add(1);
                let epoch = state.next_epoch;
                state.connection_epochs.insert(
                    connection.clone(),
                    ConnectionEpoch {
                        epoch,
                        last_published_at_ms: now_ms,
                    },
                );
                epoch
            }
        };
        // The echo is convergence information, not authority. The holder's
        // transport-keyed table remains the source of truth even if a publisher
        // reconnects while still carrying its previous connection's epoch.
        let _publisher_echoed_epoch = params.epoch;

        let bucket = state.segments.entry(params.scope.clone()).or_default();
        let held = bucket.get(&params.module);
        if let Some(held) = held {
            if (connection_epoch, params.revision) < (held.epoch, held.revision) {
                return Ok(PublishAck {
                    epoch: connection_epoch,
                    accepted_revision: held.revision,
                    last_read_at_ms,
                });
            }
        }

        let expires_at_ms = now_ms.saturating_add(params.ttl_ms);
        let previous_text = held
            .filter(|held| held.expires_at_ms > now_ms)
            .map_or("", |held| held.segment.text.as_str());
        let live_text = if expires_at_ms > now_ms {
            params.text.as_str()
        } else {
            ""
        };
        let text_changed = previous_text != live_text;
        bucket.insert(
            params.module.clone(),
            HeldSegment {
                segment: StatusSegment {
                    module: params.module,
                    scope: params.scope,
                    text: params.text,
                },
                epoch: connection_epoch,
                revision: params.revision,
                expires_at_ms,
            },
        );
        drop(state);
        if text_changed {
            self.changed.notify_one();
        }
        Ok(PublishAck {
            epoch: connection_epoch,
            accepted_revision: params.revision,
            last_read_at_ms,
        })
    }
}

fn validate_identity(name: &str, value: &str) -> Result<(), StatusLineError> {
    if value.is_empty() || value.chars().any(char::is_control) {
        return Err(StatusLineError::invalid(format!(
            "{name} must be non-empty and contain no control characters"
        )));
    }
    Ok(())
}

fn strip_trailing_snooze_controls(mut text: &str) -> &str {
    loop {
        text = text.trim_end();
        if !text.ends_with('>') {
            return text;
        }
        let Some(start) = text.rfind('<') else {
            return text;
        };
        let tag = &text[start + 1..text.len() - 1];
        let lower = tag.to_ascii_lowercase();
        if lower == "snooze"
            || lower
                .strip_prefix("snooze")
                .is_some_and(|rest| rest.starts_with(char::is_whitespace))
        {
            text = &text[..start];
            continue;
        }
        return text;
    }
}

fn has_directed_question_suffix(text: &str) -> bool {
    let lower = text.to_ascii_lowercase();
    ["want me to", "do you want", "should i"]
        .iter()
        .any(|phrase| {
            lower.rfind(phrase).is_some_and(|start| {
                let before = lower[..start].chars().next_back();
                let after_index = start + phrase.len();
                let after = lower[after_index..].chars().next();
                let word_boundary = before
                    .is_none_or(|ch| !ch.is_ascii_alphanumeric() && ch != '_')
                    && after.is_none_or(|ch| !ch.is_ascii_alphanumeric() && ch != '_');
                let suffix = lower[after_index..]
                    .strip_suffix(['.', '!'])
                    .unwrap_or(&lower[after_index..]);
                word_boundary
                    && !suffix
                        .bytes()
                        .any(|byte| matches!(byte, b'.' | b'!' | b'?'))
            })
        })
}

fn has_turn_final_user_question(text: &str) -> bool {
    let masked = crate::markdown_code::mask_markdown_code(text);
    let visible = strip_trailing_snooze_controls(&masked).trim_end();
    visible.ends_with('?') || has_directed_question_suffix(visible)
}

fn safe_id(value: &str) -> String {
    value
        .chars()
        .map(|character| {
            if character.is_ascii_alphanumeric() || matches!(character, '_' | '-') {
                character
            } else {
                '-'
            }
        })
        .collect()
}

fn validate_module(module: &str) -> Result<(), StatusLineError> {
    if !(1..=8).contains(&module.len())
        || !module
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
    {
        return Err(StatusLineError::invalid("module must match [a-z0-9-]{1,8}"));
    }
    Ok(())
}

fn validate_scope(scope: &str) -> Result<(), StatusLineError> {
    if scope == "global" {
        return Ok(());
    }
    let payload = scope
        .strip_prefix("project:")
        .or_else(|| scope.strip_prefix("session:"));
    if payload.is_some_and(|value| !value.is_empty() && !value.chars().any(char::is_control)) {
        return Ok(());
    }
    Err(StatusLineError::invalid(
        "scope must be 'global', 'project:<root>', or 'session:<id>'",
    ))
}

fn scope_sort_key(scope: &str) -> u8 {
    if scope == "global" {
        0
    } else if scope.starts_with("project:") {
        1
    } else {
        2
    }
}

#[cfg(test)]
impl StatusLineHolder {
    /// Test hook: hold a shared guard so a test can prove readers never
    /// exclude each other.
    fn hold_shared(&self) -> std::sync::RwLockReadGuard<'_, HolderState> {
        self.state.read().expect("status line holder poisoned")
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    #[test]
    fn unreviewed_delivery_status_token_renders_only_nonzero_counts() {
        assert_eq!(unreviewed_delivery_status_token(2), "WK R2");
        assert_eq!(unreviewed_delivery_status_token(0), "");
    }

    use super::*;

    fn publish(
        holder: &StatusLineHolder,
        connection: &str,
        module: &str,
        scope: &str,
        text: &str,
        ttl_ms: u64,
        revision: u64,
        now_ms: u64,
    ) -> PublishAck {
        holder
            .publish_segment(
                &StatusConnectionId::new(connection),
                module,
                scope,
                text,
                ttl_ms,
                revision,
                None,
                now_ms,
            )
            .unwrap()
    }

    #[test]
    fn readers_never_exclude_each_other() {
        // Thirty plugin instances poll status.line every three seconds. A
        // reader that took the writer's lock would serialize all of them
        // behind whichever one is composing; with a shared guard held by
        // another reader, line() must still answer promptly.
        let holder = std::sync::Arc::new(StatusLineHolder::default());
        publish(&holder, "c1", "pfc", "global", "GH NI3", 60_000, 1, 1_000);
        let shared = holder.hold_shared();
        let reader = std::sync::Arc::clone(&holder);
        let handle = std::thread::spawn(move || reader.line(&["global".to_string()], 1_500));
        let started = std::time::Instant::now();
        while !handle.is_finished() {
            assert!(
                started.elapsed() < std::time::Duration::from_secs(5),
                "line() blocked behind a shared reader: readers take an exclusive lock"
            );
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        drop(shared);
        let line = handle.join().unwrap().unwrap();
        assert_eq!(line.line, "GH NI3");
    }

    #[test]
    fn revision_supersede_and_reconnect_epoch_order_are_lexicographic() {
        let holder = StatusLineHolder::default();
        let old_epoch = publish(&holder, "old", "aft", "global", "new enough", 100, 8, 0).epoch;
        let stale_revision = publish(&holder, "old", "aft", "global", "stale", 100, 7, 1);
        assert_eq!(stale_revision.accepted_revision, 8);
        assert_eq!(
            holder.line(&["global".to_string()], 1).unwrap().line,
            "new enough"
        );

        let new_epoch = publish(&holder, "new", "aft", "global", "reconnected", 100, 1, 2).epoch;
        assert!(new_epoch > old_epoch);
        publish(
            &holder,
            "old",
            "aft",
            "global",
            "late old connection",
            100,
            99,
            3,
        );
        assert_eq!(
            holder.line(&["global".to_string()], 3).unwrap().line,
            "reconnected"
        );
    }

    #[test]
    fn ack_reports_when_a_reader_last_read_the_published_scope() {
        // A publisher that suppresses its own bar while its route is up needs
        // to know someone reads the holder; a live route proves only itself.
        let holder = StatusLineHolder::default();
        let unread = publish(
            &holder,
            "c1",
            "aft",
            "project:/repo",
            "AFT ok",
            60_000,
            1,
            1_000,
        );
        assert_eq!(unread.last_read_at_ms, None, "nothing has read this scope");

        holder
            .line(&["project:/repo".to_string(), "global".to_string()], 2_000)
            .unwrap();
        let read = publish(
            &holder,
            "c1",
            "aft",
            "project:/repo",
            "AFT ok",
            60_000,
            2,
            3_000,
        );
        assert_eq!(read.last_read_at_ms, Some(2_000));

        // Scoped: a read of one project says nothing about another.
        let other = publish(
            &holder,
            "c1",
            "aft",
            "project:/other",
            "AFT ok",
            60_000,
            1,
            3_000,
        );
        assert_eq!(other.last_read_at_ms, None);

        // A stale publish for the same scope still reports the time of the
        // last read, even though its revision is rejected.
        let stale = publish(
            &holder,
            "c1",
            "aft",
            "project:/repo",
            "old",
            60_000,
            1,
            4_000,
        );
        assert_eq!(stale.accepted_revision, 2);
        assert_eq!(stale.last_read_at_ms, Some(2_000));
    }

    #[test]
    fn every_ack_teaches_the_connection_epoch_even_if_the_first_was_ignored() {
        let holder = StatusLineHolder::default();
        let connection = StatusConnectionId::new("publisher");
        let _ignored = holder
            .publish_segment(&connection, "aft", "global", "one", 100, 1, None, 0)
            .unwrap();
        let second = holder
            .publish_segment(&connection, "aft", "global", "two", 100, 2, None, 1)
            .unwrap();
        assert_eq!(second.epoch, 1);
        assert_eq!(second.accepted_revision, 2);
    }

    #[test]
    fn ttl_expiry_and_absence_render_identically() {
        let holder = StatusLineHolder::default();
        publish(&holder, "one", "aft", "global", "alive", 10, 1, 100);
        assert_eq!(
            holder
                .line(&["global".to_string()], 109)
                .unwrap()
                .segments
                .len(),
            1
        );
        let expired = holder.line(&["global".to_string()], 110).unwrap();
        let absent = StatusLineHolder::default()
            .line(&["global".to_string()], 110)
            .unwrap();
        assert_eq!(expired, absent);
    }

    #[test]
    fn unchanged_live_text_refreshes_metadata_without_notifying() {
        use futures_util::FutureExt;

        let holder = StatusLineHolder::default();
        let first = publish(&holder, "old", "aft", "global", "alive", 10, 1, 100);
        assert!(holder.changed().now_or_never().is_some());

        let refresh = publish(&holder, "new", "aft", "global", "alive", 20, 2, 105);
        assert!(refresh.epoch > first.epoch);
        assert_eq!(refresh.accepted_revision, 2);
        let stale = publish(&holder, "old", "aft", "global", "stale", 20, 3, 106);
        assert_eq!(stale.accepted_revision, 2);
        assert!(holder.changed().now_or_never().is_none());

        let scopes = ["global".to_owned()];
        assert_eq!(holder.line(&scopes, 110).unwrap().line, "alive");
        assert_eq!(holder.line(&scopes, 125).unwrap().line, "");
        publish(&holder, "new", "aft", "global", "alive", 20, 3, 125);
        assert!(holder.changed().now_or_never().is_some());
        publish(&holder, "new", "aft", "global", "", 20, 4, 126);
        assert!(holder.changed().now_or_never().is_some());
    }

    /// A poll reads only the buckets it names. Every worktree a worker ever
    /// ran in is a live scope here, so the lookup work must not grow with
    /// them: the state under the lock is read through the
    /// requested scopes, and the count of buckets touched is bounded by the
    /// request, not by history.
    #[test]
    fn line_touches_only_the_requested_scope_buckets() {
        let holder = StatusLineHolder::default();
        for i in 0..5_000u32 {
            publish(
                &holder,
                "pfc",
                "pfc",
                &format!("project:/worker/{i}"),
                "",
                60_000,
                1,
                1,
            );
        }
        publish(&holder, "aft", "aft", "global", "OK", 60_000, 1, 1);
        publish(
            &holder,
            "aft",
            "aft",
            "project:/selected",
            "P",
            60_000,
            1,
            1,
        );
        let scopes = ["global".to_string(), "project:/selected".to_string()];
        let line = holder.line(&scopes, 2).unwrap();
        assert_eq!(line.segments.len(), 2);
        assert_eq!(line.line, "OK \u{00b7} P");
        assert!(holder.state.read().unwrap().segments.len() > 5_000);
        assert_eq!(
            holder
                .buckets_visited
                .load(std::sync::atomic::Ordering::Relaxed),
            2,
            "the read path visits one bucket per requested scope"
        );
    }

    #[test]
    fn status_segments_render_stack_details_without_mutating_held_text() {
        let holder = StatusLineHolder::default();
        let raw = "UnknownError: UnknownError\n    at wake (/$bunfs/root/opencode:1:1)\n    at finish (native:1:1)";
        publish(&holder, "one", "pfc", "global", raw, 100, 1, 0);

        let rendered = holder.line(&["global".to_string()], 0).unwrap();
        assert_eq!(rendered.line, "UnknownError: no further detail from host");
        assert_eq!(
            rendered.segments[0].text,
            "UnknownError: no further detail from host"
        );
        assert_eq!(
            holder
                .state
                .read()
                .unwrap()
                .segments
                .values()
                .flat_map(|bucket| bucket.values())
                .next()
                .unwrap()
                .segment
                .text,
            raw
        );
    }

    #[test]
    fn scope_grammar_is_closed_for_publish_and_line() {
        let holder = StatusLineHolder::default();
        for scope in ["", "project:", "session:", "fleet", "project\n/root"] {
            let error = holder
                .publish_segment(
                    &StatusConnectionId::new(scope),
                    "aft",
                    scope,
                    "text",
                    100,
                    1,
                    None,
                    0,
                )
                .unwrap_err();
            assert_eq!(error.code, "invalid_request", "scope={scope:?}");
        }
        for scope in ["global", "project:/repo root", "session:ses_123"] {
            publish(&holder, scope, "aft", scope, "text", 100, 1, 0);
        }
        assert!(holder.line(&["unknown:scope".to_string()], 0).is_err());
    }

    #[test]
    fn ingest_refuses_over_200_characters_without_truncating() {
        let holder = StatusLineHolder::default();
        let too_long = "x".repeat(STATUS_TEXT_CAP + 1);
        let error = holder
            .publish_segment(
                &StatusConnectionId::new("one"),
                "aft",
                "global",
                too_long,
                100,
                1,
                None,
                0,
            )
            .unwrap_err();
        assert!(error.message.contains("200-character"));
        assert!(holder
            .line(&["global".to_string()], 0)
            .unwrap()
            .segments
            .is_empty());
    }

    #[test]
    fn compose_orders_module_then_global_project_session() {
        let holder = StatusLineHolder::default();
        publish(&holder, "1", "pfc", "session:s", "session", 100, 1, 0);
        publish(&holder, "1", "aft", "project:/p", "project", 100, 1, 0);
        publish(&holder, "1", "aft", "session:s", "session", 100, 1, 0);
        publish(&holder, "1", "aft", "global", "global", 100, 1, 0);
        let composed = holder
            .line(
                &[
                    "session:s".to_string(),
                    "global".to_string(),
                    "project:/p".to_string(),
                ],
                0,
            )
            .unwrap();
        assert_eq!(
            composed.line,
            "global \u{00b7} project \u{00b7} session \u{2022} session"
        );
        assert_eq!(
            composed
                .segments
                .iter()
                .map(|segment| (segment.module.as_str(), segment.scope.as_str()))
                .collect::<Vec<_>>(),
            vec![
                ("aft", "global"),
                ("aft", "project:/p"),
                ("aft", "session:s"),
                ("pfc", "session:s"),
            ]
        );
    }

    #[test]
    fn mutation_proves_whole_segment_tail_drop() {
        // Cap 12 admits the first segment (5 chars) but not the second
        // (5 + 3-char separator + 10 = 18): the whole second segment drops,
        // and the third never renders because composition stops at the first
        // overflow rather than skipping past it.
        let holder = StatusLineHolder::with_line_cap(12);
        publish(&holder, "1", "a", "global", "12345", 100, 1, 0);
        publish(&holder, "2", "b", "global", "1234567890", 100, 1, 0);
        publish(&holder, "3", "c", "global", "small", 100, 1, 0);
        let composed = holder.line(&["global".to_string()], 0).unwrap();
        assert_eq!(composed.line, "12345");
        assert!(!composed.line.contains("1234567890"));
        assert!(!composed.line.contains("small"));
        assert_eq!(composed.segments.len(), 3);
    }

    #[test]
    fn a_line_that_fits_the_cap_exactly_keeps_its_last_segment() {
        // The cap is a ceiling the line may reach: 5 + 3-char separator + 10 = 18
        // against cap 18 renders both segments. The overflow test above sits
        // six chars past its cap, so a >= comparison survived it.
        let holder = StatusLineHolder::with_line_cap(18);
        publish(&holder, "1", "a", "global", "12345", 100, 1, 0);
        publish(&holder, "2", "b", "global", "1234567890", 100, 1, 0);
        let composed = holder.line(&["global".to_string()], 0).unwrap();
        // The cap counts characters; the bullet separator is one char, three bytes.
        assert_eq!(composed.line.chars().count(), 18);
        assert!(composed.line.ends_with("1234567890"));
    }

    #[test]
    fn consecutive_quiet_publishes_advance_then_expire_to_absence() {
        let holder = StatusLineHolder::default();
        let first = publish(&holder, "one", "pfc", "global", "", 10, 1, 0);
        let second = publish(&holder, "one", "pfc", "global", "", 10, 2, 1);
        assert_eq!(first.epoch, second.epoch);
        assert_eq!(second.accepted_revision, 2);
        let quiet = holder.line(&["global".to_string()], 1).unwrap();
        assert_eq!(quiet.line, "");
        assert_eq!(
            quiet.segments,
            vec![StatusSegment {
                module: "pfc".to_string(),
                scope: "global".to_string(),
                text: "".to_string(),
            }]
        );
        assert!(holder
            .line(&["global".to_string()], 11)
            .unwrap()
            .segments
            .is_empty());
    }

    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Entry12Corpus {
        question_cases: Vec<QuestionCorpusCase>,
    }

    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct QuestionCorpusCase {
        id: String,
        text: String,
        ask_filed: bool,
        expected_question: bool,
        expected_record: bool,
    }

    fn entry_12_corpus() -> Entry12Corpus {
        serde_json::from_str(include_str!(
            "../../../scripts/census/entry-12-status-stamp-corpus.json"
        ))
        .expect("entry-12 TypeScript corpus must decode")
    }

    #[test]
    fn question_corpus_matches_ask_filed_and_turn_complete() {
        let corpus = entry_12_corpus();
        for case in corpus.question_cases {
            let holder = StatusLineHolder::default();
            let session_id = format!("ses_{}", case.id);
            if case.ask_filed {
                let reply = holder
                    .stamp_json(
                        json!({"action": "ask_filed", "session_id": session_id}),
                        1_000,
                    )
                    .unwrap();
                assert_eq!(reply, json!({"acknowledged": true}));
            }
            let reply = holder
                .stamp_json(
                    json!({
                        "action": "turn_complete",
                        "session_id": session_id,
                        "message_id": format!("msg_{}", case.id),
                        "part_id": "part_1",
                        "text": case.text,
                    }),
                    1_001,
                )
                .unwrap();
            assert_eq!(
                reply["has_final_user_question"], case.expected_question,
                "{}",
                case.id
            );
            assert_eq!(
                reply["record_question_leak"], case.expected_record,
                "{}",
                case.id
            );
        }
    }

    #[test]
    fn turn_complete_replay_does_not_repeat_the_question_leak() {
        let holder = StatusLineHolder::default();
        let turn_params = TurnCompleteParams {
            session_id: "ses_one".to_string(),
            message_id: "msg_one".to_string(),
            part_id: "part_one".to_string(),
            text: "Should I deploy?".to_string(),
        };
        let first = holder.evaluate_turn(turn_params.clone(), 2_000).unwrap();
        let replay = holder.evaluate_turn(turn_params.clone(), 2_001).unwrap();
        assert_eq!(first.decision_id, replay.decision_id);
        assert_eq!(
            [first.record_question_leak, replay.record_question_leak],
            [true, false]
        );
        assert!(replay.duplicate);

        let mut conflict = turn_params;
        conflict.text = "Conflicting text.".to_string();
        assert_eq!(
            holder.evaluate_turn(conflict, 2_002).unwrap_err().code,
            "conflicting_stamp"
        );
    }

    #[test]
    fn tool_result_stamp_is_refused() {
        let error = StatusLineHolder::default()
            .stamp_json(
                json!({
                    "action": "tool_result",
                    "session_id": "ses_one",
                    "request_id": "call_one",
                    "output": "result",
                    "enabled": true,
                }),
                1_000,
            )
            .unwrap_err();
        assert_eq!(error.code, "invalid_request");
    }

    /// Session, read-scope and connection state is forgotten a retention period
    /// after its last activity, and an expired segment a retention period after
    /// it expired; nothing is forgotten sooner, and a connection whose segment
    /// is still held keeps its epoch however long it has been quiet.
    #[test]
    fn idle_state_is_forgotten_after_the_retention_period() {
        let holder = StatusLineHolder::default();
        let start = 1_000;
        publish(&holder, "gone", "aft", "project:/old", "old", 10, 1, start);
        publish(
            &holder,
            "durable",
            "pfc",
            "global",
            "held",
            2 * IDLE_STATE_RETENTION_MS,
            1,
            start,
        );
        holder.line(&["project:/old".to_string()], start).unwrap();
        holder
            .stamp_json(
                json!({"action": "ask_filed", "session_id": "ses_asked"}),
                start,
            )
            .unwrap();

        let counts = |holder: &StatusLineHolder| {
            let state = holder.hold_shared();
            [
                state.segments.len(),
                state.connection_epochs.len(),
                state.asks_filed_by_session.len(),
                holder.last_read_by_scope.lock().unwrap().by_scope.len(),
            ]
        };
        // One millisecond short of the retention period: everything is kept.
        let almost = start + IDLE_STATE_RETENTION_MS - 1;
        holder
            .stamp_json(
                json!({"action": "ask_filed", "session_id": "ses_trigger"}),
                almost,
            )
            .unwrap();
        holder.line(&["global".to_string()], almost).unwrap();
        assert_eq!(counts(&holder), [2, 2, 2, 2]);

        let later = almost + IDLE_SWEEP_INTERVAL_MS;
        publish(
            &holder,
            "fresh",
            "aft",
            "project:/new",
            "new",
            100,
            1,
            later,
        );
        holder.line(&["project:/new".to_string()], later).unwrap();
        {
            let state = holder.hold_shared();
            let mut scopes = state.segments.keys().cloned().collect::<Vec<_>>();
            scopes.sort();
            assert_eq!(scopes, ["global", "project:/new"]);
            assert!(!state
                .connection_epochs
                .contains_key(&StatusConnectionId::new("gone")));
            assert!(state
                .connection_epochs
                .contains_key(&StatusConnectionId::new("durable")));
            assert_eq!(
                state.asks_filed_by_session.keys().collect::<Vec<_>>(),
                ["ses_trigger"]
            );
        }
        let mut read_scopes = holder
            .last_read_by_scope
            .lock()
            .unwrap()
            .by_scope
            .keys()
            .cloned()
            .collect::<Vec<_>>();
        read_scopes.sort();
        assert_eq!(read_scopes, ["global", "project:/new"]);
        assert_eq!(
            holder.line(&["global".to_string()], later).unwrap().line,
            "held"
        );
    }
}
