//! `work.graph`: the operator app's read-only view of how one Athena consult,
//! spec campaign ran, as a graph of steps.
//!
//! Every node that ran in a model session carries the same `{runner, session}`
//! ref `agent.details` hands out, so the phone opens its transcript through
//! Thalamus exactly as it opens a worker's. The node kinds, state mapping and
//! sources are documented in `test-vectors/work-graph-v1/README.md`.

use std::collections::{BTreeMap, HashMap};

use prefrontal_core_store::work_graph_read::{
    ConsultGraphRows, GraphAsk, GraphAttempt, GraphDep, GraphExecution, GraphItem, GraphRoot,
    GraphRows,
};
use prefrontal_core_store::AlfonsoCoreStore;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use crate::agent_details::{bound_session_ref, session_ref, Session};
use crate::op_error::ManagerOpError;
use crate::task_lifecycle::failure_reason::app_failure_state;

pub const OP: &str = "work.graph";

/// A reply never carries more nodes than this; the rest are counted in `total`.
pub const MAX_NODES: usize = 1000;

/// Labels stay short enough for one phone row.
const LABEL_MAX_CHARS: usize = 59;
const DETAIL_MAX_CHARS: usize = 80;
const TITLE_MAX_CHARS: usize = 120;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Request {
    id: String,
}

/// The closed state vocabulary shared by the root and every node.
#[derive(Serialize, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum State {
    Pending,
    Running,
    Paused,
    Delivered,
    Done,
    Failed,
    Cancelled,
    Skipped,
}

#[derive(Serialize, Debug, Clone, PartialEq, Eq)]
pub struct Replaced {
    pub code: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cause: Option<String>,
}

#[derive(Serialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct Node {
    pub id: String,
    pub kind: &'static str,
    pub label: String,
    pub state: State,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub started_at_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ended_at_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub paused_at_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub paused_reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub run_state: Option<crate::work_run_state::RunState>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub paused_total_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub variant: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub demand: Option<Value>,
    pub session: Option<Session>,
    pub parents: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub group: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    /// Why a failed execution's worker failed, for a person.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub failure: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub causes: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub replaced: Option<Replaced>,
    /// When the step came into being; orders nodes that never started.
    #[serde(skip)]
    pub created_at: i64,
    #[serde(skip)]
    background_task_id: Option<String>,
}

impl Node {
    fn new(id: String, kind: &'static str, label: impl Into<String>, state: State) -> Self {
        Self {
            id,
            kind,
            label: clip(&label.into(), LABEL_MAX_CHARS),
            state,
            started_at_ms: None,
            ended_at_ms: None,
            paused_at_ms: None,
            paused_reason: None,
            run_state: None,
            paused_total_ms: None,
            model: None,
            variant: None,
            demand: None,
            session: None,
            parents: Vec::new(),
            group: None,
            detail: None,
            failure: None,
            causes: None,
            replaced: None,
            created_at: 0,
            background_task_id: None,
        }
    }

    fn parents(mut self, parents: &[String]) -> Self {
        self.parents = parents.to_vec();
        self
    }

    fn detail(mut self, detail: Option<String>) -> Self {
        self.detail = detail.map(|text| clip(&text, DETAIL_MAX_CHARS));
        self
    }

    /// Start order: a node that started sorts by its start, one that never did
    /// by when it was created, ties broken by id so the order is deterministic.
    fn order_key(&self) -> (i64, &str) {
        (self.started_at_ms.unwrap_or(self.created_at), &self.id)
    }
}

fn clip(text: &str, max: usize) -> String {
    let line = text
        .lines()
        .find(|line| !line.trim().is_empty())
        .unwrap_or("")
        .trim();
    if line.chars().count() <= max {
        return line.to_owned();
    }
    let mut out: String = line.chars().take(max - 1).collect();
    out = out.trim_end().to_owned();
    out.push('…');
    out
}

fn store_error(error: impl std::fmt::Display) -> ManagerOpError {
    ManagerOpError::store(error.to_string())
}

/// Build the reply for `params` (`{id}`).
pub fn build(store: &AlfonsoCoreStore, params: Value) -> Result<Value, ManagerOpError> {
    build_at(store, params, crate::clock::now_ms())
}

pub fn build_at(
    store: &AlfonsoCoreStore,
    params: Value,
    now: i64,
) -> Result<Value, ManagerOpError> {
    build_from(store, params, None, now)
}

/// The rows of the requested graph when the caller just read them; `None` has
/// the build read them.
pub type GraphRead = Option<(GraphRoot, GraphRows)>;

/// [`build_at`] from rows the caller already read for the same id.
pub fn build_from(
    store: &AlfonsoCoreStore,
    params: Value,
    read: GraphRead,
    now: i64,
) -> Result<Value, ManagerOpError> {
    let request: Request = serde_json::from_value(params)
        .map_err(|e| ManagerOpError::invalid(format!("invalid work.graph request: {e}")))?;
    let id = request.id.trim();
    if id.is_empty() {
        return Err(ManagerOpError::invalid("id must be non-empty"));
    }
    let found = match read {
        Some(read) => Some(read),
        None => store.work_graph_rows(id).map_err(store_error)?,
    };
    let Some((root, rows)) = found else {
        return Err(ManagerOpError {
            code: "work_not_found",
            message: "no consult or campaign has that id".into(),
        });
    };
    let mut graph = match rows {
        GraphRows::Consult(rows) => consult_graph(store, &root, &rows)?,
    };
    for node in &mut graph.nodes {
        if let Some(id) = node.background_task_id.as_deref() {
            if let Some((activity, total)) =
                crate::work_run_state::for_task_id(store, id, node.paused_at_ms, now)?
            {
                node.run_state = activity.map(|mut state| {
                    // This graph's waitingOn vocabulary predates runner spending checks.
                    if state
                        .waiting_on
                        .as_deref()
                        .and_then(crate::llm_runner_consumer::SpendingWait::from_reason)
                        .is_some()
                    {
                        state.waiting_on = None;
                    }
                    state
                });
                node.paused_total_ms = Some(total);
            }
        }
    }
    Ok(graph.into_reply(&root.id))
}

struct Graph {
    kind: &'static str,
    title: String,
    state: State,
    nodes: Vec<Node>,
    pause: Option<(i64, String)>,
}

impl Graph {
    fn into_reply(mut self, id: &str) -> Value {
        self.nodes.sort_by(|a, b| a.order_key().cmp(&b.order_key()));
        // The version covers every node, including any a truncated reply omits,
        // so a change past the bound still changes what the phone compares. The
        // total of a pause that lasts still grows with the clock, which is no
        // change: a phone would load the whole picture again at every look.
        let nodes: Vec<_> = self
            .nodes
            .iter()
            .map(|node| Node {
                paused_total_ms: node.paused_total_ms.filter(|_| node.paused_at_ms.is_none()),
                ..node.clone()
            })
            .collect();
        let mut hasher = Sha256::new();
        hasher.update(
            serde_json::to_vec(&serde_json::json!({
                "kind": self.kind,
                "title": self.title,
                "state": self.state,
                "nodes": nodes,
            }))
            .expect("graph serializes"),
        );
        if let Some(pause) = self.pause.as_ref() {
            hasher.update(serde_json::to_vec(pause).expect("pause serializes"));
        }
        let digest = hasher.finalize();
        let version: String = digest[..12].iter().map(|b| format!("{b:02x}")).collect();
        let total = self.nodes.len();
        let truncated = total > MAX_NODES;
        self.nodes.truncate(MAX_NODES);
        let mut reply = serde_json::json!({
            "id": id,
            "kind": self.kind,
            "title": self.title,
            "state": self.state,
            "version": version,
            "nodes": self.nodes,
        });
        if truncated {
            reply["truncated"] = Value::Bool(true);
            reply["total"] = Value::from(total);
        }
        if let Some((at, reason)) = self.pause {
            reply["pausedAtMs"] = json!(at);
            reply["pausedReason"] = json!(reason);
        }
        reply
    }
}

fn is_terminal_phase(phase: &str) -> bool {
    matches!(phase, "done" | "failed" | "superseded")
}

/// A consult or V1 campaign lifecycle phase as a root or partition state.
fn consult_state(phase: &str, terminal_reason: Option<&str>) -> State {
    match phase {
        "done" => State::Done,
        "failed" if terminal_reason == Some("canceled") => State::Cancelled,
        "failed" => State::Failed,
        "superseded" => State::Cancelled,
        _ => State::Running,
    }
}

/// An `llm_attempt.state` as a node state. A prepared attempt whose consult
/// already ended never ran.
fn attempt_state(attempt: &GraphAttempt, owner_live: bool) -> State {
    match attempt.state.as_str() {
        "prepared" if owner_live => State::Pending,
        "prepared" => State::Skipped,
        "sent" | "canceling" => State::Running,
        "replied" => State::Done,
        "failed" | "dead" => State::Failed,
        // Superseded attempts were replaced by a successor; one that recorded
        // why it ended counts as failed, otherwise it was stood down.
        "superseded" if attempt.error_code.is_some() => State::Failed,
        _ => State::Cancelled,
    }
}

/// The card line the apps show for an attempt that ended without an answer.
/// Known reasons read as what happened to the run; any other code falls back to
/// its words, so a reason added later still says something.
fn attempt_detail(attempt: &GraphAttempt) -> Option<String> {
    let code = attempt.error_code.as_deref()?;
    let known = match (code, attempt.error_cause.as_deref()) {
        (_, Some("cancelled_at_deadline_while_generating")) => {
            Some("stopped at its deadline while still writing")
        }
        ("cancel_grace_interrupted_run_superseded", _) => {
            Some("the runner restarted and cut the run")
        }
        ("cancel_grace_terminal_without_result_superseded", _) => {
            Some("the run ended without an answer")
        }
        ("cancel_grace_missing_run_superseded", _) => Some("the runner lost the run"),
        ("cancel_grace_active_run_superseded", _) => {
            Some("the run didn't stop when it was cancelled")
        }
        ("cancel_grace_unqueryable_run_superseded", _) => {
            Some("the runner couldn't report on the run")
        }
        _ => None,
    };
    let reason = known.map_or_else(|| code.replace('_', " "), str::to_owned);
    match attempt.state.as_str() {
        "superseded" => Some(format!("retried: {reason}")),
        "failed" | "dead" => Some(format!("failed: {reason}")),
        _ => None,
    }
}

/// Collapse children into one state for a grouping node such as a round.
fn group_state(children: &[State], owner_live: bool) -> State {
    if children.is_empty() {
        return if owner_live {
            State::Pending
        } else {
            State::Skipped
        };
    }
    if children.contains(&State::Running) {
        return State::Running;
    }
    if children.contains(&State::Paused) {
        return State::Paused;
    }
    if children.contains(&State::Pending) {
        return if owner_live {
            State::Running
        } else {
            State::Cancelled
        };
    }
    if children.contains(&State::Done) {
        return State::Done;
    }
    if children.contains(&State::Failed) {
        return State::Failed;
    }
    if children.contains(&State::Cancelled) {
        return State::Cancelled;
    }
    State::Skipped
}

/// `slot<N>:<route>` names panel seat N (zero-based), the module's fanout rule.
fn seat_slot(subject: &str) -> Option<(u32, &str)> {
    let (slot, route) = subject.strip_prefix("slot")?.split_once(':')?;
    if slot.is_empty() || !slot.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    Some((slot.parse().ok()?, route))
}

/// What one consult attempt is, by its phase and subject key.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Step {
    Classify,
    Gather,
    Regather,
    Seat,
    Reader,
    RulingApplication,
    Aggregate,
    SlicePlan,
    Synthesis,
    Plan,
    Discussion,
    Other,
}

fn attempt_step(kind: &str, attempt: &GraphAttempt) -> Step {
    step_for(kind, &attempt.phase, &attempt.subject_key)
}

fn step_for(kind: &str, phase: &str, subject: &str) -> Step {
    if subject == prefrontal_core_store::SPEC_RULING_APPLICATION_SUBJECT {
        return Step::RulingApplication;
    }
    if subject == prefrontal_core_store::SPEC_EVIDENCE_REGATHER_SUBJECT {
        return Step::Regather;
    }
    match phase {
        "classify" => Step::Classify,
        "gather" => Step::Gather,
        "fanout" if seat_slot(subject).is_some() => Step::Seat,
        "merge" if kind == "verdict" => Step::Reader,
        "merge" => Step::Aggregate,
        "synthesize" if subject == "spec-aggregator-slice-plan" => Step::SlicePlan,
        "synthesize" => Step::Synthesis,
        "plan" => Step::Plan,
        "discuss" => Step::Discussion,
        _ => Step::Other,
    }
}

fn step_kind(step: Step) -> &'static str {
    match step {
        Step::Classify => "classify",
        Step::Gather | Step::Regather => "gather",
        Step::Seat => "seat",
        Step::Reader => "reader",
        Step::RulingApplication | Step::Aggregate => "aggregate",
        Step::SlicePlan => "mint",
        Step::Synthesis => "synthesis",
        Step::Plan => "plan",
        Step::Discussion => "discussion",
        Step::Other => "step",
    }
}

/// The 1-based attempt number of every attempt among the attempts that share
/// its consult, phase, round and subject: a retry or replacement of the same
/// step is attempt 2, 3, and so on.
fn attempt_numbers(attempts: &[GraphAttempt]) -> HashMap<String, usize> {
    let mut groups: BTreeMap<(&str, &str, i64, &str), Vec<&GraphAttempt>> = BTreeMap::new();
    for attempt in attempts {
        groups.entry(retry_key(attempt)).or_default().push(attempt);
    }
    let mut numbers = HashMap::new();
    for (_, mut group) in groups {
        group.sort_by_key(|a| (a.attempt_n, a.replacement_n, a.created_at));
        for (index, attempt) in group.into_iter().enumerate() {
            numbers.insert(attempt.attempt_id.clone(), index + 1);
        }
    }
    numbers
}

/// The step an attempt tries: every retry or replacement of one step shares it.
fn retry_key(attempt: &GraphAttempt) -> (&str, &str, i64, &str) {
    (
        attempt.consult_id.as_str(),
        attempt.phase.as_str(),
        attempt.round,
        attempt.subject_key.as_str(),
    )
}

fn attempt_label(
    step: Step,
    attempt: &GraphAttempt,
    number: usize,
    round_in_label: bool,
) -> String {
    let round = round_in_label.then(|| attempt.round + 1);
    let mut label = step_label(step, &attempt.phase, &attempt.subject_key, round);
    if number > 1 {
        label.push_str(&format!(" · attempt {number}"));
    }
    label
}

pub(crate) fn attempt_role(kind: &str, phase: &str, subject: &str) -> String {
    step_label(step_for(kind, phase, subject), phase, subject, None)
}

fn step_label(step: Step, phase: &str, subject: &str, round: Option<i64>) -> String {
    match step {
        Step::Classify => "Classify".to_owned(),
        Step::Gather => "Gather".to_owned(),
        Step::Regather => "Regather".to_owned(),
        Step::Seat => {
            let (slot, _) = seat_slot(subject).unwrap_or((0, ""));
            if let Some(round) = round {
                format!("Round {round} · Seat {}", slot + 1)
            } else {
                format!("Seat {}", slot + 1)
            }
        }
        Step::Reader => {
            let what = subject.split_once(':').map_or("evidence", |(verb, _)| verb);
            format!("Reader · {what}")
        }
        Step::RulingApplication => "Ruling application".to_owned(),
        Step::Aggregate => match subject.strip_prefix("spec-aggregator-continuation-") {
            Some(part) => format!("Aggregate · part {}", part.parse::<u32>().unwrap_or(0) + 1),
            None if subject == "spec-mint-only-aggregator" => "Aggregate · mint only".to_owned(),
            None => "Aggregate".to_owned(),
        },
        Step::SlicePlan => "Slice plan".to_owned(),
        Step::Synthesis => "Synthesis".to_owned(),
        Step::Plan => "Plan".to_owned(),
        Step::Discussion => "Discussion".to_owned(),
        Step::Other => phase.replace('_', " "),
    }
}

fn attempt_node(
    store: &AlfonsoCoreStore,
    kind: &str,
    attempt: &GraphAttempt,
    number: usize,
    owner_live: bool,
    round_in_label: bool,
) -> Result<Node, ManagerOpError> {
    let step = attempt_step(kind, attempt);
    let mut node = Node::new(
        format!("attempt:{}", attempt.attempt_id),
        step_kind(step),
        attempt_label(step, attempt, number, round_in_label),
        attempt_state(attempt, owner_live),
    )
    .detail(attempt_detail(attempt));
    if attempt.state == "superseded" {
        node.replaced = attempt.error_code.as_ref().map(|code| Replaced {
            code: code.clone(),
            cause: attempt.error_cause.clone(),
        });
    }
    node.started_at_ms = attempt.sent_at;
    node.ended_at_ms = attempt.settled_at;
    node.created_at = attempt.created_at;
    node.model = attempt.model_key.clone().filter(|m| !m.is_empty());
    node.variant = attempt.variant.clone().filter(|v| !v.is_empty());
    node.session = bound_session_ref(store, &attempt.session_id)?;
    Ok(node)
}

/// The stages of one consult (a standalone consult, a partition child or a
/// V1 campaign's Athena half). Each stage's nodes name the previous stage's
/// nodes as parents; retries of a step share the parents of its first try.
/// Only the last try of a retried step feeds the next stage: the earlier
/// tries were replaced, so their output never reached a later step and they
/// stay dead ends under their own parents.
struct ConsultStages<'a> {
    store: &'a AlfonsoCoreStore,
    kind: &'a str,
    live: bool,
    numbers: &'a HashMap<String, usize>,
    nodes: Vec<Node>,
}

impl ConsultStages<'_> {
    fn add(
        &mut self,
        attempts: &[&GraphAttempt],
        parents: &[String],
        round_in_label: bool,
    ) -> Result<Vec<String>, ManagerOpError> {
        // The highest attempt number of each retried step among `attempts`;
        // the key matches the grouping `attempt_numbers` counts within.
        let mut last: HashMap<(&str, &str, i64, &str), usize> = HashMap::new();
        for attempt in attempts {
            let number = self.numbers.get(&attempt.attempt_id).copied().unwrap_or(1);
            let slot = last.entry(retry_key(attempt)).or_insert(number);
            *slot = (*slot).max(number);
        }
        let mut ids = Vec::new();
        for attempt in attempts {
            let number = self.numbers.get(&attempt.attempt_id).copied().unwrap_or(1);
            let feeds = last.get(&retry_key(attempt)) == Some(&number);
            let node = attempt_node(
                self.store,
                self.kind,
                attempt,
                number,
                self.live,
                round_in_label,
            )?
            .parents(parents);
            if feeds {
                ids.push(node.id.clone());
            }
            self.nodes.push(node);
        }
        Ok(ids)
    }
}

fn nonempty_or(ids: Vec<String>, fallback: &[String]) -> Vec<String> {
    if ids.is_empty() {
        fallback.to_vec()
    } else {
        ids
    }
}

/// Lay out a verdict consult's attempts: classify, gather, then per round the
/// seats and the readers they asked for, then synthesis. The evidence increment
/// is rendered from stored evidence, not by another model session.
fn verdict_stages(
    stages: &mut ConsultStages<'_>,
    attempts: &[&GraphAttempt],
    entry: &[String],
) -> Result<Vec<String>, ManagerOpError> {
    let of = |step: Step, round: Option<i64>| -> Vec<&GraphAttempt> {
        attempts
            .iter()
            .copied()
            .filter(|a| attempt_step(stages.kind, a) == step && round.is_none_or(|r| a.round == r))
            .collect()
    };
    let mut tail = entry.to_vec();
    let classify = stages.add(&of(Step::Classify, None), &tail, false)?;
    tail = nonempty_or(classify, &tail);
    let gather = stages.add(&of(Step::Gather, None), &tail, false)?;
    tail = nonempty_or(gather, &tail);
    let mut rounds: Vec<i64> = attempts
        .iter()
        .filter(|a| {
            matches!(
                attempt_step(stages.kind, a),
                Step::Seat | Step::Reader | Step::Other
            )
        })
        .map(|a| a.round)
        .collect();
    rounds.sort_unstable();
    rounds.dedup();
    let many_rounds = rounds.len() > 1;
    let mut previous_seats = Vec::new();
    for round in rounds {
        if !previous_seats.is_empty() {
            let next_seats = of(Step::Seat, Some(round));
            if let Some(next) = next_seats.first() {
                let state = if next_seats.iter().any(|a| a.sent_at.is_some()) {
                    State::Done
                } else if stages.live {
                    State::Pending
                } else {
                    State::Skipped
                };
                let mut increment = Node::new(
                    format!("increment:{}:{round}", next.consult_id),
                    "increment",
                    format!("Evidence increment · round {}", round + 1),
                    state,
                )
                .parents(&tail);
                // Rendering has no stored clock; order it just before the seats
                // whose prompts include the increment, without inventing times.
                increment.created_at = next_seats
                    .iter()
                    .map(|a| a.created_at)
                    .min()
                    .unwrap_or(0)
                    .saturating_sub(1);
                tail = vec![increment.id.clone()];
                stages.nodes.push(increment);
            }
        }
        let seats = stages.add(&of(Step::Seat, Some(round)), &tail, many_rounds)?;
        let seats = nonempty_or(seats, &tail);
        let readers = stages.add(&of(Step::Reader, Some(round)), &seats, false)?;
        let other = stages.add(&of(Step::Other, Some(round)), &seats, false)?;
        tail = [seats.clone(), readers, other].concat();
        previous_seats = seats;
    }
    tail = nonempty_or(previous_seats, &tail);
    let synthesis = stages.add(&of(Step::Synthesis, None), &tail, false)?;
    Ok(nonempty_or(synthesis, &tail))
}

fn ask_node(ask: &GraphAsk, kind: &'static str, live: bool, parents: &[String]) -> Node {
    let (state, detail) = if ask.answered_at.is_some() {
        (State::Done, "answered")
    } else if ask.canceled_at.is_some() {
        (State::Cancelled, "withdrawn")
    } else if ask.auto_proceeded_at.is_some() {
        (State::Done, "proceeded without an answer")
    } else if live {
        (State::Running, "waiting for an answer")
    } else {
        (State::Skipped, "never answered")
    };
    let label = match kind {
        "clarify" => "Clarifying question".to_owned(),
        _ => {
            let scope = ask
                .scope
                .as_deref()
                .map(|scope| scope.strip_prefix("spec ").unwrap_or(scope))
                .unwrap_or("decision");
            let mut label = scope.to_owned();
            if let Some(first) = label.get(..1) {
                label.replace_range(..1, &first.to_uppercase());
            }
            label
        }
    };
    let mut node = Node::new(format!("ask:{}", ask.request_id), kind, label, state)
        .parents(parents)
        .detail(Some(detail.to_owned()));
    node.started_at_ms = Some(ask.asked_at);
    node.ended_at_ms = ask
        .answered_at
        .or(ask.canceled_at)
        .or(ask.auto_proceeded_at);
    node.created_at = ask.asked_at;
    node
}

fn item_state(item: &GraphItem, executions: &[State], live: bool) -> State {
    match item.status.as_str() {
        "done" | "settled" => State::Done,
        "cancelled" => State::Cancelled,
        _ if executions.contains(&State::Running) => State::Running,
        _ if executions.contains(&State::Paused) => State::Paused,
        _ if executions.last() == Some(&State::Done) => State::Delivered,
        _ if executions.last() == Some(&State::Failed) => State::Failed,
        _ if executions.last() == Some(&State::Cancelled) => State::Cancelled,
        _ if !live => State::Skipped,
        _ => State::Pending,
    }
}

/// Why a worker is stopped that core left detached, for example after a crash
/// of its host. Nothing starts it again by itself.
const PARKED_REASON: &str = "It waits until its Fonso resumes it.";

fn execution_state(execution: &GraphExecution) -> State {
    if execution.paused_at.is_some() {
        return State::Paused;
    }
    match execution.task_state.as_deref() {
        Some("completed") => State::Done,
        Some("error" | "interrupt") => State::Failed,
        Some("cancelled") => State::Cancelled,
        Some("pending") => State::Pending,
        Some("detached_running" | "detached_pending") if execution.terminal_state.is_some() => {
            State::Cancelled
        }
        Some("detached_running" | "detached_pending") => State::Paused,
        Some(_) => State::Running,
        None if execution.terminal_state.is_some() => State::Cancelled,
        None => State::Pending,
    }
}

fn execution_detail(execution: &GraphExecution) -> Option<String> {
    match execution.terminal_state.as_deref() {
        Some("superseded_by_relaunch") => Some("relaunched".into()),
        Some("superseded_by_cancellation") => Some("superseded by cancellation".into()),
        _ => None,
    }
}

fn task_model(model_json: Option<&str>) -> (Option<String>, Option<String>) {
    let Some(value) = model_json.and_then(|raw| serde_json::from_str::<Value>(raw).ok()) else {
        return (None, None);
    };
    let text = |key: &str| {
        value
            .get(key)
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
    };
    let model = match (text("providerID"), text("modelID")) {
        (Some(provider), Some(model)) => Some(format!("{provider}/{model}")),
        (None, Some(model)) => Some(model),
        _ => None,
    };
    (model, text("variant"))
}

/// Slice, verifier and mason-execution nodes for a campaign's minted items.
#[allow(clippy::too_many_arguments)]
fn graph_nodes(
    store: &AlfonsoCoreStore,
    items: &[GraphItem],
    deps: &[GraphDep],
    executions_rows: &[GraphExecution],
    mint_ids: &BTreeMap<i64, String>,
    fallback: &[String],
    live: bool,
    nodes: &mut Vec<Node>,
) -> Result<(), ManagerOpError> {
    let item_ids: HashMap<&str, String> = items
        .iter()
        .map(|item| (item.id.as_str(), format!("item:{}", item.id)))
        .collect();
    let mut parents: HashMap<&str, Vec<String>> = HashMap::new();
    for dep in deps {
        // `blocks` runs from the blocker to the blocked item; a verifier
        // `validates` the slice it checks, so the slice is the verifier's parent.
        let (child, parent) = match dep.dep_type.as_str() {
            "validates" => (dep.from_id.as_str(), dep.to_id.as_str()),
            _ => (dep.to_id.as_str(), dep.from_id.as_str()),
        };
        if let (Some(_), Some(parent)) = (item_ids.get(child), item_ids.get(parent)) {
            parents.entry(child).or_default().push(parent.clone());
        }
    }
    let mut executions: BTreeMap<&str, Vec<&GraphExecution>> = BTreeMap::new();
    for execution in executions_rows {
        executions
            .entry(execution.work_item_id.as_str())
            .or_default()
            .push(execution);
    }
    for item in items {
        let role = item.campaign_role.as_deref().unwrap_or("");
        // `s<N>v` checks slice N; `ec` verifies the whole change.
        let verifier = role == "ec" || (role.starts_with('s') && role.ends_with('v'));
        let item_node_id = item_ids[item.id.as_str()].clone();
        let mut runs = executions.remove(item.id.as_str()).unwrap_or_default();
        runs.sort_by_key(|run| (run.created_at, run.id.as_str()));
        let mut run_states = Vec::new();
        for (index, run) in runs.iter().enumerate() {
            let state = execution_state(run);
            run_states.push(state);
            let mut label = "Mason".to_owned();
            if index > 0 {
                label.push_str(&format!(" · attempt {}", index + 1));
            }
            let mut node = Node::new(format!("execution:{}", run.id), "execution", label, state)
                .parents(std::slice::from_ref(&item_node_id))
                .detail(execution_detail(run));
            node.group = Some(item_node_id.clone());
            node.started_at_ms = run.started_at;
            node.ended_at_ms = run.completed_at.or(run.terminalized_at);
            node.background_task_id = Some(run.background_task_id.clone());
            if state == State::Failed {
                let (failure, causes) = app_failure_state(
                    run.terminal_reason.as_deref(),
                    run.last_error.as_deref(),
                    run.policy_refusal_json.as_deref(),
                );
                node.failure = Some(failure);
                node.causes = causes.map(|causes| json!(causes));
            }
            if state == State::Paused {
                node.paused_at_ms = run.paused_at;
                node.paused_reason = run
                    .paused_reason
                    .as_deref()
                    .filter(|reason| !reason.trim().is_empty())
                    .map(|reason| reason.chars().take(200).collect())
                    .or_else(|| {
                        matches!(
                            run.task_state.as_deref(),
                            Some("detached_running" | "detached_pending")
                        )
                        .then(|| PARKED_REASON.to_owned())
                    });
            }
            node.created_at = run.created_at;
            (node.model, node.variant) = task_model(run.model_json.as_deref());
            node.session = session_ref(store, Some(&run.background_task_id), None)?;
            nodes.push(node);
        }
        let mut item_parents = parents.remove(item.id.as_str()).unwrap_or_default();
        item_parents.sort();
        item_parents.dedup();
        if item_parents.is_empty() {
            item_parents = item
                .campaign_revision
                .and_then(|revision| mint_ids.get(&revision).cloned())
                .or_else(|| mint_ids.values().last().cloned())
                .map_or_else(|| fallback.to_vec(), |id| vec![id]);
        }
        // V1 slice and verifier roles are `s<N>` and `s<N>v`; a V2 slice keeps its slice key.
        let number = role
            .strip_prefix('s')
            .map(|rest| rest.trim_end_matches('v'))
            .filter(|rest| !rest.is_empty() && rest.bytes().all(|b| b.is_ascii_digit()))
            .unwrap_or(role)
            .to_owned();
        let label = if role == "ec" {
            "Verify the whole change".to_owned()
        } else if verifier {
            format!("Verify slice {number}")
        } else {
            format!("Slice {number}: {}", item.title)
        };
        let mut node = Node::new(
            item_node_id,
            if verifier { "verify" } else { "slice" },
            label,
            item_state(item, &run_states, live),
        )
        .parents(&item_parents);
        node.created_at = item.created_at;
        node.demand = crate::agent_details::slice_demand(store, &item.id)?;
        // A slice's clock follows its latest execution, not dispatch or owner review time.
        node.started_at_ms = runs.last().and_then(|run| run.started_at);
        node.ended_at_ms = runs
            .last()
            .and_then(|run| run.completed_at.or(run.terminalized_at));
        if runs.len() > 1 {
            node.detail = Some(format!("{} runs", runs.len()));
        }
        nodes.push(node);
    }
    Ok(())
}

fn consult_graph(
    store: &AlfonsoCoreStore,
    root: &GraphRoot,
    rows: &ConsultGraphRows,
) -> Result<Graph, ManagerOpError> {
    let live = !is_terminal_phase(&root.phase);
    let numbers = attempt_numbers(&rows.attempts);
    let kind = root.consult_kind.as_str();
    let mut stages = ConsultStages {
        store,
        kind,
        live,
        numbers: &numbers,
        nodes: Vec::new(),
    };
    let own: Vec<&GraphAttempt> = rows
        .attempts
        .iter()
        .filter(|a| a.consult_id == root.id)
        .collect();
    if kind == "verdict" {
        if rows.partitions.is_empty() {
            verdict_stages(&mut stages, &own, &[])?;
        } else {
            partitioned_stages(&mut stages, root, rows, &own)?;
        }
    } else {
        campaign_stages(&mut stages, root, rows, &own)?;
    }
    let title = root
        .prompt
        .as_deref()
        .map(|prompt| clip(prompt, TITLE_MAX_CHARS))
        .filter(|title| !title.is_empty())
        .unwrap_or_else(|| root.id.clone());
    let pause = rows.pauses.iter().find(|pause| pause.consult_id == root.id);
    for node in &mut stages.nodes {
        let held = pause.or_else(|| {
            rows.pauses.iter().find(|pause| {
                rows.attempts.iter().any(|attempt| {
                    attempt.consult_id == pause.consult_id
                        && node.id == format!("attempt:{}", attempt.attempt_id)
                }) || rows.partitions.iter().any(|part| {
                    part.child_consult_id.as_deref() == Some(&pause.consult_id)
                        && node.id
                            == format!(
                                "partition:{}:{}:{}",
                                root.id, part.partition_id, part.generation
                            )
                })
            })
        });
        if let Some(held) =
            held.filter(|_| matches!(node.state, State::Running | State::Pending | State::Paused))
        {
            node.state = State::Paused;
            node.paused_at_ms = Some(held.paused_at);
            node.paused_reason = Some(held.reason.clone());
        }
    }
    Ok(Graph {
        kind: if kind == "verdict" {
            "consult"
        } else {
            "campaign"
        },
        title,
        state: if pause.is_some() {
            State::Paused
        } else {
            consult_state(&root.phase, root.terminal_reason.as_deref())
        },
        pause: pause.map(|pause| (pause.paused_at, pause.reason.clone())),
        nodes: stages.nodes,
    })
}

/// A split consult: one partition node per planned part (a re-planned part is
/// a new generation with the same parents), each child's own stages under it,
/// and the parent's synthesis over the parts.
fn partitioned_stages(
    stages: &mut ConsultStages<'_>,
    root: &GraphRoot,
    rows: &ConsultGraphRows,
    own: &[&GraphAttempt],
) -> Result<(), ManagerOpError> {
    let parent_live = stages.live;
    // The parent classified the question before it was split, so its classify
    // step comes first and the parts hang from it.
    let (classify, rest): (Vec<&GraphAttempt>, Vec<&GraphAttempt>) = own
        .iter()
        .copied()
        .partition(|a| attempt_step(stages.kind, a) == Step::Classify);
    let entry = stages.add(&classify, &[], false)?;
    let mut parts = rows.partitions.clone();
    parts.sort_by_key(|p| (p.partition_id, p.generation));
    let mut part_ids = Vec::new();
    for part in &parts {
        let child_live = part
            .child_phase
            .as_deref()
            .is_some_and(|phase| !is_terminal_phase(phase));
        let state = match part.child_phase.as_deref() {
            Some(phase) => consult_state(phase, part.child_terminal_reason.as_deref()),
            None if !part.active => State::Cancelled,
            None if parent_live => State::Pending,
            None => State::Skipped,
        };
        let mut label = format!("Part {}", part.partition_id);
        if part.generation > 0 {
            label.push_str(&format!(" · attempt {}", part.generation + 1));
        }
        let id = format!(
            "partition:{}:{}:{}",
            root.id, part.partition_id, part.generation
        );
        let mut node = Node::new(id.clone(), "partition", label, state)
            .parents(&entry)
            .detail((!part.active).then(|| "replaced".to_owned()));
        node.created_at = part.created_at;
        node.started_at_ms = Some(part.created_at);
        node.ended_at_ms = part
            .child_phase
            .as_deref()
            .filter(|phase| is_terminal_phase(phase))
            .and(part.child_updated_at);
        stages.nodes.push(node);
        if part.active {
            part_ids.push(id.clone());
        }
        if let Some(child) = &part.child_consult_id {
            let attempts: Vec<&GraphAttempt> = rows
                .attempts
                .iter()
                .filter(|a| &a.consult_id == child)
                .collect();
            let was_live = stages.live;
            stages.live = child_live;
            verdict_stages(stages, &attempts, std::slice::from_ref(&id))?;
            stages.live = was_live;
        }
    }
    verdict_stages(stages, &rest, &part_ids)?;
    Ok(())
}

/// A V1 campaign (`spec` or the older named `campaign` loop): classify, gather,
/// clarifying questions, one round node per panel round holding its seats and
/// aggregator, decisions, the slice plan and mint, then slices and masons.
fn campaign_stages(
    stages: &mut ConsultStages<'_>,
    root: &GraphRoot,
    rows: &ConsultGraphRows,
    own: &[&GraphAttempt],
) -> Result<(), ManagerOpError> {
    let kind = stages.kind;
    let live = stages.live;
    let of = |step: Step| -> Vec<&GraphAttempt> {
        own.iter()
            .copied()
            .filter(|a| attempt_step(kind, a) == step)
            .collect()
    };
    let mut tail = Vec::new();
    let classify = stages.add(&of(Step::Classify), &tail, false)?;
    tail = nonempty_or(classify, &tail);
    let gather = stages.add(&of(Step::Gather), &tail, false)?;
    tail = nonempty_or(gather, &tail);
    let (clarify, decisions): (Vec<&GraphAsk>, Vec<&GraphAsk>) = rows
        .asks
        .iter()
        .partition(|ask| ask.scope.as_deref() == Some("spec clarification"));
    let mut clarify_ids = Vec::new();
    for ask in clarify {
        let node = ask_node(ask, "clarify", live, &tail);
        clarify_ids.push(node.id.clone());
        stages.nodes.push(node);
    }
    tail = nonempty_or(clarify_ids, &tail);
    let plan = stages.add(&of(Step::Plan), &tail, false)?;
    tail = nonempty_or(plan, &tail);

    let in_rounds = |a: &GraphAttempt| {
        a.round >= 0
            && matches!(
                attempt_step(kind, a),
                Step::Seat
                    | Step::Regather
                    | Step::RulingApplication
                    | Step::Aggregate
                    | Step::Discussion
                    | Step::Other
            )
    };
    let mut rounds: BTreeMap<i64, i64> = rows
        .rounds
        .iter()
        .filter(|r| r.consult_id == root.id)
        .map(|r| (r.round, r.created_at))
        .collect();
    for attempt in own.iter().filter(|a| in_rounds(a)) {
        rounds.entry(attempt.round).or_insert(attempt.created_at);
    }
    // When a round's aggregator escalates to the owner, the store pre-seats the
    // next round's panel before anyone knows whether that round will run. Once
    // the campaign has run as many rounds as its cap allows, such a round is
    // ruled out: it is left out rather than shown as not started, and the
    // decisions that follow hang from the step that really ran last. Rounds are
    // counted by the attempts they hold, not by their stored index, because a
    // refire continues its source's round numbering.
    if let Some(cap) = root.round_cap {
        let ran: std::collections::BTreeSet<i64> = own
            .iter()
            .filter(|a| in_rounds(a))
            .map(|a| a.round)
            .collect();
        if ran.len() as i64 >= cap {
            rounds.retain(|round, _| ran.contains(round));
        }
    }
    // Historical decisions have no structured round, so their dependency keeps
    // using the latest round step that began before the question was asked.
    let mut anchors: Vec<(i64, String)> = Vec::new();
    let mut round_aggregates = BTreeMap::new();
    for (round, created_at) in &rounds {
        let round_id = format!("round:{}:{round}", root.id);
        let round_attempts: Vec<&GraphAttempt> = own
            .iter()
            .copied()
            .filter(|a| a.round == *round && in_rounds(a))
            .collect();
        let pick = |steps: &[Step]| -> Vec<&GraphAttempt> {
            round_attempts
                .iter()
                .copied()
                .filter(|a| steps.contains(&attempt_step(kind, a)))
                .collect()
        };
        // Round nodes summarize the panel. Later panels depend directly on the
        // preceding aggregator, rather than using the summary as a model step.
        let parent = if round == rounds.keys().next().unwrap() {
            vec![round_id.clone()]
        } else {
            tail.clone()
        };
        let first = stages.nodes.len();
        // Refire rulings and targeted regather run before the panel is sent.
        let rulings = stages.add(&pick(&[Step::RulingApplication]), &parent, false)?;
        let before_gather = nonempty_or(rulings.clone(), &parent);
        let regather = stages.add(&pick(&[Step::Regather]), &before_gather, false)?;
        let before_seats = nonempty_or(regather, &before_gather);
        let seats = stages.add(&pick(&[Step::Seat]), &before_seats, false)?;
        let seat_parents = nonempty_or(seats, &before_seats);
        stages.add(&pick(&[Step::Discussion]), &seat_parents, false)?;
        let aggregates =
            stages.add(&pick(&[Step::Aggregate, Step::Other]), &seat_parents, false)?;
        for node in &mut stages.nodes[first..] {
            node.group = Some(round_id.clone());
        }
        round_aggregates.insert(*round, aggregates.clone());
        let child_states: Vec<State> = stages.nodes[first..].iter().map(|n| n.state).collect();
        let seat_states: Vec<State> = stages.nodes[first..]
            .iter()
            .filter(|n| n.kind == "seat")
            .map(|n| n.state)
            .collect();
        let started = stages.nodes[first..]
            .iter()
            .filter_map(|n| n.started_at_ms)
            .min();
        let ended = (!child_states.is_empty()
            && !child_states
                .iter()
                .any(|s| matches!(s, State::Running | State::Pending)))
        .then(|| {
            stages.nodes[first..]
                .iter()
                .filter_map(|n| n.ended_at_ms)
                .max()
        })
        .flatten();
        let detail = (!seat_states.is_empty()).then(|| {
            let slots: std::collections::BTreeSet<&str> = round_attempts
                .iter()
                .filter(|a| attempt_step(kind, a) == Step::Seat)
                .filter_map(|a| a.subject_key.split_once(':').map(|(slot, _)| slot))
                .collect();
            let answered: std::collections::BTreeSet<&str> = round_attempts
                .iter()
                .filter(|a| attempt_step(kind, a) == Step::Seat && a.state == "replied")
                .filter_map(|a| a.subject_key.split_once(':').map(|(slot, _)| slot))
                .collect();
            format!("{} of {} seats", answered.len(), slots.len())
        });
        let mut node = Node::new(
            round_id.clone(),
            "round",
            format!("Round {}", round + 1),
            group_state(&child_states, live),
        )
        .parents(&tail)
        .detail(detail);
        node.created_at = *created_at;
        node.started_at_ms = started;
        node.ended_at_ms = ended;
        stages.nodes.push(node);
        anchors.push((*created_at, round_id.clone()));
        for id in aggregates.iter().chain(&rulings) {
            if let Some(node) = stages.nodes.iter().find(|n| &n.id == id) {
                anchors.push((node.started_at_ms.unwrap_or(node.created_at), id.clone()));
            }
        }
        tail = nonempty_or(aggregates, &seat_parents);
    }
    anchors.sort();
    let gather_tail = tail.clone();
    for ask in decisions {
        let anchor = anchors
            .iter()
            .rev()
            .find(|(at, _)| *at <= ask.asked_at)
            .map(|(_, id)| vec![id.clone()]);
        let parents = ask
            .round
            .and_then(|round| round_aggregates.get(&round))
            .cloned()
            .filter(|parents| !parents.is_empty())
            .or(anchor)
            .unwrap_or_else(|| gather_tail.clone());
        let mut node = ask_node(ask, "decision", live, &parents);
        node.group = ask.round.map(|round| format!("round:{}:{round}", root.id));
        stages.nodes.push(node);
    }
    let slice_plan = stages.add(&of(Step::SlicePlan), &tail, false)?;
    let synthesis = stages.add(&of(Step::Synthesis), &tail, false)?;
    tail = nonempty_or([slice_plan, synthesis].concat(), &tail);
    let mut mint_ids = BTreeMap::new();
    for mint in &rows.mints {
        let id = format!("mint:{}:{}", root.id, mint.revision);
        let label = if mint.revision > 0 {
            format!("Mint · revision {}", mint.revision + 1)
        } else {
            "Mint".to_owned()
        };
        let mut node = Node::new(id.clone(), "mint", label, State::Done).parents(&tail);
        node.created_at = mint.created_at;
        node.started_at_ms = Some(mint.created_at);
        node.ended_at_ms = Some(mint.created_at);
        stages.nodes.push(node);
        mint_ids.insert(mint.revision, id);
    }
    graph_nodes(
        stages.store,
        &rows.items,
        &rows.deps,
        &rows.executions,
        &mint_ids,
        &tail,
        live,
        &mut stages.nodes,
    )?;
    let unplaced: Vec<&GraphAttempt> = of(Step::Other)
        .into_iter()
        .filter(|a| !in_rounds(a))
        .collect();
    stages.add(&unplaced, &tail, false)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use prefrontal_core_store::work_graph_fixtures as fx;
    use serde_json::json;

    fn store() -> (prefrontal_test_support::ScratchDir, AlfonsoCoreStore) {
        let dir = prefrontal_test_support::ScratchDir::new("work-graph");
        let store =
            prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
                "work-graph",
                dir.path().join("store.db").to_string_lossy(),
            ))
            .unwrap();
        (dir, store)
    }

    fn graph(store: &AlfonsoCoreStore, id: &str) -> Value {
        build(store, json!({ "id": id })).unwrap()
    }

    #[test]
    fn work_graph_finalized_legacy_pause_never_overrides_settlement() {
        use prefrontal_core::manager::ManagerTaskStore;
        for (campaign, task, execution) in [(fx::CAMPAIGN, "bg_wg_s2b", "execution:x_wg_s2b")] {
            let (dir, store) = store();
            fx::seed_campaign(&store).unwrap();
            assert!(store
                .record_task_pause(task, "head-wg", "review", None, fx::T + 60_000)
                .unwrap());
            store.mark_finalized(task, fx::T + 70_000).unwrap();
            let conn = rusqlite::Connection::open(dir.path().join("store.db")).unwrap();
            conn.execute("UPDATE manager_task SET task_state='completed',status_snapshot='completed' WHERE background_task_id=?1", [task]).unwrap();
            conn.execute("UPDATE work_items SET status='done' WHERE id=(SELECT work_item_id FROM work_item_executions WHERE background_task_id=?1)", [task]).unwrap();
            let settled = build_at(&store, json!({"id":campaign}), fx::T + 100_000).unwrap();
            assert_eq!(node(&settled, execution)["state"], "done");
            assert_eq!(
                store.get_task_pause(task).unwrap().unwrap().resumed_at,
                Some(fx::T + 70_000)
            );

            // Old stores may have neither a closed pause row nor a closing event.
            conn.execute(
                "UPDATE manager_task_pause SET resumed_at=NULL WHERE background_task_id=?1",
                [task],
            )
            .unwrap();
            conn.execute("DELETE FROM manager_task_pause_event WHERE background_task_id=?1 AND kind='settled'", [task]).unwrap();
            let legacy = build_at(&store, json!({"id":campaign}), fx::T + 100_000).unwrap();
            let execution = node(&legacy, execution);
            assert_eq!(execution["state"], "done");
            assert!(execution.get("runState").is_none());
            assert!(execution.get("pausedAtMs").is_none());
            assert!(execution.get("pausedReason").is_none());
            assert_eq!(execution["pausedTotalMs"], 10_000);
            let task = store.get_task(task).unwrap().unwrap();
            assert_eq!(
                crate::work_run_state::for_task(
                    &store,
                    &task,
                    Some(fx::T + 60_000),
                    fx::T + 100_000
                )
                .unwrap()
                .0,
                None
            );
        }
    }

    fn node<'a>(graph: &'a Value, id: &str) -> &'a Value {
        graph["nodes"]
            .as_array()
            .unwrap()
            .iter()
            .find(|node| node["id"] == id)
            .unwrap_or_else(|| panic!("no node {id} in {graph:#}"))
    }

    fn of_kind<'a>(graph: &'a Value, kind: &str) -> Vec<&'a Value> {
        graph["nodes"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|node| node["kind"] == kind)
            .collect()
    }

    fn attempt_node_id(attempt: &fx::Attempt<'_>) -> String {
        format!("attempt:{}", fx::attempt_id(attempt))
    }

    fn seat<'a>(
        consult: &'a str,
        kind: &'a str,
        round: i64,
        subject: &'a str,
        n: i64,
    ) -> fx::Attempt<'a> {
        fx::Attempt {
            consult,
            kind,
            phase: "fanout",
            round,
            subject,
            n,
            replacement: 0,
            state: "replied",
            created: 0,
            sent: None,
            settled: None,
            model: "",
            variant: None,
            error: None,
            cause: None,
        }
    }

    fn gather_of(consult: &str, kind: &str) -> String {
        attempt_node_id(&fx::Attempt {
            phase: "gather",
            round: -1,
            subject: "",
            ..seat(consult, kind, 0, "", 1)
        })
    }

    #[test]
    fn work_graph_convergence_group_uses_recorded_round_not_next_panel_clock() {
        let (_dir, store) = store();
        fx::seed_grouped_campaign(&store).unwrap();
        let reply = graph(&store, fx::GROUPED_CAMPAIGN);
        let round0 = format!("round:{}:0", fx::GROUPED_CAMPAIGN);
        let round1 = format!("round:{}:1", fx::GROUPED_CAMPAIGN);
        let aggregate0 = reply["nodes"]
            .as_array()
            .unwrap()
            .iter()
            .find(|n| n["kind"] == "aggregate" && n["group"] == round0)
            .unwrap();
        let ask = node(&reply, "ask:opaque-convergence-question");
        assert_eq!(ask["group"], round0);
        assert_eq!(ask["parents"], json!([aggregate0["id"]]));
        assert!(node(&reply, &round1).is_object());
        let nodes = reply["nodes"].as_array().unwrap();
        let seats: Vec<_> = nodes.iter().filter(|n| n["kind"] == "seat").collect();
        assert_eq!(seats.len(), 3);
        assert_eq!(seats[0]["state"], "failed");
        assert_eq!(seats[0]["group"], round0);
        assert_eq!(seats[1]["group"], round0);
        assert_eq!(seats[2]["group"], round1);
        for id in [
            "execution:grouped-execution-first",
            "execution:grouped-execution-retry",
        ] {
            assert_eq!(node(&reply, id)["group"], "item:grouped-slice");
            assert_eq!(node(&reply, id)["parents"], json!(["item:grouped-slice"]));
        }
        assert!(nodes
            .iter()
            .filter(|n| n["kind"] == "gather" || n["kind"] == "round" || n["kind"] == "slice")
            .all(|n| n.get("group").is_none()));
        let c = rusqlite::Connection::open(_dir.path().join("store.db")).unwrap();
        c.execute("UPDATE ask_requests SET spec_round=NULL,context='Owner-loop decision for spec round 0' WHERE request_id='opaque-convergence-question'",[]).unwrap();
        let historical = graph(&store, fx::GROUPED_CAMPAIGN);
        let ask = node(&historical, "ask:opaque-convergence-question");
        assert!(ask.get("group").is_none());
        assert_eq!(ask["parents"], json!([round1]));
        for context in [
            r#"{"specRound":0}"#,
            r#"{"specRound":"0"}"#,
            r#"{"specRound":-1}"#,
            r#"{"specRound":1.5}"#,
            "not json",
        ] {
            c.execute(
                "UPDATE ask_requests SET context=?1 WHERE request_id='opaque-convergence-question'",
                [context],
            )
            .unwrap();
            assert!(node(
                &graph(&store, fx::GROUPED_CAMPAIGN),
                "ask:opaque-convergence-question"
            )
            .get("group")
            .is_none());
        }
    }

    #[test]
    fn work_graph_failed_execution_says_why_and_moves_the_version() {
        let (dir, store) = store();
        fx::seed_campaign(&store).unwrap();
        let sql = rusqlite::Connection::open(dir.path().join("store.db")).unwrap();
        let end = |reason: Option<&str>, error: Option<&str>| {
            sql.execute(
                "UPDATE manager_task SET terminal_reason=?1,last_error=?2,progress_json=?3
                 WHERE background_task_id='bg_wg_s2a'",
                [
                    reason,
                    error,
                    Some(r#"{"providerPolicyRefusal":{"provider":"openai","providerCode":"cyber_policy","refusedAt":1}}"#),
                ],
            )
            .unwrap();
            graph(&store, fx::CAMPAIGN)
        };
        let silent = end(None, None);
        assert_eq!(
            node(&silent, "execution:x_wg_s2a")["failure"],
            "It ended with an error."
        );
        let told = end(
            Some("provider_policy_refusal"),
            Some("provider_policy_refusal: provider openai: cyber_policy in run run-sid-secret"),
        );
        assert_eq!(
            node(&told, "execution:x_wg_s2a")["failure"],
            "The model's provider refused the request under its usage rules. provider openai: cyber_policy"
        );
        assert_ne!(told["version"], silent["version"]);
        for id in ["execution:x_wg_s1", "execution:x_wg_s2b"] {
            assert!(node(&told, id).get("failure").is_none(), "{id}");
        }
    }

    #[test]
    fn work_graph_truncated_round_group_can_name_an_omitted_summary() {
        let (_dir, store) = store();
        fx::seed_truncated_group_campaign(&store).unwrap();
        let reply = graph(&store, fx::TRUNCATED_GROUP_CAMPAIGN);
        assert_eq!(reply["truncated"], true);
        assert_eq!(reply["total"], 1001);
        let nodes = reply["nodes"].as_array().unwrap();
        assert_eq!(nodes.len(), 1000);
        let seat = nodes.iter().find(|n| n["kind"] == "seat").unwrap();
        assert_eq!(
            seat["group"],
            format!("round:{}:0", fx::TRUNCATED_GROUP_CAMPAIGN)
        );
        assert!(!nodes.iter().any(|n| n["id"] == seat["group"]));
    }

    #[test]
    fn work_graph_live_consult_seats_retries_and_sessions() {
        let (_dir, store) = store();
        fx::seed_live_consult(&store).unwrap();
        let reply = graph(&store, fx::LIVE_CONSULT);
        assert_eq!(reply["kind"], "consult");
        assert_eq!(reply["state"], "running");
        assert_eq!(
            reply["title"],
            "Is the new cache invalidation safe under concurrent writers?"
        );
        assert!(reply.get("truncated").is_none());
        let kinds: Vec<&str> = reply["nodes"]
            .as_array()
            .unwrap()
            .iter()
            .map(|n| n["kind"].as_str().unwrap())
            .collect();
        assert_eq!(
            kinds,
            ["classify", "gather", "seat", "seat", "seat", "seat"]
        );
        let gather_id = gather_of(fx::LIVE_CONSULT, "verdict");
        let gather = node(&reply, &gather_id);
        assert_eq!(gather["state"], "done");
        assert_eq!(gather["parents"].as_array().unwrap().len(), 1);
        // The session is the bound form Entorhinal registered, so the phone's
        // Thalamus open joins exactly as it does for a worker.
        let raw = fx::attempt_session(&fx::Attempt {
            phase: "gather",
            round: -1,
            subject: "",
            ..seat(fx::LIVE_CONSULT, "verdict", 0, "", 1)
        });
        assert_eq!(
            gather["session"],
            json!({"runner":"broca","harness":"broca","session":crate::entorhinal_session_sync::bind_session(&raw)})
        );
        let classify = &reply["nodes"][0];
        assert_eq!(
            classify["session"],
            Value::Null,
            "unregistered sessions stay null"
        );
        let seat0 = node(
            &reply,
            &attempt_node_id(&seat(
                fx::LIVE_CONSULT,
                "verdict",
                0,
                "slot0:anthropic/claude-opus-5-5",
                1,
            )),
        );
        assert_eq!(seat0["label"], "Seat 1");
        assert_eq!(seat0["model"], "anthropic/claude-opus-5-5");
        assert_eq!(seat0["variant"], "xhigh");
        assert_eq!(seat0["state"], "done");
        assert_eq!(seat0["parents"], json!([gather_id]));
        let seat1 = node(
            &reply,
            &attempt_node_id(&seat(
                fx::LIVE_CONSULT,
                "verdict",
                0,
                "slot1:openai/gpt-6-astra",
                1,
            )),
        );
        assert_eq!(seat1["state"], "running");
        assert!(seat1.get("endedAtMs").is_none());
        let failed = node(
            &reply,
            &attempt_node_id(&seat(
                fx::LIVE_CONSULT,
                "verdict",
                0,
                "slot2:xai/grok-4.7",
                1,
            )),
        );
        assert_eq!(failed["state"], "failed");
        assert_eq!(failed["detail"], "failed: provider refused");
        let retry = node(
            &reply,
            &attempt_node_id(&seat(
                fx::LIVE_CONSULT,
                "verdict",
                0,
                "slot2:xai/grok-4.7",
                2,
            )),
        );
        assert_eq!(retry["label"], "Seat 3 · attempt 2");
        assert_eq!(retry["state"], "pending");
        assert_eq!(
            retry["parents"], failed["parents"],
            "a retry shares its first try's parents"
        );
    }

    #[test]
    fn work_graph_partitioned_consult_hangs_each_part_under_its_partition() {
        let (_dir, store) = store();
        fx::seed_split_consult(&store).unwrap();
        let reply = graph(&store, fx::SPLIT_CONSULT);
        assert_eq!(reply["kind"], "consult");
        assert_eq!(reply["state"], "done");
        let parts = of_kind(&reply, "partition");
        assert_eq!(parts.len(), 2);
        assert_eq!(parts[0]["label"], "Part 1");
        assert!(parts.iter().all(|p| p["state"] == "done"));
        let classify = &of_kind(&reply, "classify")[0];
        assert!(
            parts
                .iter()
                .all(|p| p["parents"] == json!([classify["id"]])),
            "the parent classified before it split"
        );
        for (index, child) in ["ct_wg_split_p1", "ct_wg_split_p2"].iter().enumerate() {
            let gather = node(&reply, &gather_of(child, "verdict"));
            assert_eq!(gather["parents"], json!([parts[index]["id"]]));
        }
        let syntheses = of_kind(&reply, "synthesis");
        assert_eq!(syntheses.len(), 3, "one per part and one for the whole");
        let parent_synthesis = syntheses
            .iter()
            .find(|n| {
                n["id"]
                    .as_str()
                    .unwrap()
                    .contains(&format!("{}:synthesize", fx::SPLIT_CONSULT))
            })
            .unwrap();
        assert_eq!(
            parent_synthesis["parents"],
            json!([parts[0]["id"], parts[1]["id"]])
        );
        assert!(of_kind(&reply, "seat").iter().all(|s| s["state"] == "done"));
        assert_eq!(
            of_kind(&reply, "seat")
                .iter()
                .filter(|s| !s["session"].is_null())
                .count(),
            2
        );
    }

    #[test]
    fn work_graph_v1_campaign_rounds_slices_and_relaunched_masons() {
        let (_dir, store) = store();
        fx::seed_campaign(&store).unwrap();
        let reply = graph(&store, fx::CAMPAIGN);
        assert_eq!(reply["kind"], "campaign");
        assert_eq!(reply["state"], "running");
        let round_id = format!("round:{}:0", fx::CAMPAIGN);
        let round = node(&reply, &round_id);
        assert_eq!(round["label"], "Round 1");
        assert_eq!(round["detail"], "2 of 2 seats");
        assert_eq!(round["state"], "done");
        let clarify = node(&reply, "ask:ask_wg_clarify");
        assert_eq!(clarify["kind"], "clarify");
        assert_eq!(round["parents"], json!([clarify["id"]]));
        assert!(of_kind(&reply, "seat")
            .iter()
            .all(|s| s["parents"] == json!([round_id])));
        let aggregate = &of_kind(&reply, "aggregate")[0];
        assert_eq!(aggregate["parents"].as_array().unwrap().len(), 2);
        let decision = node(&reply, "ask:ask_wg_decision");
        assert_eq!(decision["kind"], "decision");
        assert_eq!(decision["label"], "Convergence decision");
        assert_eq!(decision["parents"], json!([aggregate["id"]]));
        let mint = node(&reply, &format!("mint:{}:0", fx::CAMPAIGN));
        assert_eq!(mint["parents"], json!([of_kind(&reply, "mint")[0]["id"]]));
        let item = |role: &str| format!("item:wi:{}:0:{role}", fx::CAMPAIGN);
        let s1 = node(&reply, &item("s1"));
        assert_eq!(s1["kind"], "slice");
        assert_eq!(s1["label"], "Slice 1: Move the loader into routing-core");
        assert_eq!(s1["state"], "done");
        assert_eq!(s1["parents"], json!([mint["id"]]));
        let verify = node(&reply, &item("s1v"));
        assert_eq!(verify["kind"], "verify");
        assert_eq!(verify["parents"], json!([s1["id"]]));
        let s2 = node(&reply, &item("s2"));
        assert_eq!(s2["parents"], json!([s1["id"]]));
        assert_eq!(s2["state"], "running");
        assert_eq!(s2["detail"], "2 runs");
        let first = node(&reply, "execution:x_wg_s2a");
        assert_eq!(first["label"], "Mason");
        assert_eq!(first["state"], "failed");
        assert_eq!(first["detail"], "relaunched");
        assert_eq!(first["parents"], json!([s2["id"]]));
        let rerun = node(&reply, "execution:x_wg_s2b");
        assert_eq!(rerun["label"], "Mason · attempt 2");
        assert_eq!(rerun["state"], "running");
        assert_eq!(
            rerun["parents"],
            json!([s2["id"]]),
            "a re-run execution keeps the slice as its parent"
        );
        assert_eq!(
            rerun["session"],
            json!({"runner":"broca","harness":"broca","session":"alfonso:session-bg_wg_s2b"})
        );
        assert_eq!(rerun["model"], "anthropic/claude-opus-5-5");
        assert_eq!(rerun["variant"], "high");
        assert_eq!(first["session"], Value::Null);
        assert!(of_kind(&reply, "execution").len() == 3);
    }

    #[test]
    fn work_graph_paused_execution_and_resumed_execution() {
        let (_dir, store) = store();
        fx::seed_campaign(&store).unwrap();
        let task = prefrontal_core::manager::store::ManagerTaskStore::get_task(&store, "bg_wg_s2b")
            .unwrap()
            .unwrap();
        let reason = "Review the routing switch before continuing";
        assert!(store
            .record_task_pause(
                "bg_wg_s2b",
                task.parent_session_id.as_deref().unwrap(),
                reason,
                None,
                fx::T + 25_000
            )
            .unwrap());
        let paused = graph(&store, fx::CAMPAIGN);
        let execution = node(&paused, "execution:x_wg_s2b");
        assert_eq!(execution["state"], "paused");
        assert_eq!(execution["pausedAtMs"], fx::T + 25_000);
        assert_eq!(execution["pausedReason"], reason);
        assert_eq!(execution["session"]["session"], "alfonso:session-bg_wg_s2b");
        let execution_paused_total = execution["pausedTotalMs"].clone();
        let later = build_at(
            &store,
            json!({"id": fx::CAMPAIGN}),
            fx::T + 100_000 + 60_000,
        )
        .unwrap();
        assert_eq!(
            node(&paused, &format!("item:wi:{}:0:s2", fx::CAMPAIGN))["state"],
            "paused"
        );
        for other in paused["nodes"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|n| n["state"] != "paused")
        {
            assert!(other.get("pausedAtMs").is_none());
            assert!(other.get("pausedReason").is_none());
        }

        store
            .complete_task_resume("bg_wg_s2b", fx::T + 26_000)
            .unwrap();
        let resumed = graph(&store, fx::CAMPAIGN);
        let execution = node(&resumed, "execution:x_wg_s2b");
        assert_eq!(execution["state"], "running");
        assert!(execution.get("pausedAtMs").is_none());
        assert!(execution.get("pausedReason").is_none());
        assert_eq!(
            node(&resumed, &format!("item:wi:{}:0:s2", fx::CAMPAIGN))["state"],
            "running"
        );
        assert_ne!(paused["version"], resumed["version"]);
        assert_eq!(later["version"], paused["version"]);
        assert_ne!(
            node(&later, "execution:x_wg_s2b")["pausedTotalMs"],
            execution_paused_total
        );

        for reason in ["", &"界".repeat(201)] {
            assert!(store
                .record_task_pause(
                    "bg_wg_s2b",
                    task.parent_session_id.as_deref().unwrap(),
                    reason,
                    None,
                    fx::T + 27_000
                )
                .unwrap());
            let reply = graph(&store, fx::CAMPAIGN);
            let execution = node(&reply, "execution:x_wg_s2b");
            assert_eq!(execution["state"], "paused");
            assert_eq!(execution["pausedAtMs"], fx::T + 27_000);
            if reason.is_empty() {
                assert!(execution.get("pausedReason").is_none());
            } else {
                assert_eq!(execution["pausedReason"], "界".repeat(200));
            }
            store
                .complete_task_resume("bg_wg_s2b", fx::T + 28_000)
                .unwrap();
        }
    }

    #[test]
    fn work_graph_shows_a_parked_worker_as_paused_until_it_is_resumed() {
        let (dir, store) = store();
        fx::seed_campaign(&store).unwrap();
        let conn = rusqlite::Connection::open(dir.path().join("store.db")).unwrap();
        let set = |state: &str, progress: Option<&str>| {
            conn.execute(
                "UPDATE manager_task SET task_state=?1,progress_json=?2,time_updated=?3
                 WHERE background_task_id='bg_wg_s2b'",
                rusqlite::params![state, progress, fx::T + 30_000],
            )
            .unwrap();
        };
        let hold = json!({"hostCrashHold": {"at": fx::T + 25_000}}).to_string();
        for (progress, since) in [
            (None, fx::T + 30_000),
            (Some(hold.as_str()), fx::T + 25_000),
        ] {
            set("detached_running", progress);
            let parked = graph(&store, fx::CAMPAIGN);
            let execution = node(&parked, "execution:x_wg_s2b");
            assert_eq!(execution["state"], "paused");
            assert_eq!(execution["pausedAtMs"], since);
            assert_eq!(
                execution["pausedReason"],
                "It waits until its Fonso resumes it."
            );
            assert_eq!(
                execution["runState"],
                json!({"state":"paused","sinceMs":since})
            );
            assert_eq!(
                node(&parked, &format!("item:wi:{}:0:s2", fx::CAMPAIGN))["state"],
                "paused"
            );
        }

        set("running", None);
        let resumed = graph(&store, fx::CAMPAIGN);
        let execution = node(&resumed, "execution:x_wg_s2b");
        assert_eq!(execution["state"], "running");
        assert!(execution.get("pausedAtMs").is_none());
        assert!(execution.get("pausedReason").is_none());
    }

    #[test]
    fn work_graph_run_state_live_paused_and_old_reader() {
        let (_dir, store) = store();
        fx::seed_campaign(&store).unwrap();
        prefrontal_core_store::agent_details_fixtures::seed_run_state(
            &store,
            "bg_wg_s2b",
            "running",
            fx::T + 20_000,
        )
        .unwrap();
        let live = build_at(
            &store,
            serde_json::json!({"id":fx::CAMPAIGN}),
            fx::T + 40_000,
        )
        .unwrap();
        let execution = node(&live, "execution:x_wg_s2b");
        assert_eq!(execution["runState"]["state"], "running");
        assert_eq!(execution["runState"]["sinceMs"], fx::T + 20_000);
        assert_eq!(execution["pausedTotalMs"], 0);
        #[derive(Deserialize)]
        struct OldNode {
            id: String,
            state: String,
            session: Option<serde_json::Value>,
        }
        let old: OldNode = serde_json::from_value(execution.clone()).unwrap();
        assert_eq!(old.id, "execution:x_wg_s2b");
        assert_eq!(old.state, "running");
        assert!(old.session.is_some());
        store
            .record_task_pause("bg_wg_s2b", "head-wg", "First", None, fx::T + 25_000)
            .unwrap();
        store
            .complete_task_resume("bg_wg_s2b", fx::T + 26_000)
            .unwrap();
        store
            .record_task_pause("bg_wg_s2b", "head-wg", "Second", None, fx::T + 30_000)
            .unwrap();
        let paused = build_at(
            &store,
            serde_json::json!({"id":fx::CAMPAIGN}),
            fx::T + 40_000,
        )
        .unwrap();
        let execution = node(&paused, "execution:x_wg_s2b");
        assert_eq!(
            execution["runState"],
            serde_json::json!({"state":"paused","sinceMs":fx::T + 30_000})
        );
        assert_eq!(execution["pausedTotalMs"], 11_000);
        assert!(paused["nodes"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|node| node["kind"] != "execution")
            .all(|node| node.get("runState").is_none()));
    }

    /// A finished node shows only its pause total, so archiving its texts
    /// changes nothing and building the graph restores none of them. A
    /// reopened task needs its run again.
    #[test]
    fn work_graph_finalized_node_restores_no_archived_payload() {
        use prefrontal_core::manager::ManagerTaskStore;
        use prefrontal_core_store::payload_archive::{blob_reads_on_this_thread, move_batch};

        let (dir, store) = store();
        fx::seed_campaign(&store).unwrap();
        store
            .record_task_pause("bg_wg_s2b", "head-wg", "review", None, fx::T + 60_000)
            .unwrap();
        store.mark_finalized("bg_wg_s2b", fx::T + 70_000).unwrap();
        let conn = rusqlite::Connection::open(dir.path().join("store.db")).unwrap();
        let body = "payload".repeat(1024);
        conn.execute(
            "UPDATE manager_task SET task_state='completed',status_snapshot='completed',
                 substrate_run_json=?1,routing_json=?2,initial_prompt_json=?3,time_updated=?4
             WHERE background_task_id='bg_wg_s2b'",
            rusqlite::params![
                json!({"latest_run_id":"run-1","body":body}).to_string(),
                json!({"route":body}).to_string(),
                json!({"parts":[body]}).to_string(),
                fx::T + 70_000,
            ],
        )
        .unwrap();
        // An old store can have left the pause open.
        conn.execute(
            "UPDATE manager_task_pause SET resumed_at=NULL WHERE background_task_id='bg_wg_s2b'",
            [],
        )
        .unwrap();
        let build = || build_at(&store, json!({"id":fx::CAMPAIGN}), fx::T + 100_000).unwrap();
        let inline = build();
        assert_eq!(node(&inline, "execution:x_wg_s2b")["pausedTotalMs"], 10_000);

        {
            // Only a task that has been quiet for ten minutes is archived.
            let _clock = prefrontal_core_store::InjectedClock::set(fx::T + 700_000);
            move_batch(&conn, 64, 16 * 1024 * 1024).unwrap();
        }
        let before = blob_reads_on_this_thread();
        store.get_task("bg_wg_s2b").unwrap().unwrap();
        assert_eq!(blob_reads_on_this_thread() - before, 3);
        let before = blob_reads_on_this_thread();
        assert_eq!(build(), inline);
        assert_eq!(blob_reads_on_this_thread(), before);

        conn.execute(
            "UPDATE manager_task SET finalized_at=NULL,task_state='running',status_snapshot='running'
             WHERE background_task_id='bg_wg_s2b'",
            [],
        )
        .unwrap();
        let reopened = build();
        let execution = node(&reopened, "execution:x_wg_s2b");
        assert_eq!(execution["runState"]["state"], "paused");
        assert!(blob_reads_on_this_thread() > before);
    }

    #[test]
    fn work_graph_running_node_reads_no_whole_run_document() {
        let (_dir, store) = store();
        fx::seed_campaign(&store).unwrap();
        prefrontal_core_store::agent_details_fixtures::seed_run_state(
            &store,
            "bg_wg_s2b",
            "running",
            fx::T + 20_000,
        )
        .unwrap();
        // A worker's run document keeps every request it sent and reaches
        // megabytes; a node shows only its run state.
        let request =
            serde_json::json!({"send_id": "send-1", "request": {"prompt": "x".repeat(4096)}});
        let conn = rusqlite::Connection::open(_dir.path().join("store.db")).unwrap();
        conn.execute(
            "UPDATE manager_task SET substrate_run_json=json_set(substrate_run_json,
                '$.run_sends', json_object(COALESCE(substrate_run_json ->> '$.latest_run_id',
                    substrate_run_json ->> '$.active_run_id'), json(?1)),
                '$.send_requests', json_object('send-1', json(?1)))
             WHERE background_task_id='bg_wg_s2b'",
            [request.to_string()],
        )
        .unwrap();
        drop(conn);
        let parses = prefrontal_core_store::task_run_heartbeat::run_parses_on_this_thread;
        let before = parses();
        let graph = build_at(
            &store,
            serde_json::json!({"id":fx::CAMPAIGN}),
            fx::T + 40_000,
        )
        .unwrap();
        assert_eq!(
            node(&graph, "execution:x_wg_s2b")["runState"]["state"],
            "running"
        );
        assert_eq!(
            parses() - before,
            0,
            "building the graph read whole run documents"
        );
    }

    /// The watch skips a rebuild while the input token stands still, so the token
    /// has to move with every change of the graph that a progress write makes.
    #[test]
    fn work_graph_input_token_moves_with_a_spend_limit_pause() {
        let (dir, store) = store();
        fx::seed_campaign(&store).unwrap();
        let conn = rusqlite::Connection::open(dir.path().join("store.db")).unwrap();
        let look = |progress: Value| {
            conn.execute(
                "UPDATE manager_task SET progress_json=?1 WHERE background_task_id='bg_wg_s2b'",
                [progress.to_string()],
            )
            .unwrap();
            let fresh = build_at(&store, json!({"id": fx::CAMPAIGN}), fx::T + 100_000).unwrap();
            let run_state = node(&fresh, "execution:x_wg_s2b")["runState"].clone();
            let token = store.work_graph_input(fx::CAMPAIGN).unwrap().token;
            (run_state, fresh["version"].clone(), token.unwrap())
        };
        let (_, version, token) = look(json!({"tick": 1}));
        assert_eq!(look(json!({"tick": 2})).1, version);
        assert_eq!(look(json!({"tick": 3})).2, token);

        let pause = json!({"tick": 3, "spend_limit_pause": {
            "session_id": "session-bg_wg_s2b", "run_id": "run-1",
            "since_ms": fx::T + 50_000, "detail": null}});
        let (run_state, paused_version, paused_token) = look(pause);
        assert_eq!(
            run_state,
            json!({"state": "paused", "sinceMs": fx::T + 50_000, "waitingOn": "spend_limit"})
        );
        assert_ne!(paused_version, version);
        assert_ne!(paused_token, token);

        let (_, resumed_version, resumed_token) = look(json!({"tick": 4}));
        assert_eq!(resumed_version, version);
        assert_eq!(resumed_token, token);
    }

    #[test]
    fn spending_wait_moves_the_graph_token_without_adding_a_waiting_on_value() {
        let (dir, store) = store();
        fx::seed_campaign(&store).unwrap();
        prefrontal_core_store::agent_details_fixtures::seed_run_state(
            &store,
            "bg_wg_s2b",
            "running",
            fx::T + 20_000,
        )
        .unwrap();
        let token = store.work_graph_input(fx::CAMPAIGN).unwrap().token;
        let conn = rusqlite::Connection::open(dir.path().join("store.db")).unwrap();
        for (key, deadline_ms) in [
            ("spend_check_pause", None),
            ("spending_unsettled_pause", Some(fx::T + 60_000)),
        ] {
            let pause = json!({(key): {"session_id":"session-bg_wg_s2b",
            "run_id":"activity-live", "since_ms":fx::T + 30_000, "deadline_ms":deadline_ms}});
            conn.execute(
                "UPDATE manager_task SET progress_json=?1 WHERE background_task_id='bg_wg_s2b'",
                [pause.to_string()],
            )
            .unwrap();
            let fresh = build_at(&store, json!({"id":fx::CAMPAIGN}), fx::T + 100_000).unwrap();
            assert_eq!(
                node(&fresh, "execution:x_wg_s2b")["runState"],
                json!({"state":"paused", "sinceMs":fx::T + 30_000})
            );
            assert_ne!(store.work_graph_input(fx::CAMPAIGN).unwrap().token, token);
        }
    }

    #[test]
    fn work_graph_run_state_waiting_research_and_answer() {
        let (_dir, store) = store();
        fx::seed_campaign(&store).unwrap();
        for reason in ["research", "answer"] {
            prefrontal_core_store::agent_details_fixtures::seed_run_state(
                &store,
                "bg_wg_s2b",
                reason,
                fx::T + 30_000,
            )
            .unwrap();
            let graph = build_at(
                &store,
                serde_json::json!({"id":fx::CAMPAIGN}),
                fx::T + 40_000,
            )
            .unwrap();
            let execution = node(&graph, "execution:x_wg_s2b");
            assert_eq!(execution["state"], "running");
            assert_eq!(
                execution["runState"],
                serde_json::json!({"state":"waiting","sinceMs":fx::T + 30_000,"waitingOn":reason})
            );
        }
    }

    #[test]
    fn work_graph_delivered_slice_awaits_settle_without_a_running_clock() {
        let (_dir, store) = store();
        fx::seed_campaign(&store).unwrap();
        let (root, GraphRows::Consult(mut rows)) =
            store.work_graph_rows(fx::CAMPAIGN).unwrap().unwrap();
        let run = rows
            .executions
            .iter_mut()
            .find(|run| run.id == "x_wg_s2b")
            .unwrap();
        run.task_state = Some("completed".into());
        run.completed_at = Some(fx::T + 30_000);
        let id = format!("item:wi:{}:0:s2", fx::CAMPAIGN);
        let reply = consult_graph(&store, &root, &rows)
            .unwrap()
            .into_reply(&root.id);
        let slice = node(&reply, &id);
        assert_eq!(slice["state"], "delivered");
        assert_eq!(slice["startedAtMs"], fx::T + 24_600);
        assert_eq!(slice["endedAtMs"], fx::T + 30_000);
        assert_eq!(slice["detail"], "2 runs");

        let run = rows
            .executions
            .iter_mut()
            .find(|run| run.id == "x_wg_s2b")
            .unwrap();
        run.task_state = Some("running".into());
        run.completed_at = None;
        let reply = consult_graph(&store, &root, &rows)
            .unwrap()
            .into_reply(&root.id);
        assert_eq!(node(&reply, &id)["state"], "running");
        assert!(node(&reply, &id).get("endedAtMs").is_none());
    }

    #[test]
    fn work_graph_revived_execution_spans_first_start_to_last_finish() {
        let (_dir, store) = store();
        fx::seed_revived_delivery(&store).unwrap();
        let task =
            prefrontal_core::manager::store::ManagerTaskStore::get_task(&store, "bg_wg_revived")
                .unwrap()
                .unwrap();
        assert_eq!(task.started_at, Some(fx::T + 38_940_000));
        let reply = graph(&store, fx::REVIVED_CAMPAIGN);
        let mason = node(&reply, "execution:x_wg_revived");
        assert_eq!(mason["state"], "done");
        assert_eq!(mason["startedAtMs"], fx::T + 60_000);
        assert_eq!(mason["endedAtMs"], fx::T + 65_940_000);
        assert_eq!(
            mason["endedAtMs"].as_i64().unwrap() - mason["startedAtMs"].as_i64().unwrap(),
            65_880_000
        );
        let slice = node(&reply, "item:wi:ct_wg_revived:0:s2");
        assert_eq!(slice["state"], "delivered");
        assert_eq!(slice["startedAtMs"], mason["startedAtMs"]);
        assert_eq!(slice["endedAtMs"], mason["endedAtMs"]);
        assert_eq!(slice["detail"], "2 runs");

        let (root, GraphRows::Consult(mut rows)) = store
            .work_graph_rows(fx::REVIVED_CAMPAIGN)
            .unwrap()
            .unwrap();
        rows.executions
            .iter_mut()
            .find(|run| run.id == "x_wg_revived")
            .unwrap()
            .started_at = None;
        let unknown = consult_graph(&store, &root, &rows)
            .unwrap()
            .into_reply(&root.id);
        assert!(node(&unknown, "execution:x_wg_revived")
            .get("startedAtMs")
            .is_none());
        let slice = node(&unknown, "item:wi:ct_wg_revived:0:s2");
        assert!(slice.get("startedAtMs").is_none());
        assert_eq!(slice["detail"], "2 runs");
    }

    #[test]
    fn work_graph_two_round_consult_increment_parents() {
        let (_dir, store) = store();
        fx::seed_multi_round_consult(&store).unwrap();
        let reply = graph(&store, fx::MULTI_CONSULT);
        let seats = of_kind(&reply, "seat");
        assert_eq!(seats.len(), 4);
        assert_eq!(seats[0]["label"], "Round 1 · Seat 1");
        assert_eq!(seats[2]["label"], "Round 2 · Seat 1");
        let gather = &of_kind(&reply, "gather")[0];
        for seat in &seats[..2] {
            assert_eq!(seat["parents"], json!([gather["id"]]));
        }
        let readers = of_kind(&reply, "reader");
        assert_eq!(readers.len(), 1);
        assert_eq!(
            readers[0]["parents"],
            json!([seats[0]["id"], seats[1]["id"]])
        );
        assert!(readers[0]["session"].is_object());
        let increments = of_kind(&reply, "increment");
        assert_eq!(increments.len(), 1);
        let increment = increments[0];
        assert_eq!(increment["label"], "Evidence increment · round 2");
        assert_eq!(increment["state"], "done");
        assert_eq!(increment["session"], Value::Null);
        assert!(increment.get("model").is_none());
        assert_eq!(
            increment["parents"],
            json!([seats[0]["id"], seats[1]["id"], readers[0]["id"]])
        );
        for seat in &seats[2..] {
            assert_eq!(seat["parents"], json!([increment["id"]]));
        }
        assert_eq!(
            of_kind(&reply, "synthesis")[0]["parents"],
            json!([seats[2]["id"], seats[3]["id"]])
        );

        // With no model reader the deterministic increment still bridges the
        // rounds; no session or extra model call is invented to fill the gap.
        let (root, GraphRows::Consult(mut rows)) =
            store.work_graph_rows(fx::MULTI_CONSULT).unwrap().unwrap();
        rows.attempts.retain(|a| a.phase != "merge");
        let without_readers = consult_graph(&store, &root, &rows)
            .unwrap()
            .into_reply(&root.id);
        assert_eq!(
            of_kind(&without_readers, "increment")[0]["parents"],
            json!([seats[0]["id"], seats[1]["id"]])
        );
        for seat in &of_kind(&without_readers, "seat")[2..] {
            assert_eq!(seat["parents"], json!([increment["id"]]));
        }
    }

    #[test]
    fn work_graph_campaign_between_round_model_steps() {
        let (_dir, store) = store();
        fx::seed_multi_round_campaign(&store).unwrap();
        let reply = graph(&store, fx::MULTI_CAMPAIGN);
        let seats = of_kind(&reply, "seat");
        assert_eq!(seats.len(), 4);
        let aggregates = of_kind(&reply, "aggregate");
        assert_eq!(aggregates.len(), 3);
        let ruling = aggregates[0];
        assert_eq!(ruling["label"], "Ruling application");
        let round0 = format!("round:{}:0", fx::MULTI_CAMPAIGN);
        assert_eq!(ruling["parents"], json!([round0]));
        for seat in &seats[..2] {
            assert_eq!(seat["parents"], json!([ruling["id"]]));
        }
        let aggregate = aggregates[1];
        assert_eq!(
            aggregate["parents"],
            json!([seats[0]["id"], seats[1]["id"]])
        );
        assert!(aggregate["session"].is_object());
        let gathers = of_kind(&reply, "gather");
        assert_eq!(gathers.len(), 2);
        let regather = gathers[1];
        assert_eq!(regather["label"], "Regather");
        assert_eq!(regather["parents"], json!([aggregate["id"]]));
        assert!(regather["session"].is_object());
        for seat in &seats[2..] {
            assert_eq!(seat["parents"], json!([regather["id"]]));
        }
        assert_eq!(
            aggregates[2]["parents"],
            json!([seats[2]["id"], seats[3]["id"]])
        );
        let round1 = format!("round:{}:1", fx::MULTI_CAMPAIGN);
        assert_eq!(node(&reply, &round1)["parents"], json!([aggregate["id"]]));

        // Regather is optional. Without it, round 2 reads the preceding
        // aggregator directly, not the previous panel's individual seats.
        let (root, GraphRows::Consult(mut rows)) =
            store.work_graph_rows(fx::MULTI_CAMPAIGN).unwrap().unwrap();
        rows.attempts
            .retain(|a| a.subject_key != prefrontal_core_store::SPEC_EVIDENCE_REGATHER_SUBJECT);
        let without_regather = consult_graph(&store, &root, &rows)
            .unwrap()
            .into_reply(&root.id);
        for seat in &of_kind(&without_regather, "seat")[2..] {
            assert_eq!(seat["parents"], json!([aggregate["id"]]));
        }
    }

    #[test]
    fn work_graph_retried_gather_feeds_seats_only_from_its_last_attempt() {
        let (_dir, store) = store();
        fx::seed_retried_gather_consult(&store).unwrap();
        let reply = graph(&store, fx::RETRIED_GATHER_CONSULT);
        let classify = &of_kind(&reply, "classify")[0];
        let gathers = of_kind(&reply, "gather");
        let labels: Vec<&str> = gathers
            .iter()
            .map(|g| g["label"].as_str().unwrap())
            .collect();
        assert_eq!(
            labels,
            ["Gather", "Gather · attempt 2", "Gather · attempt 3"]
        );
        let states: Vec<&str> = gathers
            .iter()
            .map(|g| g["state"].as_str().unwrap())
            .collect();
        assert_eq!(states, ["failed", "failed", "done"]);
        assert_eq!(gathers[0]["detail"], "retried: provider timeout");
        for gather in &gathers {
            assert_eq!(gather["parents"], json!([classify["id"]]));
        }
        // Only the gather whose evidence the panel received is a seat's parent;
        // the replaced gathers are dead ends with no children.
        let seats = of_kind(&reply, "seat");
        assert_eq!(seats.len(), 2);
        for seat in &seats {
            assert_eq!(seat["parents"], json!([gathers[2]["id"]]));
        }
        for replaced in &gathers[..2] {
            assert!(
                reply["nodes"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .all(|n| !n["parents"].as_array().unwrap().contains(&replaced["id"])),
                "{} has a child: {reply:#}",
                replaced["label"]
            );
        }
        assert_eq!(
            of_kind(&reply, "synthesis")[0]["parents"],
            json!([seats[0]["id"], seats[1]["id"]])
        );
    }

    #[test]
    fn work_graph_capped_campaign_omits_the_round_the_cap_rules_out() {
        let (_dir, store) = store();
        fx::seed_capped_campaign(&store).unwrap();
        let reply = graph(&store, fx::CAPPED_CAMPAIGN);
        let rounds = of_kind(&reply, "round");
        assert_eq!(rounds.len(), 1, "{reply:#}");
        assert_eq!(rounds[0]["label"], "Round 1");
        assert_eq!(rounds[0]["state"], "done");
        let aggregate = &of_kind(&reply, "aggregate")[0];
        let decisions = of_kind(&reply, "decision");
        let labels: Vec<&str> = decisions
            .iter()
            .map(|d| d["label"].as_str().unwrap())
            .collect();
        assert_eq!(labels, ["Convergence decision", "Campaign slice dispatch"]);
        for decision in &decisions {
            assert_eq!(decision["parents"], json!([aggregate["id"]]));
        }
        assert_eq!(
            of_kind(&reply, "mint")[0]["parents"],
            json!([aggregate["id"]])
        );

        // With the cap raised, the pre-seated round can still run while the
        // campaign is live, so it stays as a round that has not started.
        let (mut root, GraphRows::Consult(rows)) =
            store.work_graph_rows(fx::CAPPED_CAMPAIGN).unwrap().unwrap();
        assert_eq!(root.round_cap, Some(1));
        root.round_cap = Some(2);
        let uncapped = consult_graph(&store, &root, &rows)
            .unwrap()
            .into_reply(&root.id);
        let round2 = node(&uncapped, &format!("round:{}:1", fx::CAPPED_CAMPAIGN));
        assert_eq!(round2["label"], "Round 2");
        assert_eq!(round2["state"], "pending");
    }

    #[test]
    fn work_graph_labels_do_not_repeat_model_ids() {
        let (_dir, store) = store();
        fx::seed_live_consult(&store).unwrap();
        fx::seed_split_consult(&store).unwrap();
        fx::seed_campaign(&store).unwrap();
        fx::seed_multi_round_consult(&store).unwrap();
        fx::seed_multi_round_campaign(&store).unwrap();
        let mut checked = 0;
        for id in [
            fx::LIVE_CONSULT,
            fx::SPLIT_CONSULT,
            fx::CAMPAIGN,
            fx::MULTI_CONSULT,
            fx::MULTI_CAMPAIGN,
        ] {
            let reply = graph(&store, id);
            for node in reply["nodes"].as_array().unwrap() {
                if let Some(model) = node["model"].as_str() {
                    let label = node["label"].as_str().unwrap();
                    let model_name = model.rsplit('/').next().unwrap();
                    assert!(!label.contains(model), "{label} repeats {model}");
                    assert!(!label.contains(model_name), "{label} repeats {model_name}");
                    checked += 1;
                }
            }
        }
        assert!(checked > 20);
        let (_, rows) = store.work_graph_rows(fx::LIVE_CONSULT).unwrap().unwrap();
        let prefrontal_core_store::work_graph_read::GraphRows::Consult(rows) = rows;
        let mut discussion = rows.attempts[0].clone();
        discussion.phase = "discuss".to_owned();
        discussion.subject_key = discussion.model_key.clone().unwrap();
        assert_eq!(
            attempt_label(Step::Discussion, &discussion, 2, false),
            "Discussion · attempt 2"
        );
    }

    #[test]
    fn work_graph_replaced_steps_preserve_stored_code_and_cause_without_message() {
        let (_dir, store) = store();
        fx::seed_replaced_steps_campaign(&store).unwrap();
        let reply = graph(&store, fx::REPLACED_STEPS_CAMPAIGN);
        let gathers = of_kind(&reply, "gather");
        let codes = [
            "cancel_grace_interrupted_run_superseded",
            "cancel_grace_terminal_without_result_superseded",
            "cancel_grace_missing_run_superseded",
            "cancel_grace_active_run_superseded",
            "cancel_grace_unqueryable_run_superseded",
            "cancel_grace_active_run_superseded",
            "cancel_grace_future_reason_superseded",
        ];
        assert_eq!(gathers.len(), 8);
        for (i, code) in codes.iter().enumerate() {
            let expected = if i == 5 {
                json!({"code": code, "cause": "cancelled_at_deadline_while_generating"})
            } else {
                json!({"code": code})
            };
            assert_eq!(gathers[i]["replaced"], expected);
            assert_eq!(gathers[i]["state"], "failed");
            assert!(gathers[i].get("message").is_none());
        }
        assert_eq!(
            gathers[0]["detail"],
            "retried: the runner restarted and cut the run"
        );
        assert_eq!(
            gathers[6]["detail"],
            "retried: cancel grace future reason superseded"
        );
        assert_eq!(gathers[7]["state"], "done");
        assert!(gathers[7].get("replaced").is_none());

        fx::seed_live_consult(&store).unwrap();
        let live = graph(&store, fx::LIVE_CONSULT);
        assert!(live["nodes"]
            .as_array()
            .unwrap()
            .iter()
            .all(|node| node.get("replaced").is_none()));
        assert!(of_kind(&live, "seat")
            .iter()
            .any(|node| node["state"] == "failed"));
    }

    #[test]
    fn work_graph_state_mapping_covers_every_stored_state() {
        let attempt = |state: &str, error: Option<&str>| GraphAttempt {
            attempt_id: "a".into(),
            consult_id: "c".into(),
            phase: "fanout".into(),
            round: 0,
            subject_key: "slot0:x/y".into(),
            attempt_n: 1,
            replacement_n: 0,
            session_id: "s".into(),
            state: state.into(),
            created_at: 0,
            sent_at: None,
            settled_at: None,
            model_key: None,
            variant: None,
            error_code: error.map(str::to_owned),
            error_cause: None,
        };
        for (state, error, live, expected) in [
            ("prepared", None, true, State::Pending),
            ("prepared", None, false, State::Skipped),
            ("sent", None, true, State::Running),
            ("canceling", None, true, State::Running),
            ("replied", None, true, State::Done),
            ("failed", Some("x"), true, State::Failed),
            ("dead", None, true, State::Failed),
            ("superseded", Some("x"), true, State::Failed),
            ("superseded", None, true, State::Cancelled),
            ("canceled", None, false, State::Cancelled),
        ] {
            assert_eq!(
                attempt_state(&attempt(state, error), live),
                expected,
                "{state}"
            );
        }
        for (phase, reason, expected) in [
            ("fanout", None, State::Running),
            ("done", Some("completed"), State::Done),
            ("failed", Some("canceled"), State::Cancelled),
            ("failed", Some("panel_unavailable"), State::Failed),
            ("superseded", None, State::Cancelled),
        ] {
            assert_eq!(consult_state(phase, reason), expected, "{phase}");
        }
        let execution = |task: Option<&str>, terminal: Option<&str>| GraphExecution {
            id: "x".into(),
            work_item_id: "w".into(),
            background_task_id: "b".into(),
            created_at: 0,
            terminal_state: terminal.map(str::to_owned),
            terminalized_at: None,
            task_state: task.map(str::to_owned),
            started_at: None,
            completed_at: None,
            model_json: None,
            paused_at: None,
            paused_reason: None,
            terminal_reason: None,
            last_error: None,
            policy_refusal_json: None,
        };
        for (task, terminal, expected) in [
            (Some("completed"), None, State::Done),
            (Some("error"), None, State::Failed),
            (Some("interrupt"), None, State::Failed),
            (Some("cancelled"), None, State::Cancelled),
            (Some("pending"), None, State::Pending),
            (Some("running"), None, State::Running),
            (Some("detached_running"), None, State::Paused),
            (
                Some("detached_running"),
                Some("superseded_by_relaunch"),
                State::Cancelled,
            ),
            (None, Some("superseded_by_cancellation"), State::Cancelled),
            (None, None, State::Pending),
        ] {
            assert_eq!(
                execution_state(&execution(task, terminal)),
                expected,
                "{task:?}"
            );
        }
        assert_eq!(group_state(&[], true), State::Pending);
        assert_eq!(group_state(&[], false), State::Skipped);
        assert_eq!(
            group_state(&[State::Done, State::Running], true),
            State::Running
        );
        for live in [true, false] {
            assert_eq!(group_state(&[State::Paused], live), State::Paused);
            assert_eq!(
                group_state(&[State::Done, State::Paused], live),
                State::Paused
            );
            assert_eq!(
                group_state(&[State::Paused, State::Running], live),
                State::Running
            );
            assert_eq!(
                group_state(&[State::Pending, State::Paused], live),
                State::Paused
            );
        }
        assert_eq!(
            group_state(&[State::Done, State::Pending], false),
            State::Cancelled
        );
        assert_eq!(
            group_state(&[State::Done, State::Failed], false),
            State::Done
        );
        assert_eq!(
            group_state(&[State::Failed, State::Cancelled], false),
            State::Failed
        );
        let states: Vec<Value> = [
            State::Pending,
            State::Running,
            State::Paused,
            State::Delivered,
            State::Done,
            State::Failed,
            State::Cancelled,
            State::Skipped,
        ]
        .iter()
        .map(|s| serde_json::to_value(s).unwrap())
        .collect();
        assert_eq!(
            states,
            json!([
                "pending",
                "running",
                "paused",
                "delivered",
                "done",
                "failed",
                "cancelled",
                "skipped"
            ])
            .as_array()
            .unwrap()
            .clone()
        );
    }

    #[test]
    fn work_graph_version_changes_only_when_a_node_changes() {
        let (_dir, store) = store();
        fx::seed_live_consult(&store).unwrap();
        let first = graph(&store, fx::LIVE_CONSULT);
        let again = graph(&store, fx::LIVE_CONSULT);
        assert_eq!(first, again, "an unchanged run reads identically");
        let running = fx::attempt_id(&seat(
            fx::LIVE_CONSULT,
            "verdict",
            0,
            "slot1:openai/gpt-6-astra",
            1,
        ));
        fx::settle_attempt(&store, &running, fx::T + 900).unwrap();
        let after = graph(&store, fx::LIVE_CONSULT);
        assert_ne!(first["version"], after["version"]);
        assert_eq!(node(&after, &format!("attempt:{running}"))["state"], "done");
    }

    #[test]
    fn work_graph_truncates_to_the_first_nodes_in_start_order() {
        let (_dir, store) = store();
        fx::seed_wide_consult(&store, "ct_wg_wide", MAX_NODES + 100).unwrap();
        let reply = graph(&store, "ct_wg_wide");
        let nodes = reply["nodes"].as_array().unwrap();
        assert_eq!(nodes.len(), MAX_NODES);
        assert_eq!(reply["truncated"], true);
        assert_eq!(reply["total"], MAX_NODES + 100);
        let starts: Vec<i64> = nodes
            .iter()
            .map(|n| n["startedAtMs"].as_i64().unwrap())
            .collect();
        assert!(starts.windows(2).all(|w| w[0] <= w[1]), "start order");
        assert_eq!(starts[0], fx::T + 5, "the earliest seat comes first");
        // A change past the bound still moves the version.
        let subject = format!("slot{}:fixture/model", MAX_NODES + 99);
        let last = fx::attempt_id(&seat("ct_wg_wide", "verdict", 0, &subject, 1));
        fx::settle_attempt(&store, &last, fx::T + 999_999).unwrap();
        let after = graph(&store, "ct_wg_wide");
        assert_eq!(
            after["nodes"], reply["nodes"],
            "the change is past the bound"
        );
        assert_ne!(after["version"], reply["version"]);
    }

    #[test]
    fn work_graph_refuses_unknown_ids_and_malformed_requests() {
        let (_dir, store) = store();
        assert_eq!(
            build(&store, json!({"id":"ct_missing"})).unwrap_err().code,
            "work_not_found"
        );
        for bad in [
            json!({}),
            json!({"id":""}),
            json!({"id":"x","extra":1}),
            json!({"id":3}),
        ] {
            assert_eq!(build(&store, bad).unwrap_err().code, "invalid_request");
        }
    }
}
