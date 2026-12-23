//! Durable request outcomes and capability gaps, independent of round-count limits.

use std::collections::HashMap;

use prefrontal_core::consult::{
    EvidenceRecord, EvidenceRequestType, RequestExecutionRecord, RequestState, ResolvedRequest,
    ResolvedRequestKind,
};
use prefrontal_core::evidence::types::{EvidencePayload, EvidenceUnitDraft};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OutcomeStatus {
    Admitted,
    Executed,
    Partial,
    Refused,
    Failed,
    Closed,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FollowUpOutcome {
    pub round: i64,
    pub request: ResolvedRequest,
    pub status: OutcomeStatus,
    pub permanent: bool,
    pub reason: Option<String>,
    pub reason_code: Option<String>,
    pub alternatives: Vec<Value>,
    pub continuations: Vec<Value>,
    pub unit_ids: Vec<String>,
    #[serde(skip)]
    pub(crate) body_continuation_fulfilled: bool,
}

impl FollowUpOutcome {
    pub(crate) fn is_residual_gap(&self) -> bool {
        self.status != OutcomeStatus::Executed && !self.body_continuation_fulfilled
    }
}

pub fn outcome(
    round: i64,
    request: &ResolvedRequest,
    execution: &RequestExecutionRecord,
    evidence: &[EvidenceRecord],
) -> FollowUpOutcome {
    let ids: Vec<String> = execution
        .unit_ids_json
        .as_deref()
        .and_then(|raw| serde_json::from_str(raw).ok())
        .unwrap_or_default();
    let mut continuations = Vec::new();
    let units: Vec<Value> = evidence
        .iter()
        .filter(|unit| ids.contains(&unit.unit_id))
        .filter_map(|unit| serde_json::from_str(&unit.unit_json).ok())
        .collect();
    for unit in evidence.iter().filter(|unit| ids.contains(&unit.unit_id)) {
        if let Ok(unit) = serde_json::from_str::<Value>(&unit.unit_json) {
            for field in ["continuation", "bodyContinuation"] {
                if let Some(next) = unit
                    .pointer(&format!("/source/args/{field}"))
                    .filter(|value| !value.is_null())
                {
                    let consumed = field == "continuation"
                        && units.iter().any(|page| match next["type"].as_str() {
                            Some("read") => {
                                page.pointer("/source/args/path") == next.pointer("/address/path")
                                    && page.pointer("/source/args/startLine")
                                        == next.pointer("/address/start_line")
                            }
                            Some("search") => {
                                page.pointer("/source/args/query") == next.pointer("/address/query")
                                    && page.pointer("/source/args/offset")
                                        == next.pointer("/address/offset")
                            }
                            Some("git") => {
                                page.pointer("/source/args/path") == next.pointer("/address/path")
                                    && page.pointer("/source/args/range")
                                        == next.pointer("/address/git_ref")
                                    && page.pointer("/source/args/hunks/from")
                                        == next.pointer("/address/hunks/from")
                                    && page.pointer("/source/args/hunks/offset")
                                        == next.pointer("/address/hunks/offset")
                            }
                            _ => false,
                        });
                    if !consumed {
                        continuations.push(next.clone());
                    }
                }
            }
        }
    }
    let reason = execution.error_json.clone();
    let error = reason
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok());
    let permanent = error
        .as_ref()
        .and_then(|error| error.pointer("/outcome/permanent"))
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let reason_code = error
        .as_ref()
        .and_then(|error| error.pointer("/outcome/reason"))
        .and_then(Value::as_str)
        .map(str::to_owned);
    let alternatives = error
        .as_ref()
        .and_then(|error| error.pointer("/outcome/alternative"))
        .cloned()
        .into_iter()
        .collect();
    let status = match execution.state {
        RequestState::Pending => OutcomeStatus::Admitted,
        RequestState::Executed if !continuations.is_empty() => OutcomeStatus::Partial,
        RequestState::Executed => OutcomeStatus::Executed,
        RequestState::Failed
            if error
                .as_ref()
                .and_then(|error| error.pointer("/outcome/status"))
                .and_then(Value::as_str)
                == Some("refused") =>
        {
            OutcomeStatus::Refused
        }
        RequestState::Failed => OutcomeStatus::Failed,
    };
    FollowUpOutcome {
        round,
        request: request.clone(),
        status,
        permanent,
        reason,
        reason_code,
        alternatives,
        continuations,
        unit_ids: ids,
        body_continuation_fulfilled: false,
    }
}

#[derive(Deserialize)]
struct ReadAddress {
    path: String,
    start_line: u32,
    end_line: u32,
}

struct PinnedRead {
    pin: String,
    address: ReadAddress,
}

fn pinned_read_page(record: &EvidenceRecord) -> Option<PinnedRead> {
    let unit: EvidenceUnitDraft = serde_json::from_str(&record.unit_json).ok()?;
    let EvidencePayload::Snippet(snippet) = unit.payload else {
        return None;
    };
    let pin = unit.source.args["ref"].as_str()?;
    // Paging also sets `truncated`; only a shortened line loses text if all pages arrived.
    let cut = snippet.truncated
        && (unit.source.args["continuation"].is_null()
            || snippet.text.contains("[line truncated; the full line is "));
    if !matches!(unit.source.tool.as_str(), "git_show" | "frozen_include")
        || pin.is_empty()
        || pin != unit.gathered_at_git_head
        || unit.source.args["readOk"].as_bool() == Some(false)
        || snippet.text.is_empty()
        || cut
    {
        return None;
    }
    Some(PinnedRead {
        pin: pin.to_owned(),
        address: ReadAddress {
            path: snippet.path,
            start_line: snippet.start_line,
            end_line: snippet.end_line,
        },
    })
}

fn complete_pinned_read(
    outcome: &FollowUpOutcome,
    records: &HashMap<&str, &EvidenceRecord>,
) -> Option<PinnedRead> {
    let mut pages = outcome
        .unit_ids
        .iter()
        .map(|id| pinned_read_page(records.get(id.as_str())?))
        .collect::<Option<Vec<_>>>()?;
    pages.sort_unstable_by_key(|page| page.address.start_line);
    let mut pages = pages.into_iter();
    let mut read = pages.next()?;
    for page in pages {
        if page.pin != read.pin
            || page.address.path != read.address.path
            || read.address.end_line.checked_add(1) != Some(page.address.start_line)
        {
            return None;
        }
        read.address.end_line = page.address.end_line;
    }
    Some(read)
}

pub(crate) fn reconcile_body_continuations(
    outcomes: &mut [FollowUpOutcome],
    evidence: &[EvidenceRecord],
) {
    fn pending_search(outcome: &FollowUpOutcome) -> bool {
        matches!(outcome.request.kind, ResolvedRequestKind::Search { .. })
            && (outcome.status == OutcomeStatus::Partial
                || (outcome.status == OutcomeStatus::Closed
                    && outcome.reason_code.as_deref() == Some("no_new_evidence")))
    }

    if !outcomes.iter().any(pending_search) {
        return;
    }
    let records: HashMap<_, _> = evidence
        .iter()
        .map(|unit| (unit.unit_id.as_str(), unit))
        .collect();
    // Only combine pages from one successful execution, not independent partial reads.
    let reads = outcomes
        .iter()
        .filter(|outcome| {
            outcome.status == OutcomeStatus::Executed
                && matches!(outcome.request.kind, ResolvedRequestKind::Read { .. })
        })
        .filter_map(|outcome| complete_pinned_read(outcome, &records))
        .collect::<Vec<_>>();
    if reads.is_empty() {
        return;
    }
    for outcome in outcomes
        .iter_mut()
        .filter(|outcome| pending_search(outcome))
    {
        let consumed = outcome
            .unit_ids
            .iter()
            .filter_map(|id| {
                let record = records.get(id.as_str())?;
                let unit: EvidenceUnitDraft = serde_json::from_str(&record.unit_json).ok()?;
                if unit.source.tool != "git_grep" {
                    return None;
                }
                let body = &unit.source.args["bodyContinuation"];
                if body["type"].as_str() != Some("read") {
                    return None;
                }
                let address: ReadAddress = serde_json::from_value(body["address"].clone()).ok()?;
                reads
                    .iter()
                    .any(|read| {
                        read.pin == unit.gathered_at_git_head
                            && read.address.path == address.path
                            && read.address.start_line <= address.start_line
                            && read.address.end_line >= address.end_line
                    })
                    .then(|| body.clone())
            })
            .collect::<Vec<_>>();
        if consumed.is_empty() {
            continue;
        }
        outcome
            .continuations
            .retain(|next| !consumed.contains(next));
        if outcome.status == OutcomeStatus::Closed {
            // A repeated search carries the original search's next requests as alternatives too.
            outcome.alternatives.retain(|next| !consumed.contains(next));
        }
        if outcome.continuations.is_empty() {
            outcome.body_continuation_fulfilled = true;
            if outcome.status == OutcomeStatus::Partial {
                outcome.status = OutcomeStatus::Executed;
            }
        }
    }
}

fn subject(kind: &ResolvedRequestKind) -> Option<String> {
    let symbol = match kind {
        ResolvedRequestKind::Callgraph { symbol, .. }
        | ResolvedRequestKind::NeedsSearchResolution { symbol, .. } => symbol,
        ResolvedRequestKind::Symbol {
            operation:
                EvidenceRequestType::Zoom
                | EvidenceRequestType::FollowSymbol
                | EvidenceRequestType::Outline,
            symbol,
            ..
        } => symbol,
        ResolvedRequestKind::Search { query, .. } => {
            return Some(format!("search:{}", query.trim()))
        }
        _ => return None,
    };
    Some(
        symbol
            .rsplit(['#', ':'])
            .next()
            .unwrap_or(symbol)
            .trim()
            .to_lowercase(),
    )
}

fn subject_path(kind: &ResolvedRequestKind) -> Option<&str> {
    match kind {
        ResolvedRequestKind::Callgraph { symbol, .. } => {
            symbol.split_once('#').map(|(path, _)| path)
        }
        ResolvedRequestKind::Symbol { path, .. } => Some(path),
        ResolvedRequestKind::Search { path_filter, .. } => path_filter.as_deref(),
        ResolvedRequestKind::NeedsSearchResolution {
            candidate_paths, ..
        } if candidate_paths.len() == 1 => Some(&candidate_paths[0]),
        _ => None,
    }
}

pub fn close_repeated(
    requests: &mut Vec<ResolvedRequest>,
    prior: &[FollowUpOutcome],
    round: i64,
) -> Vec<FollowUpOutcome> {
    let mut closed = Vec::new();
    requests.retain(|request| {
        if let Some(previous) = prior.iter().find(|old| old.round < round && old.request.key == request.key && matches!(old.status, OutcomeStatus::Executed | OutcomeStatus::Partial)) {
            closed.push(FollowUpOutcome {round, request:request.clone(),status:OutcomeStatus::Closed,permanent:true,
                reason:Some("evidence_supply_gap: this pinned request already executed; repeating it cannot add evidence. Use its continuation or a different supported address.".into()),
                reason_code:Some("no_new_evidence".into()), alternatives:previous.continuations.clone(),
                continuations:previous.continuations.clone(),unit_ids:previous.unit_ids.clone(),body_continuation_fulfilled:false});
            return false;
        }
        if let Some(previous) = prior.iter().find(|old| old.request.key == request.key && old.permanent && old.round < round) {
            closed.push(FollowUpOutcome {round,request:request.clone(),status:OutcomeStatus::Closed,permanent:true,
                reason:Some(format!("evidence_supply_gap: repeated permanently unavailable request. {}",previous.reason.as_deref().unwrap_or("unsupported at the pinned ref"))),
                reason_code:Some("repeated_permanent_need".into()),alternatives:previous.alternatives.clone(),continuations:previous.continuations.clone(),unit_ids:vec![],body_continuation_fulfilled:false});
            return false;
        }
        let unsupported_form = matches!(request.kind, ResolvedRequestKind::Callgraph {..} | ResolvedRequestKind::NeedsSearchResolution {..} | ResolvedRequestKind::Symbol {operation:EvidenceRequestType::Zoom | EvidenceRequestType::Outline, ..})
            || matches!(&request.kind,ResolvedRequestKind::Search {lane, ..} if lane != "lexical" && lane != "regex");
        if !unsupported_form { return true; }
        let Some(subject) = subject(&request.kind).filter(|subject| !subject.is_empty()) else { return true; };
        let previous = prior.iter().find(|old| old.permanent && old.round < round
            && self::subject(&old.request.kind).as_ref() == Some(&subject)
            && subject_path(&old.request.kind) == subject_path(&request.kind)
            && request.contributions.iter().any(|new| old.request.contributions.iter().any(|old| old.member_id == new.member_id)));
        if let Some(previous) = previous {
            closed.push(FollowUpOutcome {round, request:request.clone(),status:OutcomeStatus::Closed,permanent:true,
                reason:Some(format!("evidence_supply_gap: {subject}; repeated permanently unavailable evidence need. {}", previous.reason.as_deref().unwrap_or("unsupported at the pinned ref"))),
                reason_code:Some("repeated_permanent_need".into()), alternatives:previous.alternatives.clone(), continuations:previous.continuations.clone(),unit_ids:vec![],body_continuation_fulfilled:false});
            false
        } else { true }
    });
    closed
}

pub fn refusal_detail(kind: &ResolvedRequestKind, detail: &str) -> Value {
    let permanent = detail.contains("unsupported_pinned_");
    let reason = [
        "unsupported_pinned_kind",
        "unsupported_pinned_lane",
        "unsupported_pinned_file_outline",
        "page_line_exceeds_budget",
        "page_metadata_exceeds_budget",
        "page_exceeds_budget",
        "invalid_diff_hunks",
        "invalid_search_offset",
    ]
    .into_iter()
    .find(|code| detail.contains(code));
    json!({"status":if reason.is_some() {"refused"} else {"failed"}, "reason":reason.unwrap_or("execution_failed"), "permanent":permanent, "detail":detail,
        "alternative":crate::consult::pinned_follow_up::supported_alternative(kind)})
}
