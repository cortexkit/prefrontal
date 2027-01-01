//! Durable turn receipts let the lane executor replay its control flow without
//! resending prompts. Only an unfinished receipt observes Broca again.

use super::*;
use serde::{Deserialize, Serialize};

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Turn {
    pub send_id: String,
    pub run_id: String,
    pub sent_at_ms: i64,
    pub reply: Option<Result<String, StageError>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub admission: Option<crate::llm_runner_consumer::AdmissionSend>,
    /// An admitted send can still be waiting for the runner to start it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runner_wait_receipt: Option<LlmRunnerSendResponse>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spending_status_missing_since_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_retry_route: Option<RouteChoice>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub silent_run_route: Option<RouteChoice>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spend: Option<super::spend_retry::TurnState>,
    /// Present once the runner's model catalog was withdrawn under this turn. The
    /// fields above keep the turn's first request; later ones are listed in here.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub catalog: Option<Box<super::catalog_hold::CatalogTurn>>,
}

impl Turn {
    pub(super) fn rerouted(&self) -> bool {
        self.provider_retry_route.is_some()
            || self.silent_run_route.is_some()
            || self
                .spend
                .as_ref()
                .is_some_and(|spend| spend.replacement.is_some())
    }

    pub(super) fn uses_submit_tool(&self) -> bool {
        self.admission.as_ref().is_some_and(|send| {
            send.recorded.request[crate::structured_output::SEND_FIELD]["mode"] == "submit_tool"
        })
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Journal {
    pub slot: String,
    pub attempt: usize,
    pub root: PathBuf,
    pub route: RouteChoice,
    pub turns: Vec<Turn>,
    pub submitted: Option<Value>,
    pub submit_count: usize,
}

impl Journal {
    pub(super) fn save(
        &self,
        shared: &Shared,
        session: &str,
        completed_turn: bool,
    ) -> Result<(), StageError> {
        shared
            .manager
            .store
            .save_sidekick_lane_journal(
                &shared.request_id,
                session,
                &serde_json::to_string(self).expect("lane journal serializes"),
                completed_turn,
            )
            .map_err(store_error)
    }
}

pub(super) struct Recovery {
    pub journals: Vec<(String, Journal)>,
    routes: Mutex<HashMap<String, std::collections::VecDeque<(usize, RouteChoice)>>>,
}

pub(super) struct ReplaySession {
    turns: std::collections::VecDeque<Turn>,
    replacement: Option<RouteChoice>,
    silence_replacement: Option<RouteChoice>,
    spend_replacement: Option<RouteChoice>,
    uses_submit_tool: bool,
}

impl ReplaySession {
    pub(super) fn new(turns: Vec<Turn>, rerouted: bool) -> Self {
        let uses_submit_tool = rerouted && turns.first().is_some_and(Turn::uses_submit_tool);
        Self {
            turns: turns.into(),
            replacement: None,
            silence_replacement: None,
            spend_replacement: None,
            uses_submit_tool,
        }
    }
}

#[async_trait]
impl LaneSession for ReplaySession {
    async fn send(&mut self, _message: String) -> Result<String, StageError> {
        let turn = self
            .turns
            .pop_front()
            .ok_or_else(|| store_error("a completed session needed an unrecorded turn"))?;
        self.replacement = turn.provider_retry_route;
        self.silence_replacement = turn.silent_run_route;
        self.spend_replacement = turn.spend.and_then(|spend| spend.replacement);
        turn.reply
            .ok_or_else(|| store_error("a completed session needed an unrecorded turn"))?
    }

    fn take_provider_retry_route(&mut self) -> Option<RouteChoice> {
        self.replacement.take()
    }

    fn take_silent_run_route(&mut self) -> Option<RouteChoice> {
        self.silence_replacement.take()
    }

    fn take_spend_retry_route(&mut self) -> Option<RouteChoice> {
        self.spend_replacement.take()
    }

    fn uses_submit_tool(&self) -> bool {
        self.uses_submit_tool
    }
}

impl Recovery {
    pub(super) fn original_routes(&self) -> HashMap<String, RouteChoice> {
        let mut first = HashMap::new();
        for (_, journal) in &self.journals {
            first
                .entry(journal.slot.clone())
                .or_insert_with(|| journal.route.clone());
        }
        first
    }

    pub fn load(store: &prefrontal_core_store::AlfonsoCoreStore, id: &str) -> Result<Self, String> {
        let journals = store
            .sidekick_lane_journals(id)
            .map_err(|e| e.to_string())?
            .into_iter()
            .map(|(session, raw)| {
                serde_json::from_str::<Journal>(&raw)
                    .map(|journal| (session, journal))
                    .map_err(|e| e.to_string())
            })
            .collect::<Result<Vec<_>, _>>()?;
        let mut routes: HashMap<String, std::collections::VecDeque<(usize, RouteChoice)>> =
            HashMap::new();
        for (_, journal) in &journals {
            routes
                .entry(journal.slot.clone())
                .or_default()
                .push_back((journal.attempt, journal.route.clone()));
        }
        Ok(Self {
            journals,
            routes: Mutex::new(routes),
        })
    }

    pub fn route(&self, slot: Slot) -> Option<RouteChoice> {
        self.routes
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&slot.label())?
            .front()
            .map(|(_, route)| route.clone())
    }

    pub fn opened(&self, slot: Slot, attempt: usize) {
        if let Some(routes) = self
            .routes
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get_mut(&slot.label())
        {
            routes.retain(|(saved, _)| *saved > attempt);
        }
    }

    pub fn provider_retry_reroutes(&self, task: usize) -> usize {
        let prefix = format!("task {task} ");
        self.journals
            .iter()
            .filter(|(_, journal)| journal.slot.starts_with(&prefix))
            .flat_map(|(_, journal)| &journal.turns)
            .filter(|turn| turn.provider_retry_route.is_some())
            .count()
    }
}

#[derive(Serialize, Deserialize)]
struct Answer {
    text: String,
    answered: bool,
    timed_out: bool,
    #[serde(default)]
    review_extra_parts: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    incomplete_reply: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    map_range_ends: Vec<usize>,
}

pub(super) fn encode_answer(result: &TaskResult) -> String {
    serde_json::to_string(&Answer {
        text: result.text.clone(),
        answered: result.answered,
        review_extra_parts: result.report.review_extra_parts,
        incomplete_reply: result.report.incomplete_reply.clone(),
        map_range_ends: result.report.map_range_ends.clone(),
        timed_out: result.timed_out
            || result.report.coverage.iter().any(|entry| {
                entry.state
                    == crate::sidekick::lanes::CoverageState::Incomplete(
                        crate::sidekick::lanes::Incomplete::Deadline,
                    )
            }),
    })
    .expect("lane answer serializes")
}

pub(super) fn decode_answer(raw: &str) -> Result<TaskResult, String> {
    let answer: Answer = serde_json::from_str(raw).map_err(|e| e.to_string())?;
    Ok(TaskResult {
        text: answer.text,
        answered: answer.answered,
        timed_out: answer.timed_out,
        report: crate::sidekick::lanes::TaskReport {
            review_extra_parts: answer.review_extra_parts,
            incomplete_reply: answer.incomplete_reply,
            map_range_ends: answer.map_range_ends,
            ..Default::default()
        },
    })
}

pub(super) fn store_error(error: impl std::fmt::Display) -> StageError {
    StageError {
        detail: None,
        code: "lane_receipt_failed".into(),
        message: error.to_string(),
        transient: None,
    }
}
