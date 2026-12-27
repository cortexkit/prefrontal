use crate::llm_runner_consumer::run_awaits::RETRY_GRACE_MS;
use crate::llm_runner_consumer::{worker_catalog, LlmRunnerStatusSnapshot};
use crate::task_lifecycle::broca_provider_retry::{
    broca_admission_retry_wait, broca_provider_retry_wait,
};
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use prefrontal_core_store::owned_execution_stall::{HeldCallOfWait, HeldToolWait, OpenWait};
use serde_json::Value;
use std::collections::HashMap;
use std::sync::Mutex;

#[derive(Default)]
struct State {
    running: bool,
    last_pass: Option<i64>,
    probes: HashMap<String, i64>,
    #[cfg(any(test, feature = "test-support"))]
    task_reads: usize,
}

#[derive(Default)]
pub struct OwnedStallMonitor(Mutex<State>);

pub struct Pass<'a>(&'a OwnedStallMonitor);

#[derive(PartialEq, Eq)]
pub(super) enum RunnerWait {
    None,
    /// Something says when this wait is over, or somebody has a notice of its
    /// own about it. The owner hears nothing.
    Runner,
    /// A tool call that waits for nobody and may take until its reply bound.
    HeldTool(HeldToolWait),
    /// Nothing says when this wait is over, so the owner has to hear of it.
    Open(OpenWait),
    /// The runner is out, and that outage has its own notice. What the run
    /// waited for before stays unknown until the runner is back.
    Outage,
    /// The runner is there but didn't tell its status.
    Unread,
}

impl RunnerWait {
    /// A pause core keeps itself, before the runner continues the worker's run.
    pub(super) fn from_retry(task: &ManagerTaskRecord, now: i64) -> Option<Self> {
        let retry = broca_provider_retry_wait(task)
            .map(|wait| (wait.retry_at, "provider_retry"))
            .or_else(|| {
                broca_admission_retry_wait(task).map(|wait| (wait.retry_at, "admission_retry"))
            });
        if let Some((at, reason)) = retry {
            let grace = i64::try_from(RETRY_GRACE_MS).unwrap_or(i64::MAX);
            return Some(if now < at.saturating_add(grace) {
                Self::Runner
            } else {
                Self::open(Some(reason), now)
            });
        }
        worker_catalog::turn_blocks(task).then(|| Self::catalog(now))
    }

    /// Core asks again whether the model catalog is back, without any limit.
    pub(super) fn catalog(now: i64) -> Self {
        let reason = cortexkit_role_llm_runner::errors::CATALOG_WITHDRAWN;
        Self::open(Some(reason), now)
    }

    fn open(reason: Option<&str>, now: i64) -> Self {
        Self::Open(OpenWait {
            call: None,
            reason: reason.map(str::to_owned),
            started_at_ms: now,
        })
    }

    pub(super) fn from_status(
        task: &ManagerTaskRecord,
        status: &LlmRunnerStatusSnapshot,
        now: i64,
        for_owner_stall: bool,
    ) -> Self {
        if !status.runner_wait_at(now) {
            return Self::None;
        }
        if status.is_sleep_wait() {
            return Self::Runner;
        }
        // A spending limit has its own notice to the person and to the agent it stops.
        let silent = status.is_spend_limit_pause()
            || status.is_spending_wait_pause()
            || status.runner_wait_end_known_at(now);
        let beside_calls = status.held_calls.is_empty() || status.non_tool_runner_wait_at(now);
        if !for_owner_stall || (beside_calls && silent) {
            return Self::Runner;
        }
        if !silent {
            if let Some(wait) = open_held_call(status, now) {
                return Self::Open(wait);
            }
        }
        if beside_calls {
            return Self::open(status.runner_wait_reason(), now);
        }
        let plan = crate::entorhinal_session_sync::recorded_plan(task);
        status
            .held_calls
            .iter()
            .filter(|call| {
                !super::stall_watchdog::tool_waits_on_parent(&call.tool)
                    && !cortexkit_role_tool_provider::result::is_person_wait(&call.reason)
            })
            .filter_map(|call| {
                let started_at_ms = i64::try_from(call.held_at_ms).ok()?;
                let limit = declared_reply_wait_ms(plan.as_ref(), &call.provider, &call.tool)
                    .unwrap_or(60 * 60_000);
                Some(HeldToolWait {
                    call_key: call.call_key.clone(),
                    tool: call.tool.clone(),
                    started_at_ms,
                    deadline_ms: started_at_ms.saturating_add(limit),
                })
            })
            .min_by(|a, b| (a.deadline_ms, &a.call_key).cmp(&(b.deadline_ms, &b.call_key)))
            .map_or(Self::Runner, Self::HeldTool)
    }
}

/// The oldest call that waits for a person, else the oldest that waits for the
/// parent. An open question already tells the parent about its own call, so it
/// must not hide a call that waits for a person.
fn open_held_call(status: &LlmRunnerStatusSnapshot, now: i64) -> Option<OpenWait> {
    status
        .held_calls
        .iter()
        .filter_map(|call| {
            let person = cortexkit_role_tool_provider::result::is_person_wait(&call.reason);
            let parent = super::stall_watchdog::tool_waits_on_parent(&call.tool);
            (person || parent).then_some((!person, call))
        })
        .min_by_key(|(parent, call)| (*parent, call.held_at_ms, call.call_key.as_str()))
        .map(|(awaits_parent, call)| OpenWait {
            call: Some(HeldCallOfWait {
                call_key: call.call_key.clone(),
                tool: call.tool.clone(),
                awaits_parent,
            }),
            reason: Some(call.reason.clone()),
            started_at_ms: i64::try_from(call.held_at_ms).unwrap_or(now),
        })
}

fn declared_reply_wait_ms(plan: Option<&Value>, provider: &str, name: &str) -> Option<i64> {
    let declaration = plan?["composition"]["providers"]
        .as_array()?
        .iter()
        .find(|entry| entry["provider"] == provider)?["tools"]
        .as_array()?
        .iter()
        .find(|tool| tool["name"] == name)?;
    let bound = declaration["reply"]["max_ms"]
        .as_i64()
        .filter(|ms| *ms > 0)?;
    bound.checked_add(5 * 60_000)
}

impl OwnedStallMonitor {
    #[cfg(any(test, feature = "test-support"))]
    pub fn record_task_read(&self) {
        self.0
            .lock()
            .expect("owned stall monitor poisoned")
            .task_reads += 1;
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn task_reads(&self) -> usize {
        self.0
            .lock()
            .expect("owned stall monitor poisoned")
            .task_reads
    }

    pub fn claim_pass(&self, now: i64) -> Option<Pass<'_>> {
        let mut state = self.0.lock().expect("owned stall monitor poisoned");
        if state.running
            || state
                .last_pass
                .is_some_and(|at| now.saturating_sub(at) < 60_000)
        {
            return None;
        }
        state.running = true;
        state.last_pass = Some(now);
        Some(Pass(self))
    }

    pub fn claim_probe(&self, id: &str, now: i64) -> bool {
        let mut state = self.0.lock().expect("owned stall monitor poisoned");
        if state
            .probes
            .get(id)
            .is_some_and(|at| now.saturating_sub(*at) < 300_000)
        {
            return false;
        }
        state.probes.insert(id.into(), now);
        true
    }

    pub fn retain_probes(&self, now: i64) {
        self.0
            .lock()
            .expect("owned stall monitor poisoned")
            .probes
            .retain(|_, at| now.saturating_sub(*at) < 300_000);
    }
}

impl Drop for Pass<'_> {
    fn drop(&mut self) {
        self.0
             .0
            .lock()
            .expect("owned stall monitor poisoned")
            .running = false;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn owned_stall_pass_is_once_a_minute_and_never_overlaps() {
        let monitor = OwnedStallMonitor::default();
        let pass = monitor.claim_pass(1000).unwrap();
        assert!(monitor.claim_pass(61_000).is_none());
        drop(pass);
        assert!(monitor.claim_pass(60_999).is_none());
        assert!(monitor.claim_pass(61_000).is_some());
    }

    #[test]
    fn owned_stall_git_probe_is_at_most_once_per_five_minutes() {
        let monitor = OwnedStallMonitor::default();
        assert!(monitor.claim_probe("execution", 1000));
        assert!(!monitor.claim_probe("execution", 300_999));
        assert!(monitor.claim_probe("another", 2000));
        assert!(monitor.claim_probe("execution", 301_000));
    }
}
