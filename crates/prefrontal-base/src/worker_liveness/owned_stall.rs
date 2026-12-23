use crate::llm_runner_consumer::LlmRunnerStatusSnapshot;
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use prefrontal_core_store::owned_execution_stall::HeldToolWait;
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
    Runner,
    HeldTool(HeldToolWait),
}

impl RunnerWait {
    pub(super) fn from_status(
        task: &ManagerTaskRecord,
        status: &LlmRunnerStatusSnapshot,
        now: i64,
        for_owner_stall: bool,
    ) -> Self {
        if !status.runner_wait_at(now) {
            return Self::None;
        }
        if !for_owner_stall || status.held_calls.is_empty() || status.non_tool_runner_wait_at(now) {
            return Self::Runner;
        }
        let calls = status.held_calls.iter().filter(|call| {
            !super::stall_watchdog::tool_waits_on_parent(&call.tool)
                && !cortexkit_role_tool_provider::result::is_person_wait(&call.reason)
        });
        let plan = crate::entorhinal_session_sync::recorded_plan(task);
        calls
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
