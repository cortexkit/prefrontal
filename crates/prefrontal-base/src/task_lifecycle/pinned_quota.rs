use super::work_launch_items::RunPromptLanding;
use super::work_ports::WorkPorts;
use super::work_recovery_items::BROCA_QUOTA_EXHAUSTED_KEY;
use super::work_service::WorkService;
use super::work_session_items::write_progress_key;
use crate::op_error::ManagerOpError;
use crate::work_run_state::parse_llm_runner_run_state;
use crate::worker_liveness::PROVIDER_QUOTA_EXHAUSTED;
use cortexkit_role_routing::select::RouteRef;
use futures_util::future::{join_all, BoxFuture};
use prefrontal_core::effects::types::{EffectIntent, EffectStatus};
use prefrontal_core::effects::EffectStore;
use prefrontal_core::manager::store::{TaskCasOutcome, TaskStateUpdate};
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use prefrontal_core::manager::task_state::TaskTransitionEvent;
use prefrontal_core::manager::ManagerTaskStore;
use prefrontal_core::work_graph::WorkGraphStore;
use serde_json::{json, Value};
use std::time::Duration;

pub(super) struct PinnedQuotaStop {
    model: String,
    accounts: Vec<String>,
    revival_refusal: bool,
    no_eligible_account: bool,
}

fn pinned_model(task: &ManagerTaskRecord) -> Option<String> {
    let routing: Value = serde_json::from_str(task.routing_json.as_deref()?).ok()?;
    let pin = routing["modelPin"].as_str()?;
    RouteRef::parse_pin(pin)?;
    Some(pin.to_owned())
}

fn exclusion_account(exclusion: &Value) -> Option<&str> {
    exclusion["account_id"].as_str()
}

impl PinnedQuotaStop {
    pub(super) fn for_run(task: &ManagerTaskRecord, account: &str) -> Option<Self> {
        Some(Self {
            model: pinned_model(task)?,
            accounts: vec![account.to_owned()],
            revival_refusal: false,
            no_eligible_account: false,
        })
    }

    pub(super) fn for_revival(task: &ManagerTaskRecord, intent: &EffectIntent) -> Option<Self> {
        if intent.status != EffectStatus::Terminal
            || intent.effect_type != "prompt_session"
            || intent.task_id.as_deref() != Some(task.background_task_id.as_str())
            || intent.target_session != task.session_id
            || Some(intent.created_at) != task.started_at
            || !matches!(
                intent.error_code.as_deref(),
                Some(
                    "account_limit_exhausted"
                        | "account_pool_exhausted"
                        | "account_selection_refused"
                )
            )
        {
            return None;
        }
        let model = pinned_model(task)?;
        let error: Value = serde_json::from_str(intent.error_json.as_deref()?).ok()?;
        let nested = error.pointer("/detail/routing_detail");
        let routing = nested.unwrap_or(&error);
        let code = routing["code"].as_str().or(intent.error_code.as_deref());
        if !matches!(
            code,
            Some("account_pool_exhausted" | "account_limit_exhausted")
        ) || (code == Some("account_limit_exhausted") && nested.is_none())
        {
            return None;
        }
        // A pool refusal with no exclusions identifies no account. A previous
        // run's account might not be the first member of this pool to reset.
        let mut accounts: Vec<_> = routing["exclusions"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(exclusion_account)
            .map(str::to_owned)
            .collect();
        accounts.sort_unstable();
        accounts.dedup();
        Some(Self {
            model,
            accounts,
            revival_refusal: true,
            no_eligible_account: code == Some("account_pool_exhausted")
                && routing.get("eligible_accounts_not_offered").is_none(),
        })
    }

    async fn reset(
        &self,
        service: &WorkService,
        task: &ManagerTaskRecord,
        now: i64,
    ) -> Option<i64> {
        let pin = RouteRef::parse_pin(&self.model)?;
        let routing =
            crate::routing_cooldown::task_recorder(&service.ctx.route_cooldown_recorder, task);
        // Admission refusal's reset_at_ms is a bounded recheck, not a window refill.
        // The account-status contract allows a reset only for a limited account.
        tokio::time::timeout(Duration::from_secs(2), async {
            let mut earliest = None;
            for accounts in self.accounts.chunks(8) {
                let mut reads = Vec::with_capacity(accounts.len());
                for account in accounts {
                    reads.push(routing.account_reset(&pin.provider, account));
                }
                for reply in join_all(reads).await {
                    if let Some(at) = reply.ok().flatten().filter(|at| *at > now) {
                        earliest = Some(earliest.map_or(at, |old: i64| old.min(at)));
                    }
                }
            }
            earliest
        })
        .await
        .ok()
        .flatten()
    }

    fn error(&self, reset: Option<&str>) -> String {
        // Name the pinned model and the exhausted account(s) when known.
        // A refusal of the whole pool proves none can serve this pin; a run error
        // or a refusal with omitted eligible accounts does not.
        let model = &self.model;
        let accounts = match self.accounts.as_slice() {
            [] => String::new(),
            [one] => format!(" (account {one})"),
            many => format!(" (accounts {})", many.join(", ")),
        };
        let reset = match reset {
            Some(at) => format!("routing measures the quota window resetting at {at}"),
            None => "routing has no measured reset time for it".to_owned(),
        };
        if !self.revival_refusal {
            return format!("the pinned model {model} ran out of quota{accounts}; {reset}");
        }
        if self.no_eligible_account {
            format!("the prompt never reached the worker: routing has no account with quota for the pinned model {model}{accounts}; {reset}")
        } else {
            format!("the prompt never reached the worker: routing refused the accounts offered for the pinned model {model}{accounts}, though it knows an eligible account the runner did not offer; {reset}")
        }
    }
}

pub(super) fn pinned_quota_advice(record: &Value) -> Option<String> {
    let model = record["pinnedModel"].as_str()?;
    let reset = record["resetsAt"].as_str().unwrap_or("unknown");
    let item = record["workItemId"].as_str().unwrap_or("<id>");
    // When all eligible accounts were refused, resuming this pin must
    // wait for quota, or work(run, id, model=…) can carry the files to another model.
    // A named account alone does not establish a healthy sibling or a pool-wide stop.
    let relaunch = format!("To continue now on another model, run work(action=\"run\", id=\"{item}\", model=\"<provider/model>\"): it continues from the worker's files.");
    let after = if reset == "unknown" {
        "once the quota returns (the reset time is unknown)".to_owned()
    } else {
        format!("after {reset}")
    };
    if record["pinnedPoolExhausted"] == true {
        return Some(format!("No account for {model} has quota, so sending the prompt again fails the same way. {relaunch} Or resume it on {model} with work(prompt) {after}."));
    }
    Some(format!("The worker's session, worktree and uncommitted progress are intact. A work(prompt) on this task asks routing for another account of {model}, and says so if none has quota; this account's quota returns {after}. {relaunch}"))
}

impl WorkService {
    pub(super) fn pinned_revival_quota(
        &self,
        task: &ManagerTaskRecord,
        now: i64,
    ) -> Option<PinnedQuotaStop> {
        pinned_model(task)?;
        let intent = self
            .ctx
            .store
            .revival_prompt_intent(&task.background_task_id, task.started_at?)
            .ok()??;
        let stop = PinnedQuotaStop::for_revival(task, &intent)?;
        // A scheduled admission retry may already be sending the prompt.
        // Do not replace an in-flight send or a delivery receipt with the old refusal.
        matches!(
            self.revival_intent_receipt(task, &intent, now),
            RunPromptLanding::Undelivered | RunPromptLanding::WaitingForAccount { .. }
        )
        .then_some(stop)
    }

    pub(super) fn pinned_revival_quota_reply(
        &self,
        task: &ManagerTaskRecord,
        intent: &EffectIntent,
        action: &str,
        session_id: &str,
    ) -> Option<Value> {
        PinnedQuotaStop::for_revival(task, intent)?;
        if task.task_state.as_deref() != Some("running")
            && task.terminal_reason.as_deref() != Some(PROVIDER_QUOTA_EXHAUSTED)
        {
            return None;
        }
        // The terminal notice, not the prompt reply, owns the account reads and
        // recovery advice. This receipt does not claim delivery or arm a check.
        Some(
            json!({"ok":true, "action":action, "sessionId":session_id, "delivery":"quota_stop_notice"}),
        )
    }

    pub(super) fn finish_pinned_quota_stop<'a>(
        &'a self,
        ports: &'a dyn WorkPorts,
        task: &'a ManagerTaskRecord,
        stop: PinnedQuotaStop,
        run_failure: Option<Box<super::run_failure::RunFailure>>,
        now: i64,
    ) -> BoxFuture<'a, Result<bool, ManagerOpError>> {
        Box::pin(async move {
            self.finish_pinned_quota_stop_inner(ports, task, stop, run_failure, now)
                .await
        })
    }

    async fn finish_pinned_quota_stop_inner(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        stop: PinnedQuotaStop,
        run_failure: Option<Box<super::run_failure::RunFailure>>,
        now: i64,
    ) -> Result<bool, ManagerOpError> {
        let reset = stop.reset(self, task, now).await;
        let reset_text = reset
            .and_then(chrono::DateTime::<chrono::Utc>::from_timestamp_millis)
            .map(|at| at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true));
        let record = json!({
            "run": parse_llm_runner_run_state(task).status_run_id(),
            "pinnedModel": stop.model,
            "pinnedAccounts": stop.accounts,
            "pinnedPoolExhausted": stop.no_eligible_account,
            "accountScoped": true,
            // A pool refusal is not a new provider error from any one account.
            "accountRef": (!stop.revival_refusal).then(|| stop.accounts.first()).flatten(),
            "resetsAtMs": reset,
            "resetsAt": reset_text,
            "workItemId": self.ctx.store.work_item_for_execution(&task.background_task_id).ok().flatten(),
        });
        let progress = write_progress_key(
            task.progress_json.as_deref(),
            BROCA_QUOTA_EXHAUSTED_KEY,
            Some(record),
        );
        let update = TaskStateUpdate {
            progress_json: Some(progress.clone()),
            ..Default::default()
        };
        // The routing read may race a new revival. Never commit old quota facts
        // or finish a different generation after that await.
        let TaskCasOutcome::Applied { row_version } = self
            .ctx
            .store
            .update_task_state(&task.background_task_id, &update, task.row_version, now)
            .map_err(|error| ManagerOpError::store(error.to_string()))?
        else {
            return Ok(false);
        };
        let mut current = task.clone();
        current.row_version = row_version;
        current.progress_json = Some(progress);
        let Some(tail) = self
            .finalize_terminal_durable_inner(
                ports,
                &current,
                TaskTransitionEvent::SessionError,
                PROVIDER_QUOTA_EXHAUSTED,
                Some(stop.error(reset_text.as_deref())),
                false,
                false,
                false,
                Some(row_version),
                false,
                false,
                run_failure.as_deref(),
            )
            .await?
        else {
            return Ok(false);
        };
        self.run_terminal_tail(ports, tail).await;
        Ok(true)
    }
}
