use super::{
    super::ports::{CallFailure, CallResult, Refused, AFT_MODULE, NOT_ENOUGH_SPACE},
    *,
};
use prefrontal_core::causes::{switch, Cause};
use serde_json::json;

const WARN_INTERVAL: Duration = Duration::from_secs(60);
const UNREACHABLE_AFTER: Duration = Duration::from_secs(600);

/// The name that people know a module by. A plugin that a person added keeps its id.
pub fn module_title(module: &str) -> &str {
    match module {
        "broca" => "Model Runner",
        "thalamus-harness" => "Third-Party Harnesses",
        "magic-context" => "Magic Context",
        AFT_MODULE => "Agent Foundational Toolkit",
        "prefrontal" => "Agent Coordination",
        "astrocyte" => "Spending Tracker",
        "basal" => "Automations",
        "callosum" => "Connected Devices",
        "cerebellum" => "Browser and Computer Use",
        "cingulate" => "Approvals",
        "claustrum" => "Credential Vault",
        "colliculus" => "Voice and Media",
        "engram" => "Backup and Restore",
        "entorhinal" => "Fonsos and Projects",
        "fusiform" => "Model Catalog",
        "occipital" => "Chat Views",
        "plexus" => "Service Connections",
        "striatum" => "AI Model Routing",
        module => module,
    }
}

/// Why the switch stopped, for the person. The owner's own words are in the
/// stop's detail, because they are often technical.
fn owner_stop_message(module: &str, code: SwitchStopCode, path: Path) -> String {
    let title = module_title(module);
    let happened = match code {
        SwitchStopCode::OwnerUnreachable => format!("{title} didn't answer for ten minutes"),
        SwitchStopCode::OwnerReplyUnreadable => {
            format!("{title} gave an answer that this version of CortexKit can't read")
        }
        _ => format!("{title} refused a step of the move"),
    };
    match path {
        Path::Forward => {
            format!("{happened}, so nothing moved. {GOES_ON}")
        }
        Path::Abort | Path::Postpoint => format!("{happened}, so the move couldn't finish."),
    }
}

pub(super) fn stop_cause(stopped: &SwitchStopped) -> Cause {
    // Only Magic Context's check answers with obstacles, and it names no module.
    if stopped.code == SwitchStopCode::CheckFailed
        && stopped
            .detail
            .as_ref()
            .is_some_and(|detail| detail["obstacles"].is_array())
    {
        return switch::switch_part_refused("magic-context");
    }
    if let Some(detail) = stopped
        .detail
        .as_ref()
        .filter(|detail| detail["reason"] == NOT_ENOUGH_SPACE)
    {
        return switch::switch_not_enough_space(
            detail["needed_bytes"].as_u64(),
            detail["free_bytes"].as_u64(),
        );
    }
    let Some(module) = stopped
        .detail
        .as_ref()
        .and_then(|d| d["module"].as_str())
        .filter(|id| !id.is_empty())
    else {
        return switch::switch_stopped();
    };
    match stopped.code {
        SwitchStopCode::OwnerUnreachable => switch::switch_part_silent(module),
        SwitchStopCode::OwnerReplyUnreadable => switch::switch_part_not_understood(module),
        SwitchStopCode::OwnerRefused
        | SwitchStopCode::MoveFailed
        | SwitchStopCode::ViewRejected => switch::switch_part_refused(module),
        _ => switch::switch_stopped(),
    }
}

#[derive(Default)]
pub(super) struct CallHealth {
    may_have_applied: bool,
    replay_uncertain: bool,
    transport_recorded: bool,
    last_warn: Option<Instant>,
    outage: Option<Outage>,
}

struct Outage {
    since: Instant,
    detail: Value,
}

pub(super) enum Owner<T> {
    Answer(T),
    Retry,
    Stop,
}

impl Driver<'_> {
    pub(super) fn stop_on_refusal(
        &self,
        row: &HarnessSwitch,
        call: SwitchCall,
        stop_code: SwitchStopCode,
        refusal: &Refused,
    ) -> Result<(), CoreStoreError> {
        let detail = refusal_detail(row, call, refusal);
        if self.store().mark_app_runner_head_switch_stuck_with_detail(
            self.id,
            stop_code,
            STOP_MESSAGE,
            Some(&detail),
            self.now(),
        )? {
            self.warn_refusal(row, call, &detail);
            self.stopped_halfway();
        }
        Ok(())
    }

    pub(super) fn record_retry_refusal(
        &self,
        row: &HarnessSwitch,
        call: SwitchCall,
        refusal: &Refused,
    ) -> Result<(), CoreStoreError> {
        let detail = refusal_detail(row, call, refusal);
        if self.store().record_app_runner_head_switch_retry_refusal(
            self.id,
            call,
            &refusal.code,
            &detail,
            self.now(),
        )? {
            self.warn_refusal(row, call, &detail);
        }
        Ok(())
    }

    fn warn_refusal(&self, row: &HarnessSwitch, call: SwitchCall, detail: &Value) {
        tracing::warn!(
            switch_id = self.id,
            step = progress(row).step.as_str(),
            call = call.as_str(),
            module = owner_module(row, call),
            refusal_code = detail["code"].as_str().unwrap_or_default(),
            refusal_message = detail["message"].as_str().unwrap_or_default(),
            "harness switch call refused by its owner module"
        );
    }

    pub(super) fn prepare_owner(&self, call: SwitchCall) -> Result<bool, CoreStoreError> {
        let Some(row) = self.row()? else {
            return Ok(false);
        };
        self.owner_calls
            .lock()
            .unwrap()
            .entry(call)
            .or_insert_with(|| CallHealth {
                // A previous driver can have exited after dispatch and before persisting a reply.
                may_have_applied: progress(&row).attempted_calls.contains(&call),
                replay_uncertain: unsettled(&row, call),
                transport_recorded: progress(&row)
                    .progress
                    .as_ref()
                    .and_then(|p| p["owner_transport"]["call"].as_str())
                    == Some(call.as_str()),
                ..CallHealth::default()
            });
        self.store()
            .mark_app_runner_head_switch_call_attempted(self.id, call, self.now())
    }

    pub(super) fn owner_answer<T>(
        &self,
        path: Path,
        call: SwitchCall,
        answer: CallResult<T>,
    ) -> Result<Owner<T>, CoreStoreError> {
        self.owner_answer_with_settlement(path, call, answer, Some(call))
    }

    pub(super) fn owner_answer_with_settlement<T>(
        &self,
        path: Path,
        call: SwitchCall,
        answer: CallResult<T>,
        settled: Option<SwitchCall>,
    ) -> Result<Owner<T>, CoreStoreError> {
        let error = match answer {
            Ok(value) => {
                self.owner_recovered(call)?;
                return Ok(Owner::Answer(value));
            }
            Err(error) => error,
        };
        let Some(row) = self.row()? else {
            return Ok(Owner::Stop);
        };
        if matches!(path, Path::Abort) && row.cancelled_by_restore() {
            // Unlike an interactive switch, the restore retries until its
            // runners can account for the cleanup. It does not go forward.
            self.warn_refusal(&row, call, &json!({"message": format!("{error:?}")}));
            return Ok(Owner::Retry);
        }
        let module = owner_module(&row, call);
        let deadline = progress(&row).retry_deadline_ms;
        let error = match error {
            // Until a reset after the deadline every try would be refused as well.
            CallFailure::RefusedForNow {
                code,
                message,
                resets_at_ms,
            } if resets_at_ms
                .zip(deadline)
                .is_none_or(|(resets_at, deadline)| resets_at <= deadline) =>
            {
                CallFailure::Transport {
                    code: "refused_for_now",
                    owner_code: Some(code),
                    message,
                    before_dispatch: true,
                }
            }
            error => error,
        };
        let (stop_code, stop_message, detail) = match error {
            CallFailure::Transport {
                code,
                owner_code,
                message,
                before_dispatch,
            } => {
                let mut detail =
                    json!({ "module": module, "call": call, "code": code, "message": message });
                if let Some(owner_code) = owner_code {
                    detail["owner_code"] = json!(owner_code);
                }
                let now = Instant::now();
                {
                    let mut calls = self.owner_calls.lock().unwrap();
                    let health = calls.entry(call).or_default();
                    health.transport_recorded = true;
                    health.may_have_applied |= !before_dispatch;
                    health.replay_uncertain |= !before_dispatch;
                    let outage = health.outage.get_or_insert_with(|| Outage {
                        since: now,
                        detail: Value::Null,
                    });
                    outage.detail = detail.clone();
                    if health
                        .last_warn
                        .is_none_or(|last| now.duration_since(last) >= WARN_INTERVAL)
                    {
                        tracing::warn!(switch_id = self.id, call = call.as_str(), module,
                            cause = %detail, "harness switch owner transport failure");
                        health.last_warn = Some(now);
                    }
                }
                self.store().record_app_runner_head_switch_owner_transport(
                    self.id,
                    call,
                    Some(&detail),
                    self.now(),
                )?;
                if matches!(path, Path::Forward) && self.expire_owner(call)? {
                    return Ok(Owner::Stop);
                }
                return Ok(Owner::Retry);
            }
            CallFailure::OwnerRefused { code, message } => (
                SwitchStopCode::OwnerRefused,
                owner_stop_message(module, SwitchStopCode::OwnerRefused, path),
                json!({ "module": module, "call": call, "code": code, "message": message }),
            ),
            CallFailure::RefusedForNow {
                code,
                message,
                resets_at_ms,
            } => (
                SwitchStopCode::OwnerRefused,
                message.clone(),
                json!({ "module": module, "call": call, "code": code, "message": message, "resets_at_ms": resets_at_ms }),
            ),
            CallFailure::UnreadableReply => (
                SwitchStopCode::OwnerReplyUnreadable,
                owner_stop_message(module, SwitchStopCode::OwnerReplyUnreadable, path),
                json!({ "module": module, "call": call, "code": "owner_reply_unreadable" }),
            ),
        };
        self.owner_recovered(call)?;
        if row.is_legacy_copy() && matches!(path, Path::Abort | Path::Postpoint) {
            // Neither thawing the source nor adopting the destination can be
            // skipped when a legacy owner gives an unusable answer.
            self.warn_refusal(&row, call, &detail);
            return Ok(Owner::Retry);
        }
        let changed = match path {
            Path::Forward => self.store().begin_app_runner_head_switch_owner_abort(
                self.id,
                progress(&row).step,
                stop_code,
                &stop_message,
                &detail,
                settled,
                false,
                self.now(),
            )?,
            Path::Abort | Path::Postpoint => {
                let changed = self.store().mark_app_runner_head_switch_stuck_with_detail(
                    self.id,
                    stop_code,
                    &stop_message,
                    Some(&detail),
                    self.now(),
                )?;
                if changed {
                    self.stopped_halfway();
                }
                changed
            }
        };
        if changed && stop_code == SwitchStopCode::OwnerRefused {
            self.warn_refusal(&row, call, &detail);
        }
        Ok(Owner::Stop)
    }

    pub(super) fn owner_recovered(&self, call: SwitchCall) -> Result<(), CoreStoreError> {
        let had_outage = {
            let mut calls = self.owner_calls.lock().unwrap();
            let health = calls.entry(call).or_default();
            health.may_have_applied = true;
            health.replay_uncertain = false;
            health.outage = None;
            health.transport_recorded
        };
        if had_outage {
            self.store().record_app_runner_head_switch_owner_transport(
                self.id,
                call,
                None,
                self.now(),
            )?;
            self.owner_calls
                .lock()
                .unwrap()
                .entry(call)
                .or_default()
                .transport_recorded = false;
        }
        Ok(())
    }

    pub(super) fn forget_owner_calls(&self) {
        self.owner_calls.lock().unwrap().clear();
    }

    pub(super) async fn owner_pause(
        &self,
        call: SwitchCall,
        delay: Duration,
    ) -> Result<bool, CoreStoreError> {
        let deadline = self
            .owner_calls
            .lock()
            .unwrap()
            .get(&call)
            .and_then(|health| health.outage.as_ref())
            .map(|outage| outage.since + UNREACHABLE_AFTER);
        let delay = deadline.map_or(delay, |deadline| {
            delay.min(deadline.saturating_duration_since(Instant::now()))
        });
        Ok(self.pause(Path::Forward, delay).await? && !self.expire_owner(call)?)
    }

    fn expire_owner(&self, call: SwitchCall) -> Result<bool, CoreStoreError> {
        let (detail, settled, not_dispatched) = {
            let calls = self.owner_calls.lock().unwrap();
            let Some(health) = calls.get(&call) else {
                return Ok(false);
            };
            let Some(outage) = &health.outage else {
                return Ok(false);
            };
            if outage.since.elapsed() < UNREACHABLE_AFTER {
                return Ok(false);
            }
            (
                outage.detail.clone(),
                (!health.replay_uncertain).then_some(call),
                !health.may_have_applied,
            )
        };
        let Some(row) = self.row()? else {
            return Ok(true);
        };
        self.store().begin_app_runner_head_switch_owner_abort(
            self.id,
            progress(&row).step,
            SwitchStopCode::OwnerUnreachable,
            &owner_stop_message(
                owner_module(&row, call),
                SwitchStopCode::OwnerUnreachable,
                Path::Forward,
            ),
            &detail,
            settled,
            not_dispatched,
            self.now(),
        )?;
        Ok(true)
    }
}

pub(super) fn refusal_detail(row: &HarnessSwitch, call: SwitchCall, refusal: &Refused) -> Value {
    json!({
        "module": owner_module(row, call),
        "call": call,
        "code": refusal.code,
        "message": refusal.message,
    })
}

fn owner_module(row: &HarnessSwitch, call: SwitchCall) -> &str {
    use SwitchCall::*;
    match call {
        SettleSends => &row.source.runner_module,
        Freeze | FreezeAgain | Export | AbortSource | Leave if is_sealed(row) => {
            &row.source.runner_module
        }
        Import | AbortDestination | InstallView if is_sealed(row) => {
            runner_module(&row.target_harness)
        }
        InputLimit | SummaryReason | RetryMemoryId | PlanCompaction => "prefrontal",
        Freeze | FreezeAgain | Translate | AbortSource | ReleaseSource | CommitThalamus
        | Export | Leave => "thalamus-harness",
        WrapUpStart | SummarizerRead | SummarizerWatch | Check | MoveRun => "magic-context",
        Import | ReleaseDestination | AbortDestination | FirstSend | Compose => "broca",
        CopySession => AFT_MODULE,
        InstallView if row.target_harness == "broca" => "broca",
        InstallView => "thalamus-harness",
        Register | EndBinding => "entorhinal",
    }
}
