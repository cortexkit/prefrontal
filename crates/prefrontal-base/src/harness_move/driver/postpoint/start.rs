use cortexkit_role_llm_runner::errors::PLAN_STALE;

use super::*;
use crate::harness_move::{
    driver::notices::done_text,
    ports::{Commit, FirstSend, FirstSendReceipt},
};
use prefrontal_core_store::runner_head::{switch_harness::PlanPin, RunnerHeadBinding};

/// When the person is told that the new harness keeps the switch waiting.
const TELL_PERSON_AFTER: Duration = Duration::from_secs(5 * 60);

/// How the last step waits. A harness that is still starting is asked again
/// soon, and never less often than once a minute.
struct StartWait {
    backoff: Backoff,
    since: Option<Instant>,
    told: bool,
}

impl Default for StartWait {
    fn default() -> Self {
        Self {
            backoff: Backoff::between(Duration::from_secs(2), Duration::from_secs(60)),
            since: None,
            told: false,
        }
    }
}

enum Cutover {
    Progress,
    Retry,
    Stop,
}

impl Driver<'_> {
    pub(super) async fn start_destination(
        &self,
        row: &HarnessSwitch,
    ) -> Result<(), CoreStoreError> {
        let mut wait = StartWait::default();
        if row.target_harness != "broca" {
            loop {
                let call = SwitchCall::CommitThalamus;
                match self
                    .post_rpc(call, self.shared.start.commit_thalamus(self.id))
                    .await?
                {
                    Owner::Stop => return Ok(()),
                    Owner::Answer(Commit::MemoryLeftBehind) if row.is_legacy_copy() => {}
                    Owner::Answer(Commit::MemoryLeftBehind) => return self.stuck_without_list(),
                    Owner::Answer(Commit::Committed) if row.is_legacy_copy() => return Ok(()),
                    Owner::Answer(Commit::Committed)
                        if is_sealed(row) && self.destination_adopted()? =>
                    {
                        self.save(call, &true)?;
                        return self.advance(SwitchStep::Start, SwitchStep::Leave);
                    }
                    Owner::Answer(Commit::Committed) | Owner::Retry => {}
                }
                if !self.wait_to_start(&mut wait, row.is_legacy_copy()).await? {
                    return Ok(());
                }
            }
        }

        let mut composed_again = false;
        while let Some(row) = self.row()? {
            if self.post_deadline()?.is_none() {
                break;
            }
            match self.broca_cutover(&row, &mut composed_again).await? {
                Cutover::Progress => wait = StartWait::default(),
                Cutover::Retry if self.wait_to_start(&mut wait, row.is_legacy_copy()).await? => {}
                Cutover::Retry | Cutover::Stop => break,
            }
        }
        Ok(())
    }

    /// Pause before the start is tried again. `false` leaves the switch to the
    /// next look at its row.
    async fn wait_to_start(
        &self,
        wait: &mut StartWait,
        legacy_copy: bool,
    ) -> Result<bool, CoreStoreError> {
        let since = *wait.since.get_or_insert_with(Instant::now);
        if !wait.told
            && since.elapsed() >= TELL_PERSON_AFTER
            && !legacy_copy
            && !self.destination_adopted()?
        {
            match self.tell_person_it_waits().await {
                Ok(()) => wait.told = true,
                Err(error) => {
                    tracing::warn!(switch_id = self.id, %error, "harness switch notice failed")
                }
            }
        }
        self.post_pause(wait.backoff.next()).await
    }

    fn destination_adopted(&self) -> Result<bool, CoreStoreError> {
        Ok(self.row()?.is_some_and(|row| {
            row.destination
                .is_some_and(|binding| binding.adopted_at_ms.is_some())
        }))
    }

    /// `composed_again` says whether this driver already replaced a stale plan.
    async fn broca_cutover(
        &self,
        row: &HarnessSwitch,
        composed_again: &mut bool,
    ) -> Result<Cutover, CoreStoreError> {
        let mut binding = row
            .destination
            .clone()
            .ok_or_else(|| inconsistent("staged Broca binding"))?;
        let start = &self.shared.start;

        // Each reply is durable before the next owner call. The staged binding
        // itself carries the proofs for compose, first-send adoption and finish.
        if binding.plan_identity.is_empty() {
            let plan = match self
                .post_rpc(SwitchCall::Compose, start.compose_broca(self.id, &binding))
                .await?
            {
                Owner::Answer(plan) => plan,
                Owner::Retry => return Ok(Cutover::Retry),
                Owner::Stop => return Ok(Cutover::Stop),
            };
            binding.plan = plan.plan;
            binding.plan_identity = plan.identity;
            return Ok(
                match self.store().pin_runner_head_switch_route_plan(
                    self.id,
                    &binding,
                    plan.route_projection,
                )? {
                    PlanPin::Pinned => Cutover::Progress,
                    PlanPin::SwitchChanged => Cutover::Retry,
                    PlanPin::MemoryLeftBehind => {
                        self.stuck_without_list()?;
                        Cutover::Stop
                    }
                },
            );
        }

        if !progress(row).first_send_landed() {
            return self.broca_first_send(row, &binding, composed_again).await;
        }

        if binding.adopted_at_ms.is_none() {
            return Ok(
                if self
                    .store()
                    .confirm_runner_head_switch_adopted(self.id, self.now())?
                {
                    Cutover::Progress
                } else {
                    Cutover::Retry
                },
            );
        }

        if reply::<bool>(row, SwitchCall::Register)? != Some(true) {
            return self
                .confirm_cutover_call(SwitchCall::Register, start.register(self.id, &binding))
                .await;
        }
        if reply::<bool>(row, SwitchCall::EndBinding)? != Some(true) {
            return self
                .confirm_cutover_call(
                    SwitchCall::EndBinding,
                    start.end_binding(self.id, &row.source),
                )
                .await;
        }
        if is_sealed(row) {
            if progress(row).step == SwitchStep::Start {
                self.advance(SwitchStep::Start, SwitchStep::Leave)?;
            }
            return Ok(Cutover::Stop);
        }
        Ok(
            if self
                .store()
                .finish_runner_head_switch(self.id, self.now())?
            {
                Cutover::Stop
            } else {
                Cutover::Retry
            },
        )
    }

    async fn broca_first_send(
        &self,
        row: &HarnessSwitch,
        binding: &RunnerHeadBinding,
        composed_again: &mut bool,
    ) -> Result<Cutover, CoreStoreError> {
        let app = progress(row);
        let attempt = app.first_send_attempt;
        // Attempt zero must match the send ID used before attempts were stored.
        let send_id = if attempt == 0 {
            format!("{}:first", self.id)
        } else {
            format!("{}:first:{attempt}", self.id)
        };
        let start = &self.shared.start;
        let call = SwitchCall::FirstSend;
        let answer = if app.first_send_pending() {
            self.post_rpc(call, async {
                start
                    .first_send_status(binding, &send_id)
                    .await
                    .map(Answer::Accepted)
            })
            .await?
        } else {
            let request = FirstSend {
                send_id,
                prompt: done_text(row),
            };
            self.post_rpc(call, start.first_send(binding, &request))
                .await?
        };
        let receipt = match answer {
            Owner::Answer(Answer::Accepted(receipt)) => receipt,
            Owner::Answer(Answer::Refused(refusal)) if refusal.code == PLAN_STALE => {
                // The runner wrote nothing, and it would refuse this plan
                // every time. Let the next try start with a new one.
                self.store()
                    .unpin_runner_head_switch_plan(self.id, self.now())?;
                if std::mem::replace(composed_again, true) {
                    if row.is_legacy_copy() {
                        return Ok(Cutover::Retry);
                    }
                    self.stop_on_refusal(row, call, SwitchStopCode::OwnerRefused, &refusal)?;
                    return Ok(Cutover::Stop);
                }
                return Ok(Cutover::Progress);
            }
            Owner::Answer(Answer::Refused(refusal)) => {
                self.record_retry_refusal(row, call, &refusal)?;
                return Ok(Cutover::Retry);
            }
            Owner::Retry => return Ok(Cutover::Retry),
            Owner::Stop => return Ok(Cutover::Stop),
        };
        if receipt == FirstSendReceipt::Pending && app.first_send_pending() {
            return Ok(Cutover::Retry);
        }
        let saved = self.store().record_app_runner_head_switch_first_send(
            self.id,
            attempt,
            &receipt,
            self.now(),
        )?;
        if let FirstSendReceipt::NotDelivered(message) = receipt {
            self.record_retry_refusal(
                row,
                call,
                &crate::harness_move::ports::Refused {
                    code: "not_delivered".into(),
                    message,
                },
            )?;
            return Ok(Cutover::Retry);
        }
        Ok(if saved {
            Cutover::Progress
        } else {
            Cutover::Retry
        })
    }

    async fn confirm_cutover_call(
        &self,
        call: SwitchCall,
        rpc: impl Future<Output = crate::harness_move::ports::CallResult<()>>,
    ) -> Result<Cutover, CoreStoreError> {
        match self.post_rpc(call, rpc).await? {
            Owner::Answer(()) => {
                self.save(call, &true)?;
                Ok(Cutover::Progress)
            }
            Owner::Retry => Ok(Cutover::Retry),
            Owner::Stop => Ok(Cutover::Stop),
        }
    }
}
