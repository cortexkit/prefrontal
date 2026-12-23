use super::*;
use crate::harness_move::{
    driver::notices::DONE_TEXT,
    ports::{Commit, FirstSend, Release},
};
use prefrontal_core_store::runner_head::switch_harness::PlanPin;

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
        let mut backoff = Backoff::default();
        if row.target_harness != "broca" {
            loop {
                let call = SwitchCall::CommitThalamus;
                match self
                    .post_rpc(call, self.shared.start.commit_thalamus(self.id))
                    .await?
                {
                    Owner::Stop => return Ok(()),
                    Owner::Answer(Commit::MemoryLeftBehind) => return self.stuck_without_list(),
                    Owner::Answer(Commit::Committed)
                        if is_sealed(row) && self.destination_adopted()? =>
                    {
                        self.save(call, &true)?;
                        return self.advance(SwitchStep::Start, SwitchStep::Leave);
                    }
                    Owner::Answer(Commit::Committed) | Owner::Retry => {}
                }
                if !self.post_pause(backoff.next()).await? {
                    return Ok(());
                }
            }
        }

        while let Some(row) = self.row()? {
            if self.post_deadline()?.is_none() {
                break;
            }
            match self.broca_cutover(&row).await? {
                Cutover::Progress => backoff = Backoff::default(),
                Cutover::Retry if self.post_pause(backoff.next()).await? => {}
                Cutover::Retry | Cutover::Stop => break,
            }
        }
        Ok(())
    }

    fn destination_adopted(&self) -> Result<bool, CoreStoreError> {
        Ok(self.row()?.is_some_and(|row| {
            row.destination
                .is_some_and(|binding| binding.adopted_at_ms.is_some())
        }))
    }

    async fn broca_cutover(&self, row: &HarnessSwitch) -> Result<Cutover, CoreStoreError> {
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

        if progress(row).first_send_reply.is_none() {
            let request = FirstSend {
                send_id: format!("{}:first", self.id),
                prompt: DONE_TEXT,
            };
            let reply = match self
                .post_rpc(SwitchCall::FirstSend, start.first_send(&binding, &request))
                .await?
            {
                Owner::Answer(Answer::Accepted(reply)) => reply,
                Owner::Answer(Answer::Refused(refusal)) => {
                    self.record_retry_refusal(row, SwitchCall::FirstSend, &refusal)?;
                    return Ok(Cutover::Retry);
                }
                Owner::Retry => return Ok(Cutover::Retry),
                Owner::Stop => return Ok(Cutover::Stop),
            };
            return Ok(
                if self
                    .store()
                    .record_app_runner_head_switch_accepted_first_send(
                        self.id,
                        &reply,
                        self.now(),
                    )?
                {
                    Cutover::Progress
                } else {
                    Cutover::Retry
                },
            );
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
            self.advance(SwitchStep::Start, SwitchStep::Leave)?;
            return Ok(Cutover::Stop);
        }
        if reply::<Release>(row, SwitchCall::ReleaseSource)?.is_none() {
            return match self
                .post_rpc(
                    SwitchCall::ReleaseSource,
                    self.shared.thalamus.release_source(self.id, &row.source),
                )
                .await?
            {
                Owner::Answer(Answer::Accepted(release)) => {
                    self.save(SwitchCall::ReleaseSource, &release)?;
                    Ok(Cutover::Progress)
                }
                Owner::Answer(Answer::Refused(refusal)) => {
                    self.record_retry_refusal(row, SwitchCall::ReleaseSource, &refusal)?;
                    Ok(Cutover::Retry)
                }
                Owner::Retry => Ok(Cutover::Retry),
                Owner::Stop => Ok(Cutover::Stop),
            };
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
