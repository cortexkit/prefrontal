use super::{
    super::ports::{Answer, CallFailure, CallResult, Chat, Refused},
    *,
};

impl Driver<'_> {
    pub(super) async fn abort(&self, row: &HarnessSwitch) -> Result<(), CoreStoreError> {
        use SwitchCall::*;
        let app = progress(row);
        // Never replay translate or import: a lost answer cannot justify creating
        // a new chat during cleanup. Abort a known or possibly imported chat by id.
        let destination = if row.target_harness == "broca" {
            (app.attempted_calls.contains(&Import)
                && app
                    .call_replies
                    .get(&Import)
                    .is_none_or(|answer| answer.is_null() || answer.get("Accepted").is_some()))
            .then_some(app.destination_name.as_deref())
            .flatten()
        } else {
            app.call_replies
                .get(&Translate)
                .and_then(|answer| answer["Accepted"]["Thalamus"]["session_id_new"].as_str())
        };
        if let Some(session) = destination.filter(|_| {
            !app.call_replies.contains_key(&AbortDestination)
                && !app.call_replies.contains_key(&ReleaseDestination)
        }) {
            let chat = Chat {
                runner: super::super::start::runner_module(&row.target_harness).into(),
                harness: row.target_harness.clone(),
                session: session.into(),
            };
            let request = self.move_call(row, AbortDestination);
            if !self
                .undo_destination(AbortDestination, &chat, &request)
                .await?
            {
                return Ok(());
            }
        }
        if (app.attempted_calls.contains(&Freeze) || app.attempted_calls.contains(&Translate))
            && !app.call_replies.contains_key(&AbortSource)
            && !self
                .confirm(row, AbortSource, || async {
                    cleaned_up(row, self.shared.thalamus.abort(self.id, &row.source).await)
                })
                .await?
        {
            return Ok(());
        }

        if self.active(Path::Abort)? {
            // Atomically roll back the scope and lift the delivery hold.
            self.store().abort_runner_head_switch(self.id, self.now())?;
        }
        Ok(())
    }

    pub(super) fn leave_destination(
        &self,
        destination: &Chat,
        failure: String,
    ) -> Result<(), CoreStoreError> {
        if self
            .store()
            .leave_app_runner_head_switch_destination(self.id, self.now())?
        {
            tracing::warn!(
                switch_id = self.id,
                session_id = destination.session,
                failure,
                "an undone harness switch couldn't delete its new chat; it is tried again in the background"
            );
        }
        Ok(())
    }

    pub(super) async fn confirm<
        T: Serialize,
        F: Future<Output = CallResult<Answer<T, Refused>>>,
    >(
        &self,
        row: &HarnessSwitch,
        call: SwitchCall,
        mut request: impl FnMut() -> F,
    ) -> Result<bool, CoreStoreError> {
        let mut backoff = Backoff::default();
        while self.prepare(Path::Abort, call)? {
            let result = self.await_rpc(request()).await;
            match self.owner_answer(Path::Abort, call, result)? {
                Owner::Answer(Answer::Accepted(answer)) => {
                    self.save(call, &answer)?;
                    return self.active(Path::Abort);
                }
                Owner::Answer(Answer::Refused(refusal)) => {
                    self.record_retry_refusal(row, call, &refusal)?;
                }
                Owner::Retry => {}
                Owner::Stop => break,
            }
            if !self.pause(Path::Abort, backoff.next()).await? {
                break;
            }
        }
        Ok(false)
    }
}

pub(super) fn cleaned_up(
    row: &HarnessSwitch,
    reply: CallResult<Answer<(), Refused>>,
) -> CallResult<Answer<bool, Refused>> {
    match reply {
        Ok(Answer::Accepted(())) => Ok(Answer::Accepted(true)),
        Err(CallFailure::OwnerRefused { code, .. })
            if (row.cancelled_by_restore() || row.is_legacy_copy())
                && code == "session_unknown" =>
        {
            Ok(Answer::Accepted(true))
        }
        Ok(Answer::Refused(refusal)) => Ok(Answer::Refused(refusal)),
        Err(error) => Err(error),
    }
}
