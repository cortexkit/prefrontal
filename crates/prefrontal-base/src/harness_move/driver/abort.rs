use super::{
    super::ports::{Answer, CallFailure, CallResult, Chat, Refused},
    forward::{destination_chat, import_request, translate_request, translation_matches},
    *,
};

impl Driver<'_> {
    pub(super) async fn abort(&self, row: &HarnessSwitch) -> Result<(), CoreStoreError> {
        use SwitchCall::*;
        let restored = row.cancelled_by_restore();

        // A transport failure can hide an applied call. Replay each uncertain
        // forward call before any cleanup, so release/abort cannot run first.
        if !restored
            && unsettled(row, Freeze)
            && !self
                .confirm(row, Freeze, || async {
                    self.shared
                        .thalamus
                        .freeze(self.id, &row.source)
                        .await
                        .map(|answer| Answer::Accepted(answer.receipt()))
                })
                .await?
        {
            return Ok(());
        }
        if !restored && unsettled(row, Translate) {
            let request = translate_request(row)?;
            if !self
                .confirm(row, Translate, || async {
                    self.shared
                        .thalamus
                        .translate(self.id, &row.source, &request)
                        .await
                        .and_then(|answer| {
                            // A runner that no longer serves translate answers
                            // InvalidParams. A refusal creates no destination,
                            // but the source still needs to be thawed.
                            translation_matches(row, &answer)
                                .then_some(Answer::Accepted(answer))
                                .ok_or(CallFailure::UnreadableReply)
                        })
                })
                .await?
            {
                return Ok(());
            }
        }
        if !restored && unsettled(row, Import) {
            let request = import_request(row)?;
            if !self
                .confirm(row, Import, || async {
                    self.shared
                        .broca
                        .import(&request)
                        .await
                        .map(Answer::Accepted)
                })
                .await?
            {
                return Ok(());
            }
        }

        let app = progress(row);
        if app.attempted_calls.contains(&Import)
            && !app.call_replies.contains_key(&ReleaseDestination)
        {
            if !self.release_destination(row).await? {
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

    /// Delete the new chat, once. Nobody uses it: the Fonso never lived there, and
    /// every import call is answered by now. So an owner that can't delete it must
    /// not keep the Fonso paused. The release of closed sessions then goes on
    /// trying in the background.
    async fn release_destination(&self, row: &HarnessSwitch) -> Result<bool, CoreStoreError> {
        let call = SwitchCall::ReleaseDestination;
        if !self.prepare(Path::Abort, call)? {
            return Ok(false);
        }
        let destination = destination_chat(row)?;
        let answer = self
            .await_rpc(self.shared.broca.release(self.id, &destination))
            .await;
        let failure = match answer {
            Ok(Answer::Accepted(released)) => {
                self.save(call, &released)?;
                return self.active(Path::Abort);
            }
            Ok(Answer::Refused(refusal)) => format!("{refusal:?}"),
            Err(failure) => format!("{failure:?}"),
        };
        self.leave_destination(&destination, failure)?;
        self.active(Path::Abort)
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
            if row.cancelled_by_restore() && code == "session_unknown" =>
        {
            Ok(Answer::Accepted(true))
        }
        Ok(Answer::Refused(refusal)) => Ok(Answer::Refused(refusal)),
        Err(error) => Err(error),
    }
}
