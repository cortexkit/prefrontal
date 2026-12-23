use super::{
    super::ports::{Answer, CallFailure, CallResult, Refused},
    forward::{destination_chat, import_request, translate_request, translation_matches},
    *,
};

impl Driver<'_> {
    pub(super) async fn abort(&self, row: &HarnessSwitch) -> Result<(), CoreStoreError> {
        use SwitchCall::*;

        // A transport failure can hide an applied call. Replay each uncertain
        // forward call before any cleanup, so release/abort cannot run first.
        if unsettled(row, Freeze)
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
        if unsettled(row, Translate) {
            let request = translate_request(row)?;
            if !self
                .confirm(row, Translate, || async {
                    self.shared
                        .thalamus
                        .translate(self.id, &row.source, &request)
                        .await
                        .and_then(|answer| {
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
        if unsettled(row, Import) {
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
            let destination = destination_chat(row)?;
            if !self
                .confirm(row, ReleaseDestination, || async {
                    self.shared.broca.release(self.id, &destination).await
                })
                .await?
            {
                return Ok(());
            }
        }
        if (app.attempted_calls.contains(&Freeze) || app.attempted_calls.contains(&Translate))
            && !app.call_replies.contains_key(&AbortSource)
            && !self
                .confirm(row, AbortSource, || async {
                    self.shared.thalamus.abort(self.id, &row.source).await.map(
                        |answer| match answer {
                            Answer::Accepted(()) => Answer::Accepted(true),
                            Answer::Refused(refusal) => Answer::Refused(refusal),
                        },
                    )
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
