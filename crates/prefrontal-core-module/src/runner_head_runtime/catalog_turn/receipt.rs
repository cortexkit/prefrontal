use super::*;

#[derive(Debug)]
pub(in super::super) enum Start {
    Owned(RunnerHeadCatalogSend, LlmRunnerSendReply, Value),
    Independent,
    Refused,
    Unreadable,
    Unknown,
}

impl Start {
    pub(super) fn apply(&self, starts: &mut RunnerHeadCatalogStarts, run: &str) {
        let Some(index) = starts.unresolved.iter().position(|id| id == run) else {
            return;
        };
        match self {
            Self::Owned(..) | Self::Independent => {
                starts.effective_run = Some(run.to_owned());
                starts.unresolved.drain(..=index);
            }
            Self::Refused => {
                starts.unresolved.remove(index);
            }
            Self::Unknown | Self::Unreadable => {}
        }
    }
}

impl HeadCatalog<'_> {
    pub(super) fn candidates(&self, run: &str) -> Result<Vec<RunnerHeadCatalogSend>, String> {
        self.runtime
            .store
            .runner_head_catalog_sends(
                &self.scope,
                &self.binding.harness,
                &self.binding.project_root,
                run,
            )
            .map_err(|error| error.to_string())
    }

    pub(super) fn send(&self, candidate: &RunnerHeadCatalogSend) -> CatalogSend {
        CatalogSend {
            session_id: self.scope.native_session.clone(),
            send_id: candidate.send_id.clone(),
            submission_id: candidate.submission_id.clone(),
            run_id: candidate.run_id.clone(),
        }
    }

    pub(super) async fn start(&self, run: &str) -> Result<Start, String> {
        self.start_excluding(run, None).await
    }

    pub(super) async fn start_excluding(
        &self,
        run: &str,
        not_dispatched: Option<&str>,
    ) -> Result<Start, String> {
        let candidates_for = || {
            self.candidates(run).map(|mut candidates| {
                candidates
                    .retain(|candidate| Some(candidate.attempt_id.as_str()) != not_dispatched);
                candidates
            })
        };
        let candidates = candidates_for()?;
        if candidates.is_empty() {
            return Ok(Start::Independent);
        }
        if candidates.iter().any(|candidate| {
            let sent = self.send(candidate);
            candidate
                .queued_refusal()
                .and_then(|raw| serde_json::from_value(raw).ok())
                .and_then(|reply| self.policy.queued_refusal(&sent, &sent, &reply))
                .is_some_and(|block| block.send().run_id.as_deref() == Some(run))
        }) {
            return Ok(Start::Refused);
        }
        let reads = futures_util::future::join_all(candidates.iter().map(|candidate| async {
            if let Some(port) = self.observation {
                return port.catalog_send_status(&candidate.send_id).await;
            }
            let request = json!({"send_id":candidate.send_id});
            RuntimeRunnerHeadSender::require_inbox_send_scope(
                &self.runtime.store,
                &self.binding,
                &request,
            )?;
            self.runtime
                .runner_head_queue_control(
                    &self.binding,
                    cortexkit_role_llm_runner::ops::SESSION_SEND_STATUS,
                    request,
                )
                .await
        }));
        let Ok(replies) = tokio::time::timeout(CALL_TIMEOUT, reads).await else {
            return Ok(Start::Unreadable);
        };
        if candidates_for()? != candidates {
            return Ok(Start::Unreadable);
        }
        let (mut unresolved, mut ambiguous, mut refused) = (false, false, false);
        for (candidate, read) in candidates.into_iter().zip(replies) {
            let raw = match read {
                Ok(Some(raw)) => raw,
                // A missing record may still land; it is not an unknown receipt.
                _ => {
                    unresolved = true;
                    continue;
                }
            };
            let sent = self.send(&candidate);
            let Ok(reply) = serde_json::from_value::<LlmRunnerSendReply>(raw.clone()) else {
                unresolved = true;
                continue;
            };
            if !self.policy.status_matches(&sent, &sent, &reply) {
                unresolved = true;
                continue;
            }
            if reply.delivered == Some(LlmRunnerDeliveredAs::Turn) {
                match reply.correlation.delivered_ref.as_deref() {
                    Some(id)
                        if id == run
                            && matches!(
                                reply.response,
                                LlmRunnerSendResponse::Active { .. }
                                    | LlmRunnerSendResponse::Paused { .. }
                                    | LlmRunnerSendResponse::Finished { .. }
                            ) =>
                    {
                        return Ok(Start::Owned(candidate, reply, raw));
                    }
                    Some(id) if !id.is_empty() && id != run => continue,
                    _ => {
                        unresolved = true;
                        continue;
                    }
                }
            }
            if let Some(block) = self.policy.queued_refusal(&sent, &sent, &reply) {
                match block.send().run_id.as_deref() {
                    Some(id) if id == run => refused = true,
                    Some(_) => {}
                    None => unresolved = true,
                }
            } else if raw["state"] == "unknown" || raw["delivered"]["as"] == "unknown" {
                ambiguous = true;
            } else if reply.delivered != Some(LlmRunnerDeliveredAs::Step)
                && !matches!(reply.response, LlmRunnerSendResponse::Finished { .. })
            {
                unresolved = true;
            }
        }
        Ok(if refused {
            Start::Refused
        } else if unresolved {
            Start::Unreadable
        } else if ambiguous {
            Start::Unknown
        } else {
            Start::Independent
        })
    }

    pub(super) async fn full_status(&self, run: &str) -> Option<RunStatusEnvelope> {
        use cortexkit_role_llm_runner::ops::{RUN_RESULT, RUN_STATUS};
        // A short view cannot establish that the cause is absent. Either full
        // per-run answer can, provided it identifies the same terminal run.
        tokio::time::timeout(CALL_TIMEOUT, async {
            let mut partial = None;
            for method in [RUN_STATUS, RUN_RESULT] {
                let Ok(raw) = self.port.call(method, json!({"run_id": run})).await else {
                    continue;
                };
                if raw
                    .get("session_id")
                    .is_some_and(|id| id.as_str() != Some(&self.scope.native_session))
                {
                    continue;
                }
                let Ok(status) = serde_json::from_value::<RunStatusEnvelope>(raw) else {
                    continue;
                };
                if status.run_id.as_deref().is_none_or(|id| id == run)
                    && status.state.is_some_and(|state| {
                        crate::llm_runner_consumer::run_state_has_ended(Some(state))
                    })
                {
                    if full_stop_status(self.policy, &self.scope.native_session, run, &status)
                        .is_some()
                    {
                        return Some(status);
                    }
                    partial = Some(status);
                }
            }
            partial
        })
        .await
        .ok()
        .flatten()
    }
}
