use super::*;

impl AlfonsoCoreStore {
    /// Record the single deferred resend of a prepared attempt without changing its payload.
    pub fn defer_llm_attempt_for_session_release(
        &self,
        attempt_id: &str,
        delete_after_ms: i64,
    ) -> ConsultStoreResult<bool> {
        self.with_conn(|conn| {
            conn.execute(
                "UPDATE llm_attempt SET next_action_at=?2,probe_attempts=probe_attempts+1,
                    registry_context_json=json_set(COALESCE(registry_context_json,'{}'),
                      '$.sessionReleaseRetry', json_object('send_id',send_id,'at_ms',?2))
                 WHERE attempt_id=?1 AND state='prepared'
                   AND json_extract(registry_context_json,'$.sessionReleaseRetry.send_id') IS NOT send_id",
                params![attempt_id, delete_after_ms],
            )
        })
        .map(|changed| changed == 1)
        .map_err(err)
    }

    /// Re-probe only an unacknowledged attempt whose send is known not to have run.
    pub fn pause_llm_attempt_for_runner(
        &self,
        attempt_id: &str,
        next_action_at: i64,
    ) -> ConsultStoreResult<bool> {
        self.with_conn(|conn| {
            conn.execute(
                "UPDATE llm_attempt SET next_action_at=?2
                 WHERE attempt_id=?1 AND state='prepared' AND sent_at IS NULL
                   AND json_extract(registry_context_json,'$.brocaSend.receipt') IS NULL
                   AND (json_extract(registry_context_json,'$.brocaSend.sendId') IS NULL
                        OR json_extract(registry_context_json,'$.brocaSend.refusal') IS NOT NULL)
                   AND json_extract(error_json,'$.send_outcome') IS NOT 'unknown'",
                params![attempt_id, next_action_at],
            )
        })
        .map(|changed| changed == 1)
        .map_err(err)
    }

    /// Defer a cancel probe only if the observed turn and its clock are still current.
    pub fn defer_cancel_grace_probe(
        &self,
        expected: &LlmAttemptRecord,
        grace_at: i64,
    ) -> ConsultStoreResult<bool> {
        self.with_conn(|conn| {
            conn.execute(
                "UPDATE llm_attempt SET next_action_at=?2,probe_attempts=probe_attempts+1
                 WHERE attempt_id=?1 AND state='canceling' AND cancel_grace_at=?2
                   AND session_id=?3 AND send_id=?4 AND registry_context_json IS ?5
                   AND next_action_at=?6",
                params![
                    expected.attempt_id,
                    grace_at,
                    expected.session_id,
                    expected.send_id,
                    expected.registry_context_json,
                    expected.next_action_at,
                ],
            )
        })
        .map(|changed| changed == 1)
        .map_err(err)
    }

    /// Remember that the completed run could not be harvested. A later turn's
    /// registry state must not be overwritten by this run's harvest.
    pub fn record_consult_terminal_reply_refusal(
        &self,
        expected: &LlmAttemptRecord,
        send_id: &str,
        run_id: &str,
    ) -> ConsultStoreResult<bool> {
        self.with_conn(|conn| {
            conn.execute(
                "UPDATE llm_attempt SET registry_context_json=json_set(COALESCE(registry_context_json,'{}'),
                     '$.terminalReplyRefusal',json_object('sendId',?5,'runId',?6))
                 WHERE attempt_id=?1 AND state=?2 AND session_id=?3 AND registry_context_json IS ?4
                   AND send_id=?7
                   AND (json_extract(registry_context_json,'$.terminalReplyRefusal.sendId') IS NOT ?5
                     OR json_extract(registry_context_json,'$.terminalReplyRefusal.runId') IS NOT ?6)",
                params![
                    expected.attempt_id,
                    expected.state.token(),
                    expected.session_id,
                    expected.registry_context_json,
                    send_id,
                    run_id,
                    expected.send_id,
                ],
            )
        })
        .map(|changed| changed == 1)
        .map_err(err)
    }
}

impl AlfonsoCoreStore {
    pub fn reschedule_attempt_without_spending_status(
        &self,
        attempt_id: &str,
        send_id: &str,
        now: i64,
        next_action_at: i64,
    ) -> ConsultStoreResult<bool> {
        self.with_conn(|conn| {
            conn.execute(
                "UPDATE llm_attempt SET next_action_at=?4,probe_attempts=probe_attempts+1,
                   registry_context_json=json_set(registry_context_json, '$.brocaSend.statusMissingSinceMs',
                     COALESCE(json_extract(registry_context_json,'$.brocaSend.statusMissingSinceMs'),?3))
                 WHERE attempt_id=?1 AND send_id=?2 AND state='prepared'
                   AND json_extract(registry_context_json,'$.brocaSend.sendId')=?2",
                params![attempt_id, send_id, now, next_action_at],
            )
            .map(|changed| changed == 1)
        }).map_err(err)
    }
}

pub(super) fn reschedule(
    store: &AlfonsoCoreStore,
    attempt_id: &str,
    next_action_at: i64,
) -> ConsultStoreResult<bool> {
    store
        .with_conn(|conn| {
            Ok(conn.execute(
                "UPDATE llm_attempt SET next_action_at=?2,probe_attempts=probe_attempts+1
             WHERE attempt_id=?1 AND state IN ('prepared','sent','canceling')",
                params![attempt_id, next_action_at],
            )? == 1)
        })
        .map_err(err)
}
