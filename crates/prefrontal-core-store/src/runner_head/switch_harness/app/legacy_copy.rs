use super::*;

impl AlfonsoCoreStore {
    pub fn prepare_legacy_copy_abort(&self, id: &str, now: i64) -> Result<bool, CoreStoreError> {
        self.write_app_switch(now, |tx| {
            let Some(row) = load_app(tx, id)? else {
                return Ok(false);
            };
            let app = row.app.as_ref().ok_or(rusqlite::Error::InvalidQuery)?;
            if !row.is_legacy_copy()
                || row.phase != SwitchPhase::Open
                || app.point_of_no_return_at_ms.is_some()
            {
                return Ok(false);
            }
            let resumed = resume_stuck(tx, &row, now, self.is_agent_identity_cut())?;
            if app.abort.is_some() {
                return Ok(resumed);
            }
            start_abort(
                tx,
                id,
                app.step,
                SwitchStopCode::Cancelled,
                "An update interrupted this change of program before anything had moved. The Fonso stays where it was. Start the change again if you still want it.",
                Some(&serde_json::json!({"reason":"legacy_copy_retired"})),
                now,
            )
        })
    }

    pub fn prepare_legacy_copy_finish(&self, id: &str, now: i64) -> Result<bool, CoreStoreError> {
        self.write_app_switch(now, |tx| {
            let Some(row) = load_app(tx, id)? else { return Ok(false) };
            let app = row.app.as_ref().ok_or(rusqlite::Error::InvalidQuery)?;
            if !row.is_legacy_copy() || row.phase != SwitchPhase::Open
                || app.point_of_no_return_at_ms.is_none() || app.abort.is_some()
                || app.legacy_copy_finishing
                || retire::agent_is_retired(tx, &row.source.agent_id, self.is_agent_identity_cut())?
            {
                return Ok(false);
            }
            // Legacy rows saved the reply, not the request. Without a completed
            // reply there is no way to finish moving memory without rebuilding
            // the old list request. Adoption does not need it.
            let memory_moved = app.call_replies.get(&SwitchCall::MoveRun).is_some_and(|reply| {
                reply["Done"]["source_advanced"].as_bool() == Some(false)
            });
            let incomplete = row.state == SwitchState::Stuck || !memory_moved;
            let mut steps = app.steps.clone();
            steps.remove(&SwitchStep::CodeHistory);
            if memory_moved {
                steps.insert(SwitchStep::MoveMemory, SwitchStepState::Done);
            } else {
                steps.remove(&SwitchStep::MoveMemory);
            }
            if steps.get(&SwitchStep::FirstView) != Some(&SwitchStepState::Done) {
                steps.remove(&SwitchStep::FirstView);
            }
            steps.insert(SwitchStep::Start, SwitchStepState::Running);
            Ok(tx.execute(
                "UPDATE runner_head_harness_switch SET state='running', step='start', until_ms=NULL,
                     stopped_code=NULL, stopped_message=NULL, abort_detail_json=NULL,
                     stuck_notice_sent_through=stuck_episode,
                     done_notice_sent=CASE WHEN ?2 THEN 0 ELSE done_notice_sent END,
                     progress_json=json_set(json_remove(coalesce(progress_json,'{}'), '$.owner_stop'),
                         '$._legacy_copy_incomplete',CASE WHEN ?2 THEN json('true') ELSE json('false') END),
                     step_states_json=?3
                 WHERE switch_id=?1",
                params![id, incomplete, serde_json::to_string(&steps).map_err(json_error)?],
            )? == 1)
        })
    }

    /// Insert and acknowledge the completion notice in the same store write.
    pub fn send_legacy_copy_incomplete_notice(
        &self,
        id: &str,
        content: UserNoticeContent,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.write_app_switch(now, |tx| {
            let Some(row) = load_app(tx, id)? else {
                return Ok(false);
            };
            if row.state != SwitchState::Done
                || !row
                    .app
                    .as_ref()
                    .is_some_and(|app| app.legacy_copy_incomplete && !app.done_notice_sent)
            {
                return Ok(false);
            }
            send_system_notice_content_conn(
                tx,
                Some(&row.source.agent_id),
                &format!("{id}:legacy-copy:done"),
                || content,
                || now,
            )?;
            Ok(tx.execute(
                "UPDATE runner_head_harness_switch SET done_notice_sent=1 WHERE switch_id=?1",
                [id],
            )? == 1)
        })
    }
}
