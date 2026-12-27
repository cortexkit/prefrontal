use crate::runner_session_release::{insert_placed_release_intent, reason};
use crate::{AlfonsoCoreStore, CoreStoreError};
use prefrontal_core::manager::substrate::WorkerPlacement;
use rusqlite::params;

impl AlfonsoCoreStore {
    /// Reconcile both old and newly abandoned moves before reading due releases.
    /// The switch journal proves publication and preserves the source route even
    /// if retirement removed the residence or ended the destination instead.
    pub fn enqueue_abandoned_switch_source_releases(&self, now: i64) -> Result<(), CoreStoreError> {
        // A switch before the point of no return still needs a normal abort to thaw its source.
        // Upgrade an old retirement intent to use the published-source path,
        // but never reset its backoff on subsequent passes or undo a success.
        let retired = super::retired_switch_agent(self.is_agent_identity_cut());
        let abandoned = format!(
            "s.origin='app' AND s.point_of_no_return_at_ms IS NOT NULL
               AND json_extract(s.abort_detail_json,'$.reason') IS NOT 'computer_replaced'
               AND json_type(s.call_replies_json,'$.translate.Accepted')='object'
               AND COALESCE(json_extract(s.call_replies_json,'$.release_source'),'')
                   NOT IN ('Pending','Deleted','Absent')
               AND (s.phase='aborted' OR (s.phase='open' AND {retired}))
               AND json_extract(s.source_binding_json,'$.project_root')<>''
               AND json_extract(s.source_binding_json,'$.native_session')<>''"
        );
        // Nearly every pass finds nothing new. Take the writer only for work.
        let new_work = self.with_read(|conn| {
            conn.prepare_cached(&format!(
                "SELECT EXISTS(SELECT 1 FROM runner_head_harness_switch AS s
                 LEFT JOIN runner_session_release AS r
                   ON r.project_root=json_extract(s.source_binding_json,'$.project_root')
                  AND r.session_id=json_extract(s.source_binding_json,'$.native_session')
                  AND r.run_id=''
                 WHERE {abandoned} AND (r.session_id IS NULL OR (r.reason<>?1
                   AND COALESCE(r.outcome,'') NOT IN ('pending','deleted','absent'))))"
            ))?
            .query_row([reason::SWITCH_SOURCE], |row| row.get::<_, bool>(0))
        })?;
        if !new_work {
            return Ok(());
        }
        self.with_conn(|conn| {
            conn.prepare_cached(&format!(
                "INSERT INTO runner_session_release
                    (project_root,session_id,runner,harness,reason,requested_at_ms,next_attempt_at_ms)
                 SELECT json_extract(s.source_binding_json,'$.project_root'),
                        json_extract(s.source_binding_json,'$.native_session'),
                        json_extract(s.source_binding_json,'$.runner_module'),
                        json_extract(s.source_binding_json,'$.harness'),?2,?1,?1
                 FROM runner_head_harness_switch AS s
                 WHERE {abandoned}
                 ON CONFLICT(project_root, session_id, run_id) DO UPDATE SET
                    runner=excluded.runner, harness=excluded.harness, reason=excluded.reason,
                    requested_at_ms=excluded.requested_at_ms, next_attempt_at_ms=excluded.next_attempt_at_ms,
                    attempts=0, last_error=NULL, finished_at_ms=NULL, outcome=NULL,
                    acknowledged_cancel_run_id=NULL
                 WHERE runner_session_release.reason<>excluded.reason
                   AND COALESCE(runner_session_release.outcome,'') NOT IN ('pending','deleted','absent')",
            ))?
            .execute(params![now, reason::SWITCH_SOURCE])?;
            Ok(())
        })
    }

    /// Hand the unused new chat of a switch that is being undone to the release of
    /// closed sessions, and count its deletion as answered.
    pub fn leave_app_runner_head_switch_destination(
        &self,
        id: &str,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.write_app_switch(now, |tx| {
            let Some(destination) = super::load_app(tx, id)?.and_then(|row| row.destination) else {
                return Ok(false);
            };
            let changed = tx.execute(
                "UPDATE runner_head_harness_switch
                 SET call_replies_json=json_set(call_replies_json,'$.release_destination',json('\"Left\"'))
                 WHERE switch_id=?1 AND origin='app' AND phase='open' AND abort_code IS NOT NULL
                    AND (point_of_no_return_at_ms IS NULL OR json_extract(abort_detail_json,'$.reason')='computer_replaced')",
                [id],
            )?;
            if changed == 1 {
                insert_placed_release_intent(
                    tx,
                    &destination.project_root,
                    &destination.native_session,
                    reason::UNUSED_DESTINATION,
                    now,
                    &WorkerPlacement::new(&destination.runner_module, Some(&destination.harness)),
                )?;
            }
            Ok(changed == 1)
        })
    }

    /// An abandoned switch can still name the original residence until the
    /// agent retires. Do not release a chat that has since become live elsewhere.
    pub fn switch_source_release_session_reused(
        &self,
        harness: &str,
        session: &str,
    ) -> Result<bool, CoreStoreError> {
        self.with_read(|conn| {
            conn.prepare_cached(
                "SELECT EXISTS(SELECT 1 FROM agent AS a WHERE a.terminal_reason IS NULL
                   AND a.residence_harness=?1 AND json_extract(a.residence_address_json,'$.session')=?2
                   AND NOT EXISTS (SELECT 1 FROM runner_head_harness_switch AS s
                       WHERE s.agent_id=a.agent_id AND s.origin='app' AND s.phase='aborted'
                          AND json_extract(s.abort_detail_json,'$.reason') IS NOT 'computer_replaced'
                         AND s.point_of_no_return_at_ms IS NOT NULL AND s.source_epoch=a.residence_epoch
                         AND json_extract(s.source_binding_json,'$.harness')=?1
                         AND json_extract(s.source_binding_json,'$.native_session')=?2))",
            )?
            .query_row(params![harness, session], |row| row.get(0))
        })
    }
}
