use crate::{AlfonsoCoreStore, CoreStoreError};
use rusqlite::{params, OptionalExtension, Transaction};

const MAX_TERMINAL_PAUSE_REPAIR: usize = 128;

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConsultPause {
    pub pause_id: String,
    pub consult_id: String,
    pub paused_by: String,
    pub paused_at: i64,
    pub reason: String,
    pub parent_pause_id: Option<String>,
    pub resume_requested_at: Option<i64>,
    pub resumed_at: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConsultPauseAttempt {
    pub attempt_id: String,
    pub stop_run_id: Option<String>,
    pub stop_state: String,
}

pub struct PartitionPauseChild {
    pub consult_id: String,
    pub caller_session: Option<String>,
    pub open_pause_id: Option<String>,
}

// Prefer an open pause (resumed_at is null); otherwise use the latest row.
// The caller uses parent_pause_id to recognize a child already released
// from the parent pause being processed.
const LATEST_CHILD_PAUSE: &str = "SELECT rowid FROM consult_pause
    WHERE consult_id=child.consult_id ORDER BY (resumed_at IS NULL) DESC,rowid DESC LIMIT 1";

pub(crate) fn row_pause(row: &rusqlite::Row<'_>) -> rusqlite::Result<ConsultPause> {
    Ok(ConsultPause {
        pause_id: row.get(0)?,
        consult_id: row.get(1)?,
        paused_by: row.get(2)?,
        paused_at: row.get(3)?,
        reason: row.get(4)?,
        resume_requested_at: row.get(5)?,
        resumed_at: row.get(6)?,
        parent_pause_id: row.get(7)?,
    })
}

pub(crate) fn close_terminal_consult_pauses_tx(
    tx: &Transaction<'_>,
    id: &str,
    now: i64,
) -> rusqlite::Result<usize> {
    // An inherited worker hold names its consult pause episode in the reason.
    // Match that episode, not the worker's owner or current work item, so an
    // independent hold is not released and a detached worker is not missed.
    // The end event also clears the worker's saved slot-release and resume markers.
    tx.prepare_cached(
        "INSERT INTO manager_task_pause_event(background_task_id,kind,head,reason,created_at)
         SELECT p.background_task_id,'settled',p.paused_by,p.reason,MAX(p.paused_at,?2)
         FROM consult_pause c
         CROSS JOIN manager_task_pause p INDEXED BY manager_task_pause_active_idx
           ON p.reason='Paused with its campaign ('||c.pause_id||')'
         WHERE c.consult_id=?1 AND p.resumed_at IS NULL",
    )?
    .execute(params![id, now])?;
    tx.prepare_cached(
        "UPDATE consult_pause SET resumed_at=MAX(paused_at,?2) WHERE consult_id=?1 AND resumed_at IS NULL",
    )?
    .execute(params![id, now])
}

impl AlfonsoCoreStore {
    /// Save a stop target without overwriting a new runner receipt or a continued
    /// turn. The caller selected the send from the expected attempt record.
    pub fn checkpoint_consult_send_stop(
        &self,
        expected: &prefrontal_core::consult::LlmAttemptRecord,
        send_id: &str,
        target: &serde_json::Value,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|conn| {
            Ok(conn.execute(
                "UPDATE llm_attempt
                 SET registry_context_json=json_set(COALESCE(registry_context_json,'{}'),
                     '$.sendStop',json_object('sendId',?5,'target',json(?6)))
                 WHERE attempt_id=?1 AND state=?2 AND send_id=?3 AND registry_context_json IS ?4",
                params![
                    expected.attempt_id,
                    expected.state.token(),
                    expected.send_id,
                    expected.registry_context_json,
                    send_id,
                    target.to_string()
                ],
            )? == 1)
        })
    }

    pub fn consult_campaign_workers(&self, id: &str) -> Result<Vec<String>, CoreStoreError> {
        self.with_read(|conn| conn.prepare("SELECT DISTINCT t.background_task_id FROM work_items w
            JOIN work_item_executions x ON x.work_item_id=w.id
            JOIN manager_task t ON t.background_task_id=x.background_task_id
            WHERE w.campaign_id=?1 AND w.status NOT IN ('done','cancelled') AND x.terminal_state IS NULL
              AND t.finalized_at IS NULL AND COALESCE(t.task_state,t.status_snapshot) IN ('pending','starting','running','completed')
            ORDER BY t.background_task_id")?.query_map([id],|row|row.get(0))?.collect())
    }
    pub fn consult_pause(&self, id: &str) -> Result<Option<ConsultPause>, CoreStoreError> {
        self.with_read(|conn| conn.query_row(
            "SELECT pause_id,consult_id,paused_by,paused_at,reason,resume_requested_at,resumed_at,parent_pause_id
             FROM consult_pause WHERE consult_id=?1 ORDER BY (resumed_at IS NULL) DESC,rowid DESC LIMIT 1",
            [id], row_pause).optional())
    }

    pub fn is_consult_paused(&self, id: &str) -> Result<bool, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM consult_pause WHERE consult_id=?1 AND resumed_at IS NULL)",
            [id], |row| row.get(0))
        })
    }

    /// Which of these queued launches wait for the end of their campaign's pause.
    pub fn launches_held_by_campaign(
        &self,
        task_ids: &[String],
    ) -> Result<std::collections::HashSet<String>, CoreStoreError> {
        let task_ids = serde_json::to_string(task_ids)
            .map_err(|error| CoreStoreError::new(error.to_string()))?;
        self.with_read(|conn| {
            conn.prepare_cached(
                "SELECT task.value FROM json_each(?1) task
                 WHERE EXISTS(SELECT 1 FROM consult_pause p WHERE p.resumed_at IS NULL
                   AND p.consult_id=(SELECT w.campaign_id FROM work_items w
                     WHERE w.id=(SELECT x.work_item_id FROM work_item_executions x
                       WHERE x.background_task_id=task.value AND x.adoption_state IS NULL
                       ORDER BY x.created_at,x.id LIMIT 1)))",
            )?
            .query_map([task_ids], |row| row.get(0))?
            .collect()
        })
    }

    pub fn open_consult_pauses(&self) -> Result<Vec<ConsultPause>, CoreStoreError> {
        self.with_read(|conn| conn.prepare(
            "SELECT p.pause_id,p.consult_id,p.paused_by,p.paused_at,p.reason,p.resume_requested_at,p.resumed_at,p.parent_pause_id
             FROM consult_pause p JOIN consult c ON c.consult_id=p.consult_id
             WHERE p.resumed_at IS NULL AND c.phase NOT IN ('done','failed','superseded')")?
            .query_map([], row_pause)?.collect())
    }

    /// Only load live holds that have work to do. Open child holds with
    /// unresolved stops are already candidates in their own right.
    pub fn consult_pause_recovery_candidates(&self) -> Result<Vec<ConsultPause>, CoreStoreError> {
        self.with_read(|conn| conn.prepare_cached(&format!(
            "SELECT p.pause_id,p.consult_id,p.paused_by,p.paused_at,p.reason,p.resume_requested_at,p.resumed_at,p.parent_pause_id
             FROM consult_pause p JOIN consult c ON c.consult_id=p.consult_id
             WHERE p.resumed_at IS NULL AND c.phase NOT IN ('done','failed','superseded')
               AND (p.resume_requested_at IS NOT NULL OR c.consult_kind='spec'
                    OR EXISTS (SELECT 1 FROM consult_pause_attempt a WHERE a.pause_id=p.pause_id AND a.stop_state='stopping')
                    OR (c.consult_role='partition_parent' AND EXISTS (
                        SELECT 1 FROM consult_partition part JOIN consult child ON child.consult_id=part.child_consult_id
                        LEFT JOIN consult_pause held ON held.rowid=({LATEST_CHILD_PAUSE})
                        WHERE part.parent_consult_id=c.consult_id AND child.phase NOT IN ('done','failed','superseded')
                          AND (held.pause_id IS NULL OR (held.resumed_at IS NOT NULL AND held.parent_pause_id IS NOT p.pause_id))
                    )))
             ORDER BY c.consult_role='partition_child'",
        ))?.query_map([], row_pause)?.collect())
    }

    /// Read only the live children that need an inherited stop or resume.
    pub fn partition_pause_children(
        &self,
        pause: &ConsultPause,
        resuming: bool,
    ) -> Result<Vec<PartitionPauseChild>, CoreStoreError> {
        let filter = if resuming {
            "held.parent_pause_id=?2 AND held.resumed_at IS NULL"
        } else {
            "held.pause_id IS NULL OR (held.resumed_at IS NOT NULL AND held.parent_pause_id IS NOT ?2)
             OR (held.resumed_at IS NULL AND EXISTS (
                 SELECT 1 FROM consult_pause_attempt a WHERE a.pause_id=held.pause_id AND a.stop_state='stopping'))"
        };
        self.with_read(|conn| {
            conn.prepare_cached(&format!(
                "SELECT child.consult_id,child.caller_session,
                        CASE WHEN held.resumed_at IS NULL THEN held.pause_id END
                 FROM consult_partition part
             JOIN consult child ON child.consult_id=part.child_consult_id
             LEFT JOIN consult_pause held ON held.rowid=({LATEST_CHILD_PAUSE})
             WHERE part.parent_consult_id=?1 AND child.phase NOT IN ('done','failed','superseded')
               AND ({filter}) ORDER BY part.partition_id,part.generation",
            ))?
            .query_map(params![pause.consult_id, pause.pause_id], |row| {
                Ok(PartitionPauseChild {
                    consult_id: row.get(0)?,
                    caller_session: row.get(1)?,
                    open_pause_id: row.get(2)?,
                })
            })?
            .collect()
        })
    }

    /// Capture the hold and its prepared, sent, or canceling attempts together.
    /// A prepared send with a journal may already have reached Broca, so only
    /// an unjournaled one is held without first checking whether it was delivered.
    pub fn record_consult_pause(
        &self,
        id: &str,
        pause_id: &str,
        by: &str,
        reason: &str,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.record_consult_pause_with_parent(id, pause_id, by, reason, now, None)
    }

    pub fn record_consult_pause_with_parent(
        &self,
        id: &str,
        pause_id: &str,
        by: &str,
        reason: &str,
        now: i64,
        parent: Option<&str>,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let changed = tx.execute(
                "INSERT INTO consult_pause(pause_id,consult_id,paused_by,paused_at,reason,parent_pause_id)
                 SELECT ?2,?1,?3,?4,?5,?6 FROM consult c WHERE c.consult_id=?1
                   AND c.consult_kind IN ('verdict','spec') AND c.phase NOT IN ('done','failed','superseded')
                   AND NOT EXISTS(SELECT 1 FROM consult_pause p WHERE p.consult_id=?1 AND p.resumed_at IS NULL)",
                 params![id,pause_id,by,now,reason,parent])?;
            if changed > 0 {
                tx.execute(
                    "INSERT INTO consult_pause_attempt(pause_id,attempt_id,stop_state)
                     SELECT ?2,attempt_id,CASE WHEN state='prepared' AND json_type(registry_context_json,'$.brocaSend') IS NULL
                       THEN 'held' ELSE 'stopping' END FROM llm_attempt
                     WHERE consult_id=?1 AND state IN ('prepared','sent','canceling')",
                    params![id,pause_id])?;
            }
            tx.commit()?;
            Ok(changed > 0)
        })
    }

    pub fn consult_pause_attempts(
        &self,
        pause: &str,
    ) -> Result<Vec<ConsultPauseAttempt>, CoreStoreError> {
        self.read_consult_pause_attempts(pause, false)
    }

    pub fn stopping_consult_pause_attempts(
        &self,
        pause: &str,
    ) -> Result<Vec<ConsultPauseAttempt>, CoreStoreError> {
        self.read_consult_pause_attempts(pause, true)
    }

    fn read_consult_pause_attempts(
        &self,
        pause: &str,
        stopping: bool,
    ) -> Result<Vec<ConsultPauseAttempt>, CoreStoreError> {
        self.with_read(|conn| {
            conn.prepare_cached(
                "SELECT attempt_id,stop_run_id,stop_state FROM consult_pause_attempt
             WHERE pause_id=?1 AND (NOT ?2 OR stop_state='stopping') ORDER BY attempt_id",
            )?
            .query_map(params![pause, stopping], |row| {
                Ok(ConsultPauseAttempt {
                    attempt_id: row.get(0)?,
                    stop_run_id: row.get(1)?,
                    stop_state: row.get(2)?,
                })
            })?
            .collect()
        })
    }

    pub fn record_consult_pause_stop(
        &self,
        pause: &str,
        attempt: &str,
        run: Option<&str>,
        state: &str,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let changed = tx.execute(
                "UPDATE consult_pause_attempt SET stop_run_id=COALESCE(?3,stop_run_id),stop_state=?4
                 WHERE pause_id=?1 AND attempt_id=?2
                   AND (stop_run_id IS NOT COALESCE(?3,stop_run_id) OR stop_state IS NOT ?4)",
                params![pause,attempt,run,state],
            )?;
            if changed == 1 && matches!(state, "stopped" | "retracted") {
                crate::attribution::jobs::owner_stop(
                    &tx,
                    crate::attribution::JobKind::Seat,
                    attempt,
                    crate::now_ms(),
                )?;
            }
            tx.commit()
        })
    }

    pub fn request_consult_resume(&self, pause: &str, now: i64) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| conn.execute("UPDATE consult_pause SET resume_requested_at=?2 WHERE pause_id=?1 AND resumed_at IS NULL AND resume_requested_at IS NULL",params![pause,now]).map(|_| ()))
    }

    pub fn set_consult_pause_parent(
        &self,
        pause: &str,
        parent: Option<&str>,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| conn.execute("UPDATE consult_pause SET parent_pause_id=?2 WHERE pause_id=?1 AND resumed_at IS NULL AND parent_pause_id IS NOT ?2",params![pause,parent]).map(|_| ()))
    }

    pub fn own_inherited_consult_pause(
        &self,
        pause: &str,
        by: &str,
        reason: &str,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            conn.execute(
                "UPDATE consult_pause SET parent_pause_id=NULL,paused_by=?2,reason=?3
            WHERE pause_id=?1 AND resumed_at IS NULL AND parent_pause_id IS NOT NULL",
                params![pause, by, reason],
            )
            .map(|_| ())
        })
    }

    /// Publish all continuation requests and the shifted clocks in one commit.
    /// Recovery cannot see an unpaused attempt without its saved same-session turn.
    /// Our own waits go on for what was left of them. A time that a provider gave went on
    /// while the consult was paused, so it stays, and one that has passed is due at once.
    pub fn complete_consult_resume(
        &self,
        pause: &str,
        markers: &[(String, String)],
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let held: Option<(String,i64)> = tx.query_row(
                "SELECT consult_id,MAX(0,?2-paused_at) FROM consult_pause WHERE pause_id=?1 AND resumed_at IS NULL",
                params![pause,now],|row| Ok((row.get(0)?,row.get(1)?))).optional()?;
            let Some((id,elapsed)) = held else { return Ok(false) };
            let pending: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM consult_pause_attempt WHERE pause_id=?1 AND stop_state='stopping')",[pause],|row|row.get(0))?;
            if pending { return Ok(false) }
            for (attempt,marker) in markers {
                tx.execute("UPDATE llm_attempt SET registry_context_json=json_set(COALESCE(registry_context_json,'{}'),'$.pauseResume',json(?2)),state='sent',probe_attempts=0
                  ,cancel_requested_at=NULL,cancel_grace_at=NULL
                  WHERE attempt_id=?1 AND state IN ('prepared','sent','canceling')",params![attempt,marker])?;
            }
            // The question about a provider's limit names the time its retry waits for.
            let walls: Vec<i64> = tx.prepare(
                "SELECT CASE WHEN json_valid(silence_policy_json) THEN json_extract(silence_policy_json,'$.waitUntil') END
                 FROM ask_requests WHERE asker_session_id=?1 AND request_id GLOB 'owner-loop-wall-*'")?
                .query_map([&id],|row|row.get::<_,Option<i64>>(0))?
                .filter_map(Result::transpose).collect::<rusqlite::Result<_>>()?;
            let waits: Vec<(String,Option<String>,Option<String>,i64)> = tx.prepare(
                "SELECT attempt_id,error_json,registry_context_json,next_action_at FROM llm_attempt WHERE consult_id=?1 AND state IN ('prepared','sent','canceling')")?
                .query_map([&id],|row| Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?)))?.collect::<rusqlite::Result<_>>()?;
            for (attempt,error,context,next) in waits {
                let provider = if walls.contains(&next) { Some(next) } else { routing_wait_provider_time(error.as_deref(),next) };
                tx.execute("UPDATE llm_attempt SET error_json=?2,registry_context_json=?3,next_action_at=?4 WHERE attempt_id=?1",
                    params![attempt,shift_routing_clock(error,elapsed),shift_routing_clock(context,elapsed),resumed_time(next,elapsed,provider)])?;
            }
            let (routing,retry): (Option<String>,Option<i64>) = tx.query_row("SELECT routing_wait_json,routing_retry_at FROM consult WHERE consult_id=?1",[&id],|row|Ok((row.get(0)?,row.get(1)?)))?;
            let retry = retry.map(|at| resumed_time(at,elapsed,routing_wait_provider_time(routing.as_deref(),at)));
            tx.execute("UPDATE consult SET routing_wait_json=?2 WHERE consult_id=?1",params![id,shift_routing_clock(routing,elapsed)])?;
            tx.execute("UPDATE llm_attempt SET cancel_requested_at=cancel_requested_at+?2,cancel_grace_at=cancel_grace_at+?2
                 WHERE consult_id=?1 AND state IN ('prepared','sent','canceling')",params![id,elapsed])?;
            tx.execute("UPDATE consult SET updated_at=?2,routing_retry_at=?3 WHERE consult_id=?1",params![id,now,retry])?;
            tx.execute("UPDATE campaign SET updated_at=?2 WHERE campaign_id=?1",params![id,now])?;
            tx.execute("DELETE FROM consult_stall_notice WHERE consult_id=?1",[&id])?;
            tx.execute("UPDATE consult_pause SET resumed_at=?2 WHERE pause_id=?1",params![pause,now])?;
            tx.commit_input()?;
            Ok(true)
        })
    }

    /// Repair a batch of holds left open by older terminal writers, including
    /// campaigns that are too recent or ineligible for deletion by retention.
    pub fn repair_terminal_consult_pauses(&self, limit: usize) -> Result<usize, CoreStoreError> {
        let candidates: Vec<String> = self.with_read(|conn| {
            conn.prepare_cached(
                "SELECT p.consult_id FROM consult_pause p INDEXED BY consult_pause_open
                 CROSS JOIN consult c ON c.consult_id=p.consult_id
                 WHERE p.resumed_at IS NULL AND c.phase IN ('done','failed','superseded')
                 ORDER BY p.consult_id LIMIT +?1",
            )?
            .query_map([limit.min(MAX_TERMINAL_PAUSE_REPAIR) as i64], |row| {
                row.get(0)
            })?
            .collect()
        })?;
        let mut closed = 0;
        for id in candidates {
            closed +=
                self.with_conn(|conn| {
                    let tx = crate::board_generations::transaction(conn)?;
                    let ended_at: Option<i64> = tx.query_row(
                    "SELECT c.updated_at FROM consult c JOIN consult_pause p USING (consult_id)
                     WHERE c.consult_id=?1 AND c.phase IN ('done','failed','superseded')
                       AND p.resumed_at IS NULL",
                    [&id], |row| row.get(0),
                ).optional()?;
                    let Some(ended_at) = ended_at else {
                        return Ok(0);
                    };
                    let closed = close_terminal_consult_pauses_tx(&tx, &id, ended_at)?;
                    tx.commit_input()?;
                    Ok(closed)
                })?;
        }
        Ok(closed)
    }
}

/// When something that waited for `at` is due after a pause. `provider` is a time from
/// outside that ends the wait no matter how long the pause was.
fn resumed_time(at: i64, elapsed: i64, provider: Option<i64>) -> i64 {
    let shifted = at.saturating_add(elapsed);
    provider.map_or(shifted, |provider| shifted.min(provider))
}

/// The time given by a provider, or by routing on its behalf, that the wait until `at`
/// counts towards. None when `at` only comes from our own backoff.
fn provider_time(wait: &serde_json::Value, at: i64) -> Option<i64> {
    let reset = wait["provider_resets_at_ms"].as_i64();
    [
        reset,
        wait["reading_resets_at_ms"].as_i64(),
        wait["review_hold"]["routing_expected_at_ms"].as_i64(),
    ]
    .into_iter()
    .flatten()
    .filter(|given| *given >= at)
    .min()
    .or_else(|| {
        // The retry of a pinned model adds a short margin to the reset it was given.
        (reset.is_some() && wait["pinned_route"]["resets_at_ms"].as_i64() == reset).then_some(at)
    })
}

fn routing_wait_provider_time(raw: Option<&str>, at: i64) -> Option<i64> {
    let value: serde_json::Value = serde_json::from_str(raw?).ok()?;
    provider_time(&value["routingWait"], at)
}

fn shift_routing_clock(raw: Option<String>, elapsed: i64) -> Option<String> {
    let Some(mut value) = raw
        .as_deref()
        .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok())
    else {
        return raw;
    };
    let mut changed = false;
    for key in ["routingWait", "routingWaitBudget"] {
        if let Some(at) = value[key]["retry_at"].as_i64() {
            let provider = provider_time(&value[key], at);
            value[key]["retry_at"] = resumed_time(at, elapsed, provider).into();
            changed = true;
        }
        if let Some(at) = value[key]["deadline"].as_i64() {
            value[key]["deadline"] = at.saturating_add(elapsed).into();
            changed = true;
        }
    }
    if changed {
        Some(value.to_string())
    } else {
        raw
    }
}

#[cfg(test)]
mod terminal_pause_tests {
    use crate::work_graph_fixtures::spec_test::{SeedSpecCampaign, SpecCampaignFixture};
    use crate::AlfonsoCoreStore;
    use prefrontal_core::campaign::{CampaignPhase, CampaignStore, MutationOutcome};
    use prefrontal_core::manager::{ManagerTaskStore, RecordTaskInput};
    use rusqlite::params;

    fn fixture(id: &str) -> SpecCampaignFixture {
        SpecCampaignFixture {
            campaign_id: id.into(),
            caller_kind: "primary".into(),
            caller_session: Some("ses_owner".into()),
            caller_directory: "/tmp/project".into(),
            prompt_json: "{}".into(),
            resolved_scope_json: "{}".into(),
            roster_json: "[]".into(),
            selection_mode: "roster".into(),
            effective_config_json: None,
            available_models_json: "[]".into(),
            exclude_route_keys_json: "[]".into(),
            subscription_keys_json: "[]".into(),
            caller_provider_id: "provider".into(),
            panel_context: None,
            caller_harness: None,
            caller_identity: None,
        }
    }

    fn store(name: &str) -> (crate::ScratchDir, AlfonsoCoreStore) {
        let scratch = crate::ScratchDir::new(name);
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            name,
            scratch.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        (scratch, store)
    }

    /// Put the seeded consult and campaign in the same phase and epoch.
    fn place(store: &AlfonsoCoreStore, id: &str, phase: &str, holding: Option<&str>) {
        store
            .with_board_write_for_test(|c| {
                c.execute(
                    "UPDATE consult SET phase=?2,phase_epoch=3,round=1 WHERE consult_id=?1",
                    params![id, phase],
                )?;
                c.execute(
                    "UPDATE campaign SET phase=?2,phase_epoch=3,round_cursor=1,holding_reason=?3 WHERE campaign_id=?1",
                    params![id, phase, holding],
                )?;
                Ok(())
            })
            .unwrap();
    }

    fn seed_worker(store: &AlfonsoCoreStore, campaign_id: &str, id: &str) {
        store
            .record_task(
                &RecordTaskInput {
                    background_task_id: id.into(),
                    parent_session_id: Some("ses_owner".into()),
                    task_state: Some("running".into()),
                    status_snapshot: "running".into(),
                    ..Default::default()
                },
                1_500,
            )
            .unwrap();
        store.with_board_write_for_test(|c| {
            c.execute(
                "INSERT INTO work_items(id,type,title,status,created_by,created_at,updated_at,campaign_id)
                 VALUES(?1,'task','Campaign slice','in_progress','ses_owner',1500,1500,?2)",
                params![format!("wi_{id}"), campaign_id],
            )?;
            c.execute(
                "INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at)
                 VALUES(?1,?2,?3,1500)",
                params![format!("wex_{id}"),format!("wi_{id}"),id],
            )?;
            Ok(())
        }).unwrap();
    }

    #[test]
    fn cancel_spec_closes_the_campaign_pause_and_only_its_inherited_worker_pauses() {
        let (_scratch, store) = store("r17-cancel-paused-spec");
        let id = "ct_r17_paused_cancel";
        store.seed_spec_campaign(&fixture(id), 1_000).unwrap();
        place(&store, id, "dispatch", None);
        assert!(store
            .record_consult_pause(id, "pause-r17-a", "ses_owner", "Paused by its owner", 2_000)
            .unwrap());
        assert!(store.is_consult_paused(id).unwrap());
        seed_worker(&store, id, "bg_inherited");
        seed_worker(&store, id, "bg_independent");
        assert!(store
            .record_campaign_task_pause(
                "bg_inherited",
                "ses_owner",
                "Paused with its campaign (pause-r17-a)",
                None,
                2_100,
                id
            )
            .unwrap());
        assert!(store
            .record_task_pause(
                "bg_independent",
                "ses_owner",
                "Paused by its owner",
                None,
                2_100
            )
            .unwrap());
        assert_eq!(
            CampaignStore::cancel_spec(
                &store,
                id,
                CampaignPhase::Dispatch,
                3,
                "dispatch_graph_terminal",
                3_000
            )
            .unwrap(),
            MutationOutcome::Applied
        );
        assert_eq!(phase(&store, id), "failed", "the cancel applied");
        assert!(
            !store.is_consult_paused(id).unwrap(),
            "a failed campaign still reads as paused: its pause row was never closed"
        );
        assert_eq!(
            store.consult_pause(id).unwrap().unwrap().resumed_at,
            Some(3_000)
        );
        assert_eq!(
            store
                .get_task_pause("bg_inherited")
                .unwrap()
                .unwrap()
                .resumed_at,
            Some(3_000)
        );
        assert!(store.is_task_paused("bg_independent").unwrap());
    }

    #[test]
    fn superseding_a_paused_parked_campaign_closes_its_pause() {
        let (_scratch, store) = store("r17-supersede-paused-spec");
        let source = "ct_r17_paused_source";
        let successor = "ct_r17_successor";
        store.seed_spec_campaign(&fixture(source), 1_000).unwrap();
        store
            .seed_spec_campaign(&fixture(successor), 1_500)
            .unwrap();
        place(&store, source, "fanout", Some("escalation_parked"));
        assert!(store
            .record_consult_pause(
                source,
                "pause-r17-b",
                "ses_owner",
                "Paused by its owner",
                2_000
            )
            .unwrap());
        assert!(store
            .supersede_parked_spec_campaign(source, successor, None, 3_000)
            .unwrap());
        assert_eq!(
            phase(&store, source),
            "superseded",
            "the supersession applied"
        );
        assert!(
            !store.is_consult_paused(source).unwrap(),
            "a superseded campaign still reads as paused: its pause row was never closed"
        );
    }

    #[test]
    fn repair_closes_a_bounded_batch_of_legacy_terminal_pauses_without_touching_live_consults() {
        let (_scratch, store) = store("terminal-consult-pause-repair");
        for id in ["ct_failed", "ct_live", "ct_superseded"] {
            store.seed_spec_campaign(&fixture(id), 1_000).unwrap();
            place(&store, id, "dispatch", None);
            assert!(store
                .record_consult_pause(id, id, "ses_owner", "Paused by its owner", 2_000)
                .unwrap());
        }
        seed_worker(&store, "ct_failed", "bg_legacy");
        assert!(store
            .record_campaign_task_pause(
                "bg_legacy",
                "ses_owner",
                "Paused with its campaign (ct_failed)",
                None,
                2_100,
                "ct_failed"
            )
            .unwrap());
        // Emulate terminal writes from before terminalization closed pauses.
        for (id, phase) in [("ct_failed", "failed"), ("ct_superseded", "superseded")] {
            place(&store, id, phase, None);
            store
                .with_board_write_for_test(|c| {
                    c.execute(
                        "UPDATE consult SET updated_at=3000 WHERE consult_id=?1",
                        [id],
                    )
                })
                .unwrap();
        }

        assert_eq!(store.repair_terminal_consult_pauses(1).unwrap(), 1);
        assert_eq!(
            store
                .consult_pause("ct_failed")
                .unwrap()
                .unwrap()
                .resumed_at,
            Some(3_000)
        );
        assert!(!store.is_task_paused("bg_legacy").unwrap());
        assert!(store.is_consult_paused("ct_superseded").unwrap());
        assert_eq!(store.repair_terminal_consult_pauses(1).unwrap(), 1);
        assert!(!store.is_consult_paused("ct_superseded").unwrap());
        assert_eq!(store.repair_terminal_consult_pauses(1).unwrap(), 0);
        assert!(store.is_consult_paused("ct_live").unwrap());
    }

    #[test]
    fn a_late_inherited_worker_pause_cannot_outlive_its_campaign() {
        let (_scratch, store) = store("terminal-campaign-late-worker-pause");
        let id = "ct_paused";
        let worker = "bg_late";
        store.seed_spec_campaign(&fixture(id), 1_000).unwrap();
        place(&store, id, "dispatch", None);
        seed_worker(&store, id, worker);
        assert!(store
            .record_consult_pause(id, "pause-late", "ses_owner", "Waiting", 2_000)
            .unwrap());
        assert_eq!(
            store
                .cancel_spec(
                    id,
                    CampaignPhase::Dispatch,
                    3,
                    "dispatch_graph_terminal",
                    3_000
                )
                .unwrap(),
            MutationOutcome::Applied
        );

        let reason = "Waiting for review";
        assert!(!store
            .record_campaign_task_pause(worker, "ses_owner", reason, None, 3_001, id)
            .unwrap());
        assert!(store.get_task_pause(worker).unwrap().is_none());
        assert!(store
            .record_task_pause(worker, "ses_owner", reason, None, 3_002)
            .unwrap());
        assert!(store.is_task_paused(worker).unwrap());
    }

    fn phase(store: &AlfonsoCoreStore, id: &str) -> String {
        store
            .with_read(|c| {
                c.query_row("SELECT phase FROM consult WHERE consult_id=?1", [id], |r| {
                    r.get(0)
                })
            })
            .unwrap()
    }
}
