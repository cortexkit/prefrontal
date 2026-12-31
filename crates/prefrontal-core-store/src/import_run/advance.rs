use std::collections::HashSet;

use rusqlite::TransactionBehavior;

use super::*;
use crate::runner_head_typed::PreparedPlan;

struct RecordPlan {
    binding: RunnerHeadBinding,
    prepared: PreparedPlan,
    model_json: String,
    catalog_guard: Option<crate::catalog_plan::Guard>,
}

fn has_reply(row: &ImportRow, call: &str) -> bool {
    row.calls.get(call).is_some_and(|call| call.reply.is_some())
}

/// Writes the live binding and typed plan journal in the caller's row transaction,
/// and points the head's residence at the binding's session in the same commit.
/// Never overwrites an unrelated live binding; only this row's unadopted plan can
/// be replaced, when retrying a stale plan for the same runner session.
fn record_plan_tx(
    store: &AlfonsoCoreStore,
    tx: &rusqlite::Transaction<'_>,
    row: &ImportRow,
    plan: &RecordPlan,
    projection: u64,
    now_ms: i64,
) -> rusqlite::Result<Result<bool, ImportRefusal>> {
    let b = &plan.binding;
    if scope::staged_address(row) != Some((b.harness.as_str(), b.native_session.as_str()))
        && !row.record_committed
    {
        return Err(rusqlite::Error::InvalidQuery);
    }
    let can_record: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM agent WHERE agent_id=?1 AND terminal_reason IS NULL AND residence_state='live')
          AND NOT EXISTS(SELECT 1 FROM runner_head_binding WHERE agent_id=?1 AND NOT (
              plan_identity IS ?2 AND runner_module=?3 AND harness=?4 AND native_session=?5 AND adopted_at_ms IS NULL))
          AND ( ?2 IS NULL OR EXISTS (SELECT 1 FROM runner_head_binding WHERE agent_id=?1))",
        params![b.agent_id, row.recorded_plan_identity, b.runner_module, b.harness, b.native_session],
        |r| r.get(0),
    )?;
    if !can_record {
        return Ok(Err(ImportRefusal {
            code: "runner_head_binding_conflict",
            detail: Value::Null,
        }));
    }
    if let Some(guard) = &plan.catalog_guard {
        if !store.check_catalog_plan(tx, &b.agent_id, guard, projection)? {
            // The persona or its choices changed since the plan was composed.
            // A retry composes it again.
            return Ok(Err(ImportRefusal {
                code: "plan_stale",
                detail: Value::Null,
            }));
        }
    }
    // The head was created with a residence that names only its folder. Apps
    // open a head's chat from its residence, not from its runner binding, so
    // name the imported session there, as runner_head.start does before it
    // adopts. A residence that moved or is mid-move refuses like a binding
    // conflict: nothing commits and the record step can be tried again.
    if store
        .name_runner_session_in_residence_tx(
            tx,
            &b.agent_id,
            &b.runner_module,
            &b.harness,
            &b.native_session,
            &b.project_root,
            true,
            now_ms,
        )?
        .is_err()
    {
        return Ok(Err(ImportRefusal {
            code: "runner_head_binding_conflict",
            detail: Value::Null,
        }));
    }
    let inbox_changed = AlfonsoCoreStore::record_runner_head_plan_tx(
        tx,
        b,
        false,
        &plan.prepared,
        &plan.model_json,
        now_ms,
    )?;
    if let Some(guard) = &plan.catalog_guard {
        crate::catalog_plan::apply(tx, &b.agent_id, 0, 0, guard, now_ms)?;
    }
    tx.execute("UPDATE runner_head_binding SET host_started_at_ms=NULL, adopted_at_ms=NULL WHERE agent_id=?1", [&b.agent_id])?;
    Ok(Ok(inbox_changed))
}

impl AlfonsoCoreStore {
    /// Compare the stored row's step and revision with `current`, then commit
    /// the changes in `next` (including call checkpoints and the next step).
    /// A mismatch commits nothing, even when two checkpoints share a step.
    ///
    /// `next` is a clone of `current` with only mutable fields changed. Save
    /// the successful `agent.create` reply together with `agent_id`. Saving an
    /// `adopt` call named `record` with a successful reply admits the composed
    /// binding and clears staging in the same commit; `record_committed` is
    /// derived by the store. A session conflict or a replaced live binding
    /// returns a refusal with no write, so the caller can record a row failure.
    /// Call the identity, history or runner module between transactions: first
    /// persist the attempted mark, then send the request, then persist its reply.
    pub fn advance_import_row(
        &self,
        current: &ImportRow,
        next: &ImportRow,
        now_ms: i64,
    ) -> Result<ImportAdvance, CoreStoreError> {
        self.advance_import_row_with_retry(current, next, now_ms, false, false)
    }

    /// Apply a retry authorized by the caller's current import policy. The
    /// stored failure flag may reflect an older policy.
    pub fn retry_import_row(
        &self,
        current: &ImportRow,
        next: &ImportRow,
        replace_model: bool,
        now_ms: i64,
    ) -> Result<ImportAdvance, CoreStoreError> {
        if current.state != ImportRowState::Failed
            || current.failure.is_none()
            || next.state != ImportRowState::Pending
            || next.failure.is_some()
        {
            return Err(CoreStoreError::new(
                "invalid import retry transition".into(),
            ));
        }
        self.advance_import_row_with_retry(current, next, now_ms, true, replace_model)
    }

    fn advance_import_row_with_retry(
        &self,
        current: &ImportRow,
        next: &ImportRow,
        now_ms: i64,
        retry_approved: bool,
        replace_model: bool,
    ) -> Result<ImportAdvance, CoreStoreError> {
        let recording = current.step == ImportStep::Adopt
            && !has_reply(current, "record")
            && has_reply(next, "record");
        let plan = if recording {
            let binding = current
                .agent_id
                .as_deref()
                .and_then(|id| next.binding.as_ref()?.runner_binding(id))
                .ok_or_else(|| {
                    CoreStoreError::new("import record needs a native session and agent".into())
                })?;
            let prepared = PreparedPlan::new(&binding.plan_identity, &binding.plan)
                .map_err(|e| CoreStoreError::new(e.to_string()))?
                .with_route_projection(
                    next.binding
                        .as_ref()
                        .and_then(|b| b.route_projection.clone()),
                );
            let model_json =
                encode_json(&binding.model).map_err(|e| CoreStoreError::new(e.to_string()))?;
            Some(RecordPlan {
                binding,
                prepared,
                model_json,
                catalog_guard: next
                    .binding
                    .as_ref()
                    .and_then(|binding| binding.catalog_guard.clone()),
            })
        } else {
            None
        };
        let reset_binding = if recording {
            next.binding.clone().map(|mut binding| {
                binding.host_started_at_ms = None;
                binding.adopted_at_ms = None;
                binding
            })
        } else {
            None
        };
        let payload = || -> rusqlite::Result<_> {
            Ok((
                next.failure.as_ref().map(encode_json).transpose()?,
                encode_json(&next.calls)?,
                reset_binding
                    .as_ref()
                    .or(next.binding.as_ref())
                    .map(encode_json)
                    .transpose()?,
            ))
        };
        let (failure_json, calls_json, binding_json) =
            payload().map_err(|e| CoreStoreError::new(e.to_string()))?;
        let converting_json = next
            .converting
            .as_ref()
            .map(encode_json)
            .transpose()
            .map_err(|e| CoreStoreError::new(e.to_string()))?;
        let mut inbox_changed = false;
        let mut released = Vec::new();
        let result = self.with_conn(|c| {
            let tx = crate::board_generations::transaction_with_behavior(c, TransactionBehavior::Immediate)?;
            let Some(stored) = load_row(&tx, &current.import_id, &current.row_id)? else {
                return Ok(ImportAdvance::Stale);
            };
            if &stored != current {
                return Ok(ImportAdvance::Stale);
            }
            if next.import_id != current.import_id || next.row_id != current.row_id || next.project_id != current.project_id
                || next.role != current.role || next.supervisor_agent_id != current.supervisor_agent_id
                || next.chat != current.chat || next.record_committed != current.record_committed
                || (current.agent_id.is_some() && next.agent_id != current.agent_id)
                || (next.agent_id.is_some() != has_reply(next, "agent.create"))
            {
                return Err(rusqlite::Error::InvalidQuery);
            }
            let retry = current.state == ImportRowState::Failed && next.state == ImportRowState::Pending
                && current.failure.as_ref().is_some_and(|f| retry_approved || f.retryable);
            let state: ImportRunState = tx.query_row("SELECT state FROM import_run WHERE import_id=?1",
                [&current.import_id], |r| r.get(0))?;
            if retry {
                // The runner can have taken the chat over without the import row knowing it.
                if replace_model && scope::chat_adopted(&tx, current.agent_id.as_deref())? {
                    return Ok(ImportAdvance::Refused(ImportRefusal {
                        code: "model_not_allowed",
                        detail: Value::Null,
                    }));
                }
                if let Some(refusal) = start::in_progress(&tx, Some(&current.import_id))? {
                    return Ok(ImportAdvance::Refused(refusal));
                }
                // Retrying a row continues on its own Fonso. Once that Fonso has
                // ended nothing can continue on it; the chat's claim is already
                // free for a new import, which creates a new Fonso.
                if let Some(agent) = current.agent_id.as_deref() {
                    if crate::runner_history_release::chat_has_ended(&tx, agent)? {
                        return Ok(ImportAdvance::Refused(ImportRefusal {
                            code: "row_not_retryable",
                            detail: Value::Null,
                        }));
                    }
                }
                if let Some(chat) = current.chat.as_ref().filter(|_| current.is_initial_preflight()) {
                    if let Some(refusal) = start::chat_claim(&tx, chat, Some(&current.import_id), &[])? {
                        return Ok(ImportAdvance::Refused(refusal));
                    }
                    released = start::release_waiting(&tx, &current.import_id, &[chat])?;
                }
            } else if state != ImportRunState::Running || matches!(current.state, ImportRowState::Failed | ImportRowState::Done) {
                return Ok(ImportAdvance::Stale);
            }
            let was_staged = scope::staged_address(current);
            let staged = scope::staged_address(next);
            if let Some((harness, session)) = staged.filter(|_| staged != was_staged) {
                let agent_id = next.agent_id.as_deref().ok_or(rusqlite::Error::InvalidQuery)?;
                if session.is_empty() || !matches!(harness, "opencode2" | "pi" | "broca") {
                    return Err(rusqlite::Error::InvalidQuery);
                }
                if crate::session_scope::bound_session_conflicts(&tx, agent_id, harness, session)? {
                    return Ok(ImportAdvance::Refused(ImportRefusal { code: "session_conflict", detail: Value::Null }));
                }
            }
            let mut recorded = current.recorded_plan_identity.as_deref();
            // This read lock is held until the commit, so the installed packages
            // can't change in between.
            let projection = self.read_catalog_projection();
            if let Some(plan) = &plan {
                match record_plan_tx(self, &tx, current, plan, *projection, now_ms)? {
                    Ok(changed) => inbox_changed = changed,
                    Err(refusal) => return Ok(ImportAdvance::Refused(refusal)),
                }
                recorded = Some(&plan.binding.plan_identity);
            } else if next.record_committed && !mark_live_binding_tx(&tx, current, next)? {
                return Ok(ImportAdvance::Refused(ImportRefusal {
                    code: "runner_head_binding_changed",
                    detail: Value::Null,
                }));
            }
            tx.execute("UPDATE import_run_row SET step=?3, state=?4, attempt=?5, agent_id=?6, waiting_on=?7,
                    failure_json=?8, calls_json=?9, binding_json=?10, recorded_plan_identity=?11,
                    name_override=?12, tag_override=?13, converting_json=?14, revision=revision+1
                    WHERE import_id=?1 AND row_id=?2",
                params![next.import_id, next.row_id, next.step.as_str(), next.state.as_str(), next.attempt,
                    next.agent_id, next.waiting_on, failure_json, calls_json, binding_json, recorded,
                    next.name_override, next.tag_override, converting_json])?;
            let new_head = next.agent_id.as_deref().filter(|_| {
                current.role == Some(ImportRole::Head) && current.agent_id.is_none()
            });
            if let Some(head) = new_head {
                tx.execute("UPDATE import_run_row SET supervisor_agent_id=?3, revision=revision+1
                    WHERE import_id=?1 AND project_id=?2 AND role='hire'",
                    params![next.import_id, next.project_id, head])?;
            }
            if let Some(id) = next.agent_id.as_deref().filter(|_| was_staged != staged || plan.is_some()) {
                crate::session_scope::refresh_agent_scope_tx(&tx, id, now_ms)?;
            }
            let resumed = retry && state == ImportRunState::Stopped;
            if resumed {
                tx.execute("UPDATE import_run SET state='running', ended_at_ms=NULL WHERE import_id=?1", [&next.import_id])?;
            }
            let observing = self.import_feed.has_subscribers(&next.import_id);
            let reports = if observing && new_head.is_some() {
                supervisor::hire_snapshots(&tx, next)?
            } else {
                Vec::new()
            };
            let run = if observing && resumed { watch::load_snapshot(&tx, &next.import_id)? } else { None };
            let snapshot = if observing {
                let mut row = ImportRowSnapshot::from(next);
                if row.failed_unadopted_model.is_some() && scope::chat_adopted(&tx, next.agent_id.as_deref())? {
                    row.failed_unadopted_model = None;
                }
                (row != ImportRowSnapshot::from(current)).then_some(row)
            } else {
                None
            };
            tx.commit_at(now_ms)?;
            if observing {
                if let Some(row) = snapshot {
                    self.import_feed.publish(&next.import_id, ImportChange::Row(row));
                }
                for report in reports {
                    self.import_feed.publish(&next.import_id, ImportChange::Row(report));
                }
                if let Some(run) = run {
                    self.import_feed.publish(&next.import_id, ImportChange::Run(run));
                }
            }
            Ok(ImportAdvance::Applied)
        })?;
        if matches!(result, ImportAdvance::Applied) {
            self.publish_released(&released);
        }
        if inbox_changed && matches!(result, ImportAdvance::Applied) {
            self.background_pass_changed(crate::background_pass::PassOwner::Inbox)?;
        }
        Ok(result)
    }

    /// Recheck a terminal snapshot, then commit the run state and its one end
    /// notice together. A stale snapshot or runnable row writes nothing.
    pub fn finish_import_run(
        &self,
        current: &ImportRun,
        can_retry: bool,
        now_ms: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|c| {
            let tx = crate::board_generations::transaction_with_behavior(c, TransactionBehavior::Immediate)?;
            let Some(mut run) = load_run(&tx, &current.import_id)? else { return Ok(false); };
            if run.state != ImportRunState::Running || &run != current {
                return Ok(false);
            }
            let Some(state) = terminal_state(&run.rows) else { return Ok(false); };
            let count = run.terminal_count.checked_add(1).ok_or(rusqlite::Error::InvalidQuery)?;
            tx.execute("UPDATE import_run SET state=?2, ended_at_ms=?3, terminal_count=?4 WHERE import_id=?1",
                params![run.import_id, state.as_str(), now_ms, count])?;
            crate::user_notice::system::resolve_import_end_notices(&tx, &run.import_id, now_ms)?;
            if !run.rows.iter().any(|row| row.failure.as_ref().is_some_and(|failure| failure.code == crate::replaced_computer::CODE)) {
                let key = crate::user_notice::system::import_end_notice_key(&run.import_id, count);
                let notice = end_notice(&run, can_retry);
                crate::user_notice::send_own_notice_conn(&tx, None, &key, notice.as_ref(), || now_ms)?;
            }
            tx.commit_at(now_ms)?;
            if self.import_feed.has_subscribers(&current.import_id) {
                run.state = state;
                run.ended_at_ms = Some(now_ms);
                run.terminal_count = count;
                self.import_feed.publish(&current.import_id, ImportChange::Run(run.into()));
            }
            Ok(true)
        })
    }
}

fn end_notice(run: &ImportRun, retry: bool) -> Box<dyn crate::user_notice::own::OwnNotice> {
    use crate::user_notice::own::*;

    let chats = run.rows.iter().filter(|row| row.role.is_some()).count() as u64;
    let ready = run
        .rows
        .iter()
        .filter(|row| row.role.is_some() && row.state == ImportRowState::Done)
        .count() as u64;
    let projects_failed = run
        .rows
        .iter()
        .filter(|row| {
            row.role.is_none()
                && row.state == ImportRowState::Failed
                && !run
                    .rows
                    .iter()
                    .any(|chat| chat.waiting_on.as_deref() == Some(row.row_id.as_str()))
        })
        .count() as u64;
    match (chats, ready, projects_failed) {
        (_, _, 0) if chats == ready => Box::new(ImportFinished { chats }),
        (0, _, _) if projects_failed < run.rows.len() as u64 => Box::new(ImportProjectsInPart {
            ready: run.rows.len() as u64 - projects_failed,
            projects: run.rows.len() as u64,
            retry,
        }),
        (0, _, _) => Box::new(ImportBroughtNothing {
            chats,
            projects_failed: 0,
            retry,
        }),
        (_, 0, _) => Box::new(ImportBroughtNothing {
            chats,
            projects_failed,
            retry,
        }),
        (_, _, _) if chats == ready => Box::new(ImportProjectsMissing {
            chats,
            projects_failed,
            retry,
        }),
        _ => Box::new(ImportFinishedInPart {
            ready,
            chats,
            projects_failed,
            retry,
        }),
    }
}

fn mark_live_binding_tx(
    c: &Connection,
    current: &ImportRow,
    next: &ImportRow,
) -> rusqlite::Result<bool> {
    let (Some(old), Some(new)) = (&current.binding, &next.binding) else {
        return Err(rusqlite::Error::InvalidQuery);
    };
    let changes = [
        (
            "host_started_at_ms",
            old.host_started_at_ms,
            new.host_started_at_ms,
        ),
        ("adopted_at_ms", old.adopted_at_ms, new.adopted_at_ms),
    ];
    for (column, before, after) in changes {
        if let Some(at) = after.filter(|_| before.is_none()) {
            let agent = next
                .agent_id
                .as_deref()
                .ok_or(rusqlite::Error::InvalidQuery)?;
            let plan = current
                .recorded_plan_identity
                .as_deref()
                .ok_or(rusqlite::Error::InvalidQuery)?;
            let same_session: bool = c.query_row(
                "SELECT EXISTS(SELECT 1 FROM runner_head_binding
                WHERE agent_id=?1 AND runner_module=?2 AND harness=?3 AND native_session=?4)",
                params![agent, new.runner_module, new.harness, new.native_session],
                |r| r.get(0),
            )?;
            if !same_session || !AlfonsoCoreStore::mark_runner_head_tx(c, agent, plan, column, at)?
            {
                return Ok(false);
            }
        }
    }
    Ok(true)
}

fn terminal_state(rows: &[ImportRow]) -> Option<ImportRunState> {
    if rows.iter().all(|r| r.state == ImportRowState::Done) {
        return Some(ImportRunState::Done);
    }
    if rows
        .iter()
        .any(|r| matches!(r.state, ImportRowState::Pending | ImportRowState::Running))
    {
        return None;
    }
    let mut blocked: HashSet<&str> = rows
        .iter()
        .filter(|r| r.state == ImportRowState::Failed)
        .map(|r| r.row_id.as_str())
        .collect();
    // Propagate from failed rows until every waiting row is blocked, or until
    // there is no more progress (an unresolved dependency or a cycle).
    loop {
        let before = blocked.len();
        for r in rows {
            if r.waiting_on
                .as_deref()
                .is_some_and(|on| blocked.contains(on))
            {
                blocked.insert(&r.row_id);
            }
        }
        if blocked.len() == before {
            break;
        }
    }
    rows.iter()
        .filter(|r| r.state == ImportRowState::Waiting)
        .all(|r| blocked.contains(r.row_id.as_str()))
        .then_some(ImportRunState::Stopped)
}
