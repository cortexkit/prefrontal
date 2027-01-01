use super::*;
use crate::agent_move::json_error;
use crate::agent_registry::{AgentRegistryError, ResidenceHarness};
use crate::inbox::{DndLayerKey, MoveHoldOwner};
use crate::runner_head_typed::{discard_candidates_conn, initialize_admission_conn, PreparedPlan};
use rusqlite::{Connection, Row, Transaction, TransactionBehavior};

pub mod app;
pub mod chats;
pub use app::{SwitchHistory, SwitchState};

#[cfg(test)]
mod tests;

#[derive(Debug)]
pub struct HarnessSwitch {
    pub id: String,
    pub source: RunnerHeadBinding,
    pub source_epoch: i64,
    pub target_harness: String,
    pub target_model: Value,
    pub held_at_ms: Option<i64>,
    pub source_received: bool,
    pub destination: Option<RunnerHeadBinding>,
    pub host_start_requested: bool,
    pub host_start_reply: Option<Value>,
    pub phase: SwitchPhase,
    /// Stored origin: `"app"`, or `"operator"` on rows left by terminal switches
    /// and on switches a move carried to this computer.
    pub origin: String,
    pub history: SwitchHistory,
    /// What the source answered when it froze the chat for a sealed switch.
    pub sealed: Option<app::SealedHistory>,
    pub state: SwitchState,
    pub scope_staged: bool,
    pub app: Option<app::AppSwitchProgress>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SwitchPhase {
    Open,
    Committed,
    Aborted,
}

#[derive(Debug, PartialEq, Eq)]
pub enum StartSwitch {
    Held,
    /// Started, but the source still prepares the chat's history, so its inbox
    /// isn't held yet.
    Sealing,
    /// Refused: the chat's older messages stay in sealed parts, and a switch
    /// that copies the chat would leave them behind.
    DependsOnParts,
    AlreadyHeld(String),
    Busy(Option<String>),
    NoSource,
}

/// What became of the plan a new session is to be started with.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PlanPin {
    Pinned,
    /// The switch moved on, or has a plan already.
    SwitchChanged,
    /// The plan names a compaction provider, but the chat was imported without
    /// a move list. The provider would start without anything it knew.
    MemoryLeftBehind,
}

pub(crate) fn load(c: &Connection, id: &str) -> rusqlite::Result<Option<HarnessSwitch>> {
    c.query_row(
        "SELECT * FROM runner_head_harness_switch WHERE switch_id=?1",
        [id],
        read_switch,
    )
    .optional()
}

impl HarnessSwitch {
    pub fn is_legacy_copy(&self) -> bool {
        self.history == SwitchHistory::LegacyCopy
    }

    pub fn cancelled_by_restore(&self) -> bool {
        self.app
            .as_ref()
            .and_then(|app| app.abort.as_ref())
            .and_then(|abort| abort.reason.detail.as_ref())
            .and_then(|detail| detail.get("reason"))
            .and_then(Value::as_str)
            == Some(crate::restored::REASON)
    }
}

fn read_switch(r: &Row<'_>) -> rusqlite::Result<HarnessSwitch> {
    let phase = match r.get::<_, String>("phase")?.as_str() {
        "open" => SwitchPhase::Open,
        "committed" => SwitchPhase::Committed,
        "aborted" => SwitchPhase::Aborted,
        _ => return Err(rusqlite::Error::InvalidQuery),
    };
    let origin: String = r.get("origin")?;
    let is_app = origin == "app";
    Ok(HarnessSwitch {
        id: r.get("switch_id")?,
        source: serde_json::from_str(&r.get::<_, String>("source_binding_json")?)
            .map_err(json_error)?,
        source_epoch: r.get("source_epoch")?,
        target_harness: r.get("target_harness")?,
        target_model: serde_json::from_str(&r.get::<_, String>("target_model_json")?)
            .map_err(json_error)?,
        held_at_ms: r.get("held_at_ms")?,
        source_received: r.get("source_received")?,
        destination: r
            .get::<_, Option<String>>("destination_binding_json")?
            .map(|s| serde_json::from_str(&s))
            .transpose()
            .map_err(json_error)?,
        phase,
        host_start_requested: r.get("host_start_requested")?,
        host_start_reply: r
            .get::<_, Option<String>>("host_start_reply_json")?
            .map(|s| serde_json::from_str(&s))
            .transpose()
            .map_err(json_error)?,
        origin,
        history: app::column_enum(r, "history")?,
        sealed: r
            .get::<_, Option<String>>("sealed_json")?
            .map(|s| serde_json::from_str(&s))
            .transpose()
            .map_err(json_error)?,
        state: app::column_enum(r, "state")?,
        scope_staged: r.get("scope_staged")?,
        app: is_app.then(|| app::load_progress(r)).transpose()?,
    })
}

/// Whether the agent has a switch that hasn't ended, whatever it is doing.
/// Whoever needs the agent's residence for itself asks this: another switch, a
/// move to another computer, an import, a plan refresh.
pub(crate) fn switch_is_open(c: &Connection, agent: &str) -> rusqlite::Result<bool> {
    c.query_row("SELECT EXISTS(SELECT 1 FROM runner_head_harness_switch WHERE agent_id=?1 AND phase='open')", [agent], |r| r.get(0))
}

/// Whether an open switch keeps the agent's inbox from sending. It does from its
/// first moment on: a notice that arrives while the source prepares its older
/// messages would start another turn, and the switch has to wait for that turn.
pub(crate) fn switch_holds_inbox(c: &Connection, agent: &str) -> rusqlite::Result<bool> {
    switch_is_open(c, agent)
}

pub(crate) fn staged_scope(
    c: &Connection,
    agent: &str,
) -> rusqlite::Result<Option<(String, String)>> {
    c.query_row(
        "SELECT target_harness,json_extract(destination_binding_json,'$.native_session')
        FROM runner_head_harness_switch WHERE agent_id=?1 AND phase='open' AND scope_staged=1",
        [agent],
        |r| {
            let harness: String = r.get(0)?;
            let session: String = r.get(1)?;
            Ok((harness.clone(), format!("{harness}:{session}")))
        },
    )
    .optional()
}

/// Keep the evidence on the switch even after the inbox compacts old receipts.
///
/// What the old chat receives until the hold is over belongs to what moves: the
/// source answers "frozen" only when nothing waits in it, and the hold then settles
/// every open send. Only a later message would stay behind.
pub(crate) fn record_landing(
    tx: &Transaction<'_>,
    agent: &str,
    epoch: i64,
) -> rusqlite::Result<()> {
    tx.execute("UPDATE runner_head_harness_switch SET source_received=1
        WHERE agent_id=?1 AND source_epoch=?2 AND phase='open' AND held_at_ms IS NOT NULL AND source_received=0
          AND COALESCE(step,'') NOT IN ('seal','hold')",
        params![agent, epoch])?;
    Ok(())
}

fn source_epoch(c: &Connection, source: &RunnerHeadBinding) -> rusqlite::Result<Option<i64>> {
    // Refuse at the start whoever the residence change at the commit would refuse.
    if !crate::agent_registry::load_agent(c, &source.agent_id)?
        .is_some_and(|agent| agent.role.is_fonso())
    {
        return Ok(None);
    }
    c.query_row("SELECT a.residence_epoch FROM agent a JOIN runner_head_binding b USING(agent_id)
        JOIN machine_binding m ON m.machine_id=a.residence_machine_id AND m.binding_kind='local'
        WHERE a.agent_id=?1 AND a.terminal_reason IS NULL
          AND a.residence_state='live' AND a.residence_harness=b.harness
          AND json_extract(a.residence_address_json,'$.session')=b.native_session
          AND b.harness=?2 AND b.native_session=?3 AND b.runner_module=?4 AND b.adopted_at_ms IS NOT NULL
          AND b.probe=0", params![source.agent_id,source.harness,source.native_session,source.runner_module], |r| r.get(0)).optional()
}

impl AlfonsoCoreStore {
    pub fn runner_head_switch(&self, id: &str) -> Result<Option<HarnessSwitch>, CoreStoreError> {
        self.with_read(|c| load(c, id))
    }

    pub fn runner_head_switch_open(&self, agent: &str) -> Result<bool, CoreStoreError> {
        self.with_read(|c| switch_is_open(c, agent))
    }

    /// Fetch only the staged destination of an open app switch, not its journal.
    pub fn staged_app_runner_head_binding(
        &self,
        agent: &str,
        runner_module: &str,
    ) -> Result<Option<RunnerHeadBinding>, CoreStoreError> {
        self.with_read(|c| {
            c.prepare_cached(
                "SELECT destination_binding_json FROM runner_head_harness_switch
                 WHERE agent_id=?1 AND phase='open' AND origin='app' AND scope_staged=1
                   AND json_extract(destination_binding_json,'$.runner_module')=?2
                   AND NOT EXISTS(SELECT 1 FROM agent WHERE agent_id=?1 AND terminal_reason IS NOT NULL)",
            )?
            .query_row(params![agent, runner_module], |row| {
                serde_json::from_str(&row.get::<_, String>(0)?).map_err(json_error)
            })
            .optional()
        })
    }

    /// [`Self::staged_app_runner_head_binding`] without the model and plan.
    pub fn staged_app_runner_head_route(
        &self,
        agent: &str,
        runner_module: &str,
    ) -> Result<Option<RunnerHeadSubscriptionBinding>, CoreStoreError> {
        self.with_read(|c| {
            c.prepare_cached(
                "SELECT json_extract(destination_binding_json,'$.agent_id'),
                        json_extract(destination_binding_json,'$.runner_module'),
                        json_extract(destination_binding_json,'$.harness'),
                        json_extract(destination_binding_json,'$.native_session'),
                        json_extract(destination_binding_json,'$.project_root'),
                        json_extract(destination_binding_json,'$.plan_identity'),
                        json_extract(destination_binding_json,'$.adopted_at_ms')
                 FROM runner_head_harness_switch
                 WHERE agent_id=?1 AND phase='open' AND origin='app' AND scope_staged=1
                   AND json_extract(destination_binding_json,'$.runner_module')=?2
                   AND NOT EXISTS(SELECT 1 FROM agent WHERE agent_id=?1 AND terminal_reason IS NOT NULL)",
            )?
            .query_row(
                params![agent, runner_module],
                RunnerHeadSubscriptionBinding::from_row,
            )
            .optional()
        })
    }

    /// Seed a row as it was written by versions that could start a copy.
    #[cfg(any(test, feature = "test-support"))]
    pub fn seed_legacy_copy_switch(
        &self,
        id: &str,
        agent: &str,
        source: Option<&RunnerHeadBinding>,
        harness: &str,
        model: &Value,
        now: i64,
    ) -> Result<StartSwitch, CoreStoreError> {
        self.start_app_switch(
            id,
            agent,
            source,
            harness,
            model,
            now,
            SwitchHistory::LegacyCopy,
        )
    }

    /// Start a switch that leaves the chat's closed messages in sealed parts. The
    /// inbox stays open until the source freezes the chat.
    pub fn start_sealed_runner_head_switch(
        &self,
        id: &str,
        agent: &str,
        source: Option<&RunnerHeadBinding>,
        harness: &str,
        model: &Value,
        now: i64,
    ) -> Result<StartSwitch, CoreStoreError> {
        self.start_app_switch(
            id,
            agent,
            source,
            harness,
            model,
            now,
            SwitchHistory::Sealed,
        )
    }

    fn start_app_switch(
        &self,
        id: &str,
        agent: &str,
        source: Option<&RunnerHeadBinding>,
        harness: &str,
        model: &Value,
        now: i64,
        history: SwitchHistory,
    ) -> Result<StartSwitch, CoreStoreError> {
        if id.starts_with("restore:") {
            return Err(CoreStoreError::new(
                "restore: is reserved for restored chats".into(),
            ));
        }
        self.with_conn(|c| {
            let tx = crate::board_generations::transaction_with_behavior(c, TransactionBehavior::Immediate)?;
            let existing = tx.query_row(
                "SELECT * FROM runner_head_harness_switch
                 WHERE agent_id=?1 AND phase='open'",
                [agent],
                read_switch,
            ).optional()?;
            if let Some(switch) = existing {
                return if switch.origin == "app" && switch.target_harness == harness && switch.target_model == *model {
                    if app::resume_stuck(&tx, &switch, now, self.is_agent_identity_cut())? {
                        tx.commit_at(now)?;
                    }
                    Ok(StartSwitch::AlreadyHeld(switch.id))
                } else {
                    Ok(StartSwitch::Busy(Some(switch.id)))
                };
            }
            if crate::agent_move::reserved(&tx, agent)? || tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM agent_move_freeze WHERE agent_id=?1
                    UNION ALL SELECT 1 FROM residence_flip WHERE agent_id=?1 AND phase NOT IN ('completed','quarantined','failed'))",
                [agent], |r| r.get::<_, bool>(0),
            )? {
                return Ok(StartSwitch::Busy(None));
            }
            crate::folder_change::admit_agent(&tx, agent)?;
            let Some(source) = source.filter(|source| source.agent_id == agent) else {
                return Ok(StartSwitch::NoSource);
            };
            if source.harness == harness {
                return Ok(StartSwitch::NoSource);
            }
            let Some(epoch) = source_epoch(&tx, source)? else {return Ok(StartSwitch::NoSource)};
            if crate::entorhinal_residence::not_held_here(&tx, agent)? {
                return Ok(StartSwitch::NoSource);
            }
            let sealed = history == SwitchHistory::Sealed;
            if !sealed && app::source_depends_on_parts(&tx, source)? {
                return Ok(StartSwitch::DependsOnParts);
            }
            let steps = if sealed {
                app::initial_step_states(app::sealed_switch_steps())
            } else {
                app::initial_step_states(app::app_switch_steps(harness))
            }?;
            let first_step = if sealed { "seal" } else { "hold" };
            tx.execute("INSERT INTO runner_head_harness_switch(switch_id,agent_id,source_binding_json,
                 source_epoch,target_harness,target_model_json,origin,step,step_states_json,started_at_ms,cancellable,history)
                 VALUES(?1,?2,?3,?4,?5,?6,'app',?7,?8,?9,1,?10)",
                 params![id,agent,serde_json::to_string(source).map_err(json_error)?,epoch,harness,model.to_string(),
                    first_step,steps,now,history.as_str()])?;
            crate::inbox::establish_agent_move_hold(&tx, agent, now)?;
            tx.commit_at(now)?;
            Ok(if sealed { StartSwitch::Sealing } else { StartSwitch::Held })
        })
    }

    pub fn mark_runner_head_switch_drained(
        &self,
        id: &str,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        // The caller asks again and again until the last send returned. Don't
        // take the writer while that send is still under way.
        let sending = self.with_read(|c| {
            c.query_row(
                "SELECT EXISTS(SELECT 1 FROM runner_head_harness_switch s JOIN inbox_attempt a
                   ON a.target_kind='head' AND a.target_id=s.agent_id AND a.phase='sending' AND a.send_returned_at_ms IS NULL
                 WHERE s.switch_id=?1 AND s.phase='open' AND s.held_at_ms IS NULL)",
                [id],
                |r| r.get(0),
            )
        })?;
        if sending {
            return Ok(false);
        }
        self.with_conn(|c| {
            let tx = crate::board_generations::transaction(c)?;
            if tx.execute("UPDATE runner_head_harness_switch AS s SET held_at_ms=?2
                WHERE switch_id=?1 AND phase='open' AND held_at_ms IS NULL AND step IS NOT 'seal'
                  AND NOT EXISTS(SELECT 1 FROM inbox_attempt a
                    WHERE a.target_kind='head' AND a.target_id=s.agent_id AND a.phase='sending' AND a.send_returned_at_ms IS NULL)",
                params![id,now])? == 1 {
                tx.commit_at(now)?;
                return Ok(true);
            }
            tx.query_row("SELECT EXISTS(SELECT 1 FROM runner_head_harness_switch
                WHERE switch_id=?1 AND phase='open' AND held_at_ms IS NOT NULL)", [id], |r| r.get(0))
        })
    }

    /// Pin the destination before exposing its scope to the daemon. A retry in
    /// the same scope does not advance its epoch or change the adoption plan.
    pub fn stage_runner_head_switch(
        &self,
        id: &str,
        destination: &RunnerHeadBinding,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|c| {
            let tx = crate::board_generations::transaction_with_behavior(
                c,
                TransactionBehavior::Immediate,
            )?;
            let Some(switch) = load(&tx, id)? else {
                return Ok(false);
            };
            if switch.phase != SwitchPhase::Open
                || switch.held_at_ms.is_none()
                || source_epoch(&tx, &switch.source)? != Some(switch.source_epoch)
                || crate::entorhinal_residence::not_held_here(&tx, &switch.source.agent_id)?
            {
                return Ok(false);
            }
            if let Some(app) = &switch.app {
                if switch.state != SwitchState::Running
                    || app.abort.is_some()
                    || destination.agent_id != switch.source.agent_id
                    || destination.harness != switch.target_harness
                    || destination.runner_module
                        != if switch.target_harness == "broca" {
                            "broca"
                        } else {
                            "thalamus-harness"
                        }
                    || app
                        .destination_name
                        .as_ref()
                        .is_some_and(|name| name != &destination.native_session)
                    || switch.destination.as_ref().is_some_and(|existing| {
                        existing.native_session != destination.native_session
                    })
                {
                    return Ok(false);
                }
                if switch.scope_staged {
                    return Ok(true);
                }
                if destination.adopted_at_ms.is_some() {
                    return Ok(false);
                }
            }
            if crate::session_scope::bound_session_conflicts(
                &tx,
                &switch.source.agent_id,
                &destination.harness,
                &destination.native_session,
            )? {
                return Ok(false);
            }
            tx.execute(
                "UPDATE runner_head_harness_switch SET scope_staged=1,
                destination_binding_json=COALESCE(destination_binding_json,?2),
                 destination_name=COALESCE(destination_name,?3)
                 WHERE switch_id=?1",
                params![
                    id,
                    serde_json::to_string(destination).map_err(json_error)?,
                    destination.native_session
                ],
            )?;
            crate::session_scope::refresh_agent_scope_tx(&tx, &switch.source.agent_id, now)?;
            tx.commit_at(now)?;
            Ok(true)
        })
    }

    pub fn pin_runner_head_switch_plan(
        &self,
        id: &str,
        destination: &RunnerHeadBinding,
    ) -> Result<bool, CoreStoreError> {
        self.pin_runner_head_switch_route_plan(id, destination, None)
            .map(|pin| pin == PlanPin::Pinned)
    }

    /// Every plan a new session is started with is saved here first, whichever
    /// runner takes it. So this is where a plan is refused that would start a
    /// compaction provider on a chat whose memory stayed behind.
    pub fn pin_runner_head_switch_route_plan(
        &self,
        id: &str,
        destination: &RunnerHeadBinding,
        routes: Option<crate::runner_head_typed::RouteProjection>,
    ) -> Result<PlanPin, CoreStoreError> {
        self.with_conn(|c| {
            let tx = crate::board_generations::transaction(c)?;
            if !destination.plan["compaction_item"].is_null()
                && load(&tx, id)?.is_some_and(|switch| switch.imported_without_list())
            {
                return Ok(PlanPin::MemoryLeftBehind);
            }
            let changed = tx.execute(
                "UPDATE runner_head_harness_switch SET destination_binding_json=?2,destination_route_projection_json=?9
                  WHERE switch_id=?1 AND phase='open' AND scope_staged=1 AND origin='app'
                  AND state='running' AND abort_code IS NULL AND destination_name=?3
                  AND target_harness=?4 AND agent_id=?5 AND length(?6)>0 AND ?7 IS NULL
                  AND json_extract(destination_binding_json,'$.plan_identity')=''
                  AND json_extract(destination_binding_json,'$.runner_module')=?8",
                params![id, serde_json::to_string(destination).map_err(json_error)?, destination.native_session,
                     destination.harness,destination.agent_id,destination.plan_identity,destination.adopted_at_ms,
                     destination.runner_module,
                     routes.as_ref().map(serde_json::to_string).transpose().map_err(json_error)?],
            )? == 1;
            if !changed {
                return Ok(PlanPin::SwitchChanged);
            }
            tx.commit_at(crate::now_ms())?;
            Ok(PlanPin::Pinned)
        })
    }

    /// Drop the pinned plan after the runner refused to start with it, so that a
    /// new one can be composed. Never after an accepted start: a repeat has to
    /// carry the plan the session runs with.
    pub fn unpin_runner_head_switch_plan(
        &self,
        id: &str,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|c| {
            let tx = crate::board_generations::transaction(c)?;
            let changed = tx.execute(
                "UPDATE runner_head_harness_switch SET destination_route_projection_json=NULL,
                   destination_binding_json=json_set(destination_binding_json,'$.plan',json('null'),'$.plan_identity','')
                 WHERE switch_id=?1 AND phase='open' AND scope_staged=1
                   AND origin='app' AND state='running'
                   AND host_start_reply_json IS NULL AND first_send_reply_json IS NULL
                   AND json_extract(destination_binding_json,'$.adopted_at_ms') IS NULL",
                [id],
            )? == 1;
            if changed {
                tx.commit_at(now)?;
            }
            Ok(changed)
        })
    }

    pub fn record_runner_head_switch_host_start(
        &self,
        id: &str,
        reply: &Value,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|c| {
            let tx = crate::board_generations::transaction(c)?;
            let changed = tx.execute("UPDATE runner_head_harness_switch SET host_start_reply_json=?2,
                destination_binding_json=json_set(destination_binding_json,'$.host_started_at_ms',?3)
            WHERE switch_id=?1 AND phase='open' AND scope_staged=1 AND host_start_reply_json IS NULL
              AND origin='app' AND state='running' AND target_harness<>'broca' AND point_of_no_return_at_ms IS NOT NULL",
             params![id,reply.to_string(),now])? == 1;
            if changed { tx.commit_at(now)?; }
            Ok(changed)
        })
    }

    /// Marks a host start requested. An app switch already checked at its point
    /// of no return that no message reached the old session after the inbox hold,
    /// so a message landing later cannot veto its host start.
    pub fn authorize_runner_head_switch_start(&self, id: &str) -> Result<bool, CoreStoreError> {
        self.with_conn(|c| {
            let tx = crate::board_generations::transaction(c)?;
            let changed = tx.execute("UPDATE runner_head_harness_switch SET host_start_requested=1
             WHERE switch_id=?1 AND phase='open' AND scope_staged=1
              AND origin='app' AND state='running' AND target_harness<>'broca' AND point_of_no_return_at_ms IS NOT NULL",
             [id])? == 1;
            if changed { tx.commit_at(crate::now_ms())?; }
            Ok(changed)
        })
    }

    pub fn confirm_runner_head_switch_adopted(
        &self,
        id: &str,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        Ok(match self.adopt_runner_head_switch(id, now)? {
            Ok(adopted) => adopted,
            Err(refused) => {
                tracing::warn!(switch_id = id, code = refused.code(), %refused, "harness switch couldn't change the residence");
                false
            }
        })
    }

    /// Make the new session the agent's home. `false` means the switch or the
    /// agent changed meanwhile; an inner error names why the residence itself
    /// can't change.
    pub fn adopt_runner_head_switch(
        &self,
        id: &str,
        now: i64,
    ) -> Result<Result<bool, AgentRegistryError>, CoreStoreError> {
        self.with_conn(|c| {
            let tx = crate::board_generations::transaction_with_behavior(
                c,
                TransactionBehavior::Immediate,
            )?;
            let Some(switch) = load(&tx, id)? else {
                return Ok(Ok(false));
            };
            let Some(mut binding) = switch.destination else {
                return Ok(Ok(false));
            };
            let broca = switch.origin == "app" && switch.target_harness == "broca";
            let admitted = if broca {
                binding.harness == "broca"
                    && binding.runner_module == "broca"
                    && switch
                        .app
                        .as_ref()
                        .is_some_and(app::AppSwitchProgress::first_send_landed)
            } else {
                switch.host_start_reply.is_some()
            };
            if binding.plan_identity.is_empty() || !admitted {
                return Ok(Ok(false));
            }
            let agent = &switch.source.agent_id;
            let epoch = switch
                .source_epoch
                .checked_add(1)
                .ok_or(rusqlite::Error::InvalidQuery)?;
            if binding.adopted_at_ms.is_some() {
                return destination_is_live(&tx, &binding, epoch).map(Ok);
            }
            if switch.phase != SwitchPhase::Open
                || !switch.scope_staged
                || switch.state != SwitchState::Running
                || switch
                    .app
                    .as_ref()
                    .is_some_and(|app| app.point_of_no_return_at_ms.is_none())
                || source_epoch(&tx, &switch.source)? != Some(switch.source_epoch)
            {
                return Ok(Ok(false));
            }
            let Some(source) =
                crate::agent_registry::load_agent(&tx, agent)?.and_then(|a| a.residence)
            else {
                return Ok(Ok(false));
            };
            let mut destination = source.clone();
            destination.harness =
                ResidenceHarness::parse(&binding.harness).ok_or(rusqlite::Error::InvalidQuery)?;
            destination.epoch = epoch;
            let current: Value = serde_json::from_str(&source.address_json).map_err(json_error)?;
            destination.address_json = switched_address(current, &binding).to_string();
            if let Err(refused) = self.set_runner_head_residence_tx(
                &tx,
                agent,
                Some(&source),
                &destination,
                now,
                true,
                false,
            )? {
                return Ok(Err(refused));
            }
            binding.adopted_at_ms = Some(now);
            tx.execute(
                "UPDATE runner_head_harness_switch SET destination_binding_json=?2,
                   done_notice_sent=CASE WHEN ?3
                       AND coalesce(json_extract(progress_json,'$._legacy_copy_incomplete'),0)=0
                       THEN 1 ELSE done_notice_sent END
                  WHERE switch_id=?1",
                params![
                    id,
                    serde_json::to_string(&binding).map_err(json_error)?,
                    broca,
                ],
            )?;
            tx.commit_at(now)?;
            Ok(Ok(true))
        })
    }

    pub fn finish_runner_head_switch(&self, id: &str, now: i64) -> Result<bool, CoreStoreError> {
        self.with_conn(|c| {
            let tx = crate::board_generations::transaction_with_behavior(c, TransactionBehavior::Immediate)?;
            let Some(switch) = load(&tx, id)? else {return Ok(false)};
            let Some(binding) = switch.destination.filter(|b| b.adopted_at_ms.is_some()) else {return Ok(false)};
            let agent = &binding.agent_id;
            let epoch = switch.source_epoch.checked_add(1).ok_or(rusqlite::Error::InvalidQuery)?;
            if switch.phase != SwitchPhase::Open || switch.state != SwitchState::Running
                || !destination_is_live(&tx, &binding, epoch)? {
                return Ok(false);
            }
            if switch.origin == "app" && switch.target_harness == "broca"
                && !switch.app.as_ref().is_some_and(app::AppSwitchProgress::first_send_landed) {
                return Ok(false);
            }
            // Once committed, this row is the only record of where the chat's
            // older messages are, and the old session must already be closed.
            let sealed = switch.history == SwitchHistory::Sealed;
            if sealed && (switch.sealed.is_none() || !switch.app.as_ref().is_some_and(|app|
                app.call_replies.get(&app::SwitchCall::Leave) == Some(&Value::Bool(true)))) {
                return Ok(false);
            }
            let routes: Option<String> = tx.query_row("SELECT destination_route_projection_json
                FROM runner_head_harness_switch WHERE switch_id=?1", [id], |r| r.get(0))?;
            let routes = routes.as_deref().map(serde_json::from_str).transpose().map_err(json_error)?;
            let plan = PreparedPlan::new(&binding.plan_identity, &binding.plan)
                .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?
                .with_route_projection(routes);
            if !replace_switched_binding(&tx, &switch.source, &binding, Some(&plan), now)? {
                return Ok(false);
            }
            crate::attribution::record_head(&tx, agent, now)?;
            tx.execute("UPDATE runner_head_harness_switch SET phase='committed',state='done',scope_staged=0,
                     progress_json=nullif(json_remove(progress_json,'$.owner_transport','$._session_hold'),'{}'),
                 step=CASE WHEN origin='app' THEN ?3 END,
                 step_states_json=json_set(step_states_json,'$.' || ?3,'done'),
                 ended_at_ms=CASE WHEN origin='app' THEN ?2 END WHERE switch_id=?1",
                params![id, now, if sealed { "leave" } else { "start" }])?;
            clear_hold(&tx, agent, now)?;
            resolve_stuck_notices(&tx, id, "The move finished.", now)?;
            tx.commit_at(now)?;
            Ok(true)
        })
    }

    pub fn abort_runner_head_switch(&self, id: &str, now: i64) -> Result<bool, CoreStoreError> {
        self.with_conn(|c| {
            let tx = crate::board_generations::transaction_with_behavior(c, TransactionBehavior::Immediate)?;
            let Some(switch) = load(&tx, id)? else {return Ok(false)};
            let restored = switch.cancelled_by_restore();
            if switch.phase != SwitchPhase::Open || switch.state != SwitchState::Running
                || switch.app.as_ref().is_some_and(|app| app.abort.is_none())
                || (!restored && (switch.host_start_reply.is_some()
                    || switch.app.as_ref().is_some_and(|app| app.point_of_no_return_at_ms.is_some()))) {
                return Ok(false);
            }
            let agent = &switch.source.agent_id;
            let given_up = !restored && app::owes_given_up_notice(&tx, &switch, self.is_agent_identity_cut())?;
            tx.execute("UPDATE runner_head_harness_switch SET phase='aborted',state='aborted',scope_staged=0,
                progress_json=CASE WHEN ?3 THEN json_set(coalesce(progress_json,'{}'),'$._given_up_notice',json('true'))
                    ELSE progress_json END,
                ended_at_ms=CASE WHEN origin='app' THEN ?2 END WHERE switch_id=?1", params![id,now,given_up])?;
            if restored && switch.destination.as_ref().is_some_and(|b| b.adopted_at_ms.is_some())
                && !self.take_back_restored_switch(&tx, &switch, now)? {
                return Ok(false);
            }
            crate::session_scope::refresh_agent_scope_tx(&tx, agent, now)?;
            if !super::follow_newest::holds_delivery_in(&tx, agent)? {
                clear_hold(&tx, agent, now)?;
            }
            resolve_stuck_notices(&tx, id, "The move was stopped.", now)?;
            tx.commit_at(now)?;
            Ok(true)
        })
    }

    /// The restore journal has already proved that the destination is missing
    /// (or that this open switch must be cancelled). Restore the old chat's
    /// binding without reviving the old computer's path or reusing a scope epoch.
    pub(crate) fn take_back_restored_switch(
        &self,
        tx: &Transaction<'_>,
        row: &HarnessSwitch,
        now: i64,
    ) -> rusqlite::Result<bool> {
        let Some(destination) = &row.destination else {
            return Ok(false);
        };
        let agent = &row.source.agent_id;
        let epoch = row
            .source_epoch
            .checked_add(1)
            .ok_or(rusqlite::Error::InvalidQuery)?;
        if !destination_is_live(tx, destination, epoch)? {
            return Ok(false);
        }
        let Some(current) = crate::agent_registry::load_agent(tx, agent)?.and_then(|a| a.residence)
        else {
            return Ok(false);
        };
        let mut source = row.source.clone();
        let address: Value = serde_json::from_str(&current.address_json).map_err(json_error)?;
        let folder: String = tx.query_row(
            "SELECT project_root FROM runner_head_binding WHERE agent_id=?1",
            [agent],
            |r| r.get(0),
        )?;
        source.project_root = address
            .get("project_root")
            .and_then(Value::as_str)
            .unwrap_or(&folder)
            .into();
        let mut restored = current.clone();
        restored.harness =
            ResidenceHarness::parse(&source.harness).ok_or(rusqlite::Error::InvalidQuery)?;
        restored.epoch = row.source_epoch;
        let mut address = switched_address(address, &source);
        address["project_root"] = Value::String(source.project_root.clone());
        restored.address_json = address.to_string();

        crate::inbox::head_catalog::retire_head(tx, agent, now)?;
        if row.phase == SwitchPhase::Committed {
            let plan = PreparedPlan::new(&source.plan_identity, &source.plan)
                .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
            let candidates = discard_candidates_conn(tx, agent)?;
            if tx.execute("DELETE FROM runner_head_binding WHERE agent_id=?1 AND harness=?2 AND native_session=?3 AND runner_module=?4",
                params![agent, destination.harness, destination.native_session, destination.runner_module])? != 1 {
                return Ok(false);
            }
            tx.execute("INSERT INTO runner_head_binding(agent_id,runner_module,harness,native_session,project_root,model_json,
                        plan_json,plan_identity,host_started_at_ms,adopted_at_ms,created_at_ms,updated_at_ms)
                        VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?11)",
                params![agent, source.runner_module, source.harness, source.native_session, source.project_root,
                    source.model.to_string(), plan.full_json(), source.plan_identity, source.host_started_at_ms,
                    source.adopted_at_ms, now])?;
            initialize_admission_conn(tx, agent, None, &plan)?;
            candidates.collect_unreferenced(tx)?;
            ensure_observation_row(tx, agent)?;
            crate::consult::head_session::follow_head_session(
                tx,
                agent,
                &destination.native_session,
                &source.harness,
                &source.native_session,
            )?;
            crate::inbox::account_continuation::withdraw_for_left_session(
                tx,
                agent,
                &destination.native_session,
                now,
            )?;
            tx.execute("UPDATE runner_head_harness_switch SET phase='aborted',state='aborted',scope_staged=0,
                        abort_code='cancelled',abort_step=step,abort_message=?2,
                        abort_detail_json=json_object('reason',?3) WHERE switch_id=?1",
                params![row.id, crate::restored::MESSAGE, crate::restored::REASON])?;
        }
        crate::agent_identity_replica::write_residence(tx, agent, &restored, now)?;
        self.stage_hub_residence(
            tx,
            agent,
            current.harness.as_str(),
            &current.address_json,
            &restored,
            now,
        )?;
        crate::session_scope::refresh_agent_scope_tx(tx, agent, now)?;
        crate::attribution::record_head(tx, agent, now)?;
        tx.execute(
            "DELETE FROM runner_session_release WHERE run_id='' AND finished_at_ms IS NULL
                    AND reason='switch_source' AND runner=?1 AND harness=?2 AND session_id=?3",
            params![source.runner_module, source.harness, source.native_session],
        )?;
        Ok(true)
    }
}

/// The residence address of a head whose session a runner hosts. Pi's has a form of
/// its own, which names the runner, too.
pub(crate) fn runner_address(
    runner_module: &str,
    harness: &str,
    session: &str,
    project_root: &str,
) -> Value {
    if harness != "pi" {
        return serde_json::json!({"session": session, "project_root": project_root});
    }
    serde_json::json!({
        "v": 1,
        "route": crate::agent_registry::PI_RUNNER_ROUTE,
        "session": session,
        "registration_id": format!("runner:{runner_module}:{session}"),
        "project_root": project_root,
        "connection_epoch": 1,
        "generation": 1,
    })
}

/// The residence address of a head once `binding` hosts it. Usually only the
/// session changes. Nothing of Pi's address carries over to or from Pi.
pub fn switched_address(mut current: Value, binding: &RunnerHeadBinding) -> Value {
    let session = &binding.native_session;
    if binding.harness == "pi" || current.get("route").is_some() {
        return runner_address(
            &binding.runner_module,
            &binding.harness,
            session,
            &binding.project_root,
        );
    }
    current["session"] = Value::String(session.clone());
    current
}

/// Close what the person was told about a stopped or waiting switch.
fn resolve_stuck_notices(
    c: &Connection,
    id: &str,
    resolution: &str,
    now: i64,
) -> rusqlite::Result<()> {
    resolve_notices(c, id, "stuck", resolution, now)?;
    resolve_notices(c, id, "waiting", resolution, now)
}

fn resolve_notices(
    c: &Connection,
    id: &str,
    kind: &str,
    resolution: &str,
    now: i64,
) -> rusqlite::Result<()> {
    // Bound the lookup by the literal prefix in the sender/key index. A switch
    // ID can contain colons, so require a numeric episode after the prefix.
    c.execute(
        "UPDATE user_notice SET resolved_at=?3, resolution=?4,
         state=CASE WHEN state='dismissed' THEN state ELSE 'resolved' END
         WHERE sender_kind='system' AND sender_id='system' AND resolved_at IS NULL
           AND key>?1 AND key<?2 AND substr(key,length(?1)+1) NOT GLOB '*[^0-9]*'",
        params![
            format!("{id}:{kind}:"),
            format!("{id}:{kind};"),
            now,
            resolution
        ],
    )?;
    Ok(())
}

fn destination_is_live(
    c: &Connection,
    binding: &RunnerHeadBinding,
    epoch: i64,
) -> rusqlite::Result<bool> {
    c.query_row(
        "SELECT EXISTS(SELECT 1 FROM agent WHERE agent_id=?1 AND terminal_reason IS NULL
        AND residence_state='live' AND residence_epoch=?2 AND residence_harness=?3
        AND json_extract(residence_address_json,'$.session')=?4)",
        params![
            binding.agent_id,
            epoch,
            binding.harness,
            binding.native_session
        ],
        |r| r.get(0),
    )
}

/// Close a change of program that a restore stopped, once its Fonso turns out to live on
/// another computer. The driver undoes such a change only for a Fonso that lives here, and an
/// open one refuses the move that brings the Fonso here later.
pub(crate) fn close_restored_switch(
    tx: &rusqlite::Transaction<'_>,
    agent: &str,
    now: i64,
) -> rusqlite::Result<()> {
    let closed: Option<String> = tx
        .query_row(
            "UPDATE runner_head_harness_switch INDEXED BY runner_head_harness_switch_open
             SET phase='aborted',state='aborted',scope_staged=0,done_notice_sent=1,
                 ended_at_ms=CASE WHEN origin='app' THEN ?2 END
             WHERE agent_id=?1 AND phase='open' AND json_extract(abort_detail_json,'$.reason')=?3
             RETURNING switch_id",
            params![agent, now, crate::restored::REASON],
            |r| r.get(0),
        )
        .optional()?;
    if let Some(id) = closed {
        clear_hold(tx, agent, now)?;
        resolve_stuck_notices(tx, &id, "The Fonso lives on another computer.", now)?;
    }
    Ok(())
}

pub(super) fn clear_hold(
    tx: &rusqlite::Transaction<'_>,
    agent: &str,
    now: i64,
) -> rusqlite::Result<()> {
    AlfonsoCoreStore::inbox_dnd_clear_for_tx(
        tx,
        &DndLayerKey::MoveHold(agent.into()),
        now,
        MoveHoldOwner::Move,
    )?;
    Ok(())
}

/// Move local ownership to a different chat without releasing the old runner
/// session. Its observations and plan admission must not follow the binding.
pub(super) fn replace_switched_binding(
    tx: &rusqlite::Transaction<'_>,
    source: &RunnerHeadBinding,
    binding: &RunnerHeadBinding,
    plan: Option<&PreparedPlan>,
    now: i64,
) -> rusqlite::Result<bool> {
    let agent = &binding.agent_id;
    let candidates = discard_candidates_conn(tx, agent)?;
    if tx.execute("DELETE FROM runner_head_binding WHERE agent_id=?1 AND harness=?2 AND native_session=?3 AND runner_module=?4",
        params![agent,source.harness,source.native_session,source.runner_module])? != 1 {
        return Ok(false);
    }
    crate::inbox::head_catalog::retire_head(tx, agent, now)?;
    tx.execute("INSERT INTO runner_head_binding(agent_id,runner_module,harness,native_session,project_root,model_json,
        plan_json,plan_identity,host_started_at_ms,adopted_at_ms,created_at_ms,updated_at_ms)
        VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?11)",
        params![agent,binding.runner_module,binding.harness,binding.native_session,binding.project_root,binding.model.to_string(),
            plan.map_or("null", PreparedPlan::full_json),binding.plan_identity,binding.host_started_at_ms,binding.adopted_at_ms,now])?;
    if binding.adopted_at_ms.is_some() {
        crate::runner_head_session_hold::adopt_staged_evidence(tx, &binding.into())?;
    }
    crate::consult::head_session::follow_head_session(
        tx,
        agent,
        &source.native_session,
        &binding.harness,
        &binding.native_session,
    )?;
    crate::inbox::account_continuation::withdraw_for_left_session(
        tx,
        agent,
        &source.native_session,
        now,
    )?;
    if let Some(plan) = plan {
        initialize_admission_conn(tx, agent, None, plan)?;
    }
    candidates.collect_unreferenced(tx)?;
    ensure_observation_row(tx, agent)?;
    Ok(true)
}
