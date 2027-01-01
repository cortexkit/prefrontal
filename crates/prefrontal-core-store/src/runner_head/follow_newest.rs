//! Durable state for following the registered chat after a local store rollback.

use super::{store_error, switch_harness, RunnerHeadBinding};
use crate::user_notice::own::{FonsoNewestChat, OwnNotice, Thing};
use crate::{AlfonsoCoreStore, CoreStoreError};
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicU64, Ordering};

mod choice;
mod rollback;

pub(crate) use choice::is_choice_id;
pub use choice::Chat;
pub(crate) use choice::{apply_follow_newest_answer, open_choice_for_ask};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Attempt {
    pub harness: String,
    pub runner: String,
    pub session: String,
    pub residence_epoch: i64,
    pub phase: Phase,
    pub retry_at_ms: i64,
    pub retries: u32,
    pub started_at_ms: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub choice: Option<Choice>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Choice {
    pub ask: String,
    pub newer_harness: String,
    pub newer_runner: String,
    pub newer_session: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Phase {
    Find,
    CheckRollback,
    AwaitChoice,
    UseNewer,
    Adopt,
}

/// Whether any Fonso may have an attempt. An attempt almost never exists, and without this
/// every delivery and every pass would read the table that holds them. Zero says that a read
/// found none; each change adds one, so a read from before it can't set the zero.
#[derive(Debug)]
pub(crate) struct Open(AtomicU64);

impl Default for Open {
    fn default() -> Self {
        Self(AtomicU64::new(1))
    }
}

impl Open {
    fn changed(&self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

impl Attempt {
    pub fn matches_binding(&self, binding: &RunnerHeadBinding) -> bool {
        self.harness == binding.harness
            && self.runner == binding.runner_module
            && self.session == binding.native_session
    }

    pub fn holds_delivery(&self) -> bool {
        self.phase != Phase::AwaitChoice
    }
}

const PATH: &str = "$.follow_newest";

fn load(conn: &Connection, agent: &str) -> rusqlite::Result<Option<Attempt>> {
    let json: Option<String> = conn
        .query_row(
            "SELECT json_extract(observation_json, ?2) FROM runner_head_observation WHERE agent_id=?1",
            params![agent, PATH],
            |r| r.get::<_, Option<String>>(0),
        )
        .optional()?
        .flatten();
    json.map(|json| serde_json::from_str(&json).map_err(json_error))
        .transpose()
}

pub(crate) fn holds_delivery_in(conn: &Connection, agent: &str) -> rusqlite::Result<bool> {
    Ok(load(conn, agent)?.is_some_and(|attempt| attempt.holds_delivery()))
}

fn save(conn: &Connection, agent: &str, attempt: Option<&Attempt>) -> rusqlite::Result<()> {
    super::ensure_observation_row(conn, agent)?;
    if let Some(attempt) = attempt {
        let json = serde_json::to_string(attempt).map_err(json_error)?;
        conn.execute(
            "UPDATE runner_head_observation SET observation_json=json_set(observation_json, ?2, json(?3))
              WHERE agent_id=?1",
            params![agent, PATH, json],
        )?;
    } else {
        conn.execute(
            "UPDATE runner_head_observation SET observation_json=json_remove(observation_json, ?2)
              WHERE agent_id=?1",
            params![agent, PATH],
        )?;
    }
    Ok(())
}

fn json_error(error: serde_json::Error) -> rusqlite::Error {
    rusqlite::Error::ToSqlConversionFailure(Box::new(error))
}

impl AlfonsoCoreStore {
    pub fn follow_newest_attempt(&self, agent: &str) -> Result<Option<Attempt>, CoreStoreError> {
        if self.follows_newest.0.load(Ordering::SeqCst) == 0 {
            return Ok(None);
        }
        self.with_read(|conn| load(conn, agent))
            .map_err(store_error)
    }

    pub fn follow_newest_holds_delivery(&self, agent: &str) -> Result<bool, CoreStoreError> {
        self.follow_newest_attempt(agent)
            .map(|attempt| attempt.is_some_and(|attempt| attempt.holds_delivery()))
    }

    pub fn follow_newest_due(&self, now: i64, limit: usize) -> Result<Vec<String>, CoreStoreError> {
        let known = self.follows_newest.0.load(Ordering::SeqCst);
        if known == 0 {
            return Ok(Vec::new());
        }
        let open = self
            .with_read(|conn| {
                conn.prepare_cached(
                    "SELECT o.agent_id, json_extract(o.observation_json,'$.follow_newest.retry_at_ms') AS at,
                       EXISTS(SELECT 1 FROM agent_move_freeze f WHERE f.agent_id=o.agent_id
                              UNION ALL SELECT 1 FROM runner_head_harness_switch s
                                WHERE s.agent_id=o.agent_id AND s.phase='open') AS paused
                     FROM runner_head_observation o JOIN agent a USING(agent_id)
                     WHERE a.terminal_reason IS NULL AND at IS NOT NULL ORDER BY at, o.agent_id",
                )?
                .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
                .collect::<rusqlite::Result<Vec<(String, i64, bool)>>>()
            })
            .map_err(store_error)?;
        if open.is_empty() {
            let _ = self.follows_newest.0.compare_exchange(
                known,
                0,
                Ordering::SeqCst,
                Ordering::SeqCst,
            );
        }
        Ok(open
            .into_iter()
            .filter(|(_, at, paused)| *at <= now && !paused)
            .take(limit)
            .map(|(agent, ..)| agent)
            .collect())
    }

    /// Remember a refusal only if it names the current local binding, never if
    /// another switch or move already owns that binding.
    pub fn request_follow_newest(
        &self,
        agent: &str,
        harness: &str,
        runner: &str,
        session: &str,
        epoch: i64,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.stage_head_check(
            agent,
            Attempt {
                harness: harness.into(),
                runner: runner.into(),
                session: session.into(),
                residence_epoch: epoch,
                phase: Phase::Find,
                retry_at_ms: now,
                retries: 0,
                started_at_ms: now,
                choice: None,
            },
            None,
        )
    }

    pub fn request_follow_newest_after_registration_change(
        &self,
        head: &crate::entorhinal_head_registration::HeadRegistration,
        expected_revision: i64,
        changed_revision: i64,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        let Some(runner) = head.runner.clone() else {
            return Ok(false);
        };
        self.stage_head_check(
            &head.agent_id,
            Attempt {
                harness: head.harness.clone(),
                runner,
                session: head.native_session.clone(),
                residence_epoch: head.residence_epoch,
                phase: Phase::CheckRollback,
                retry_at_ms: now,
                retries: 0,
                started_at_ms: now,
                choice: None,
            },
            Some((expected_revision, changed_revision)),
        )
    }

    fn stage_head_check(
        &self,
        agent: &str,
        attempt: Attempt,
        revision_change: Option<(i64, i64)>,
    ) -> Result<bool, CoreStoreError> {
        let requested = self.with_conn(|conn| {
            let tx = crate::board_generations::transaction_with_behavior(conn, TransactionBehavior::Immediate)?;
            let valid = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM runner_head_binding b JOIN agent a USING(agent_id)
                    JOIN machine_binding m ON m.machine_id=a.residence_machine_id AND m.binding_kind='local'
                  WHERE b.agent_id=?1 AND b.harness=?2 AND b.runner_module=?3 AND b.native_session=?4
                    AND a.residence_epoch=?5 AND a.residence_state='live' AND a.terminal_reason IS NULL
                    AND a.residence_harness=b.harness AND COALESCE(json_extract(a.residence_address_json,'$.session'),
                        json_extract(a.residence_address_json,'$.lineage'))=b.native_session
                    AND b.probe=0)",
                params![agent, attempt.harness, attempt.runner, attempt.session, attempt.residence_epoch],
                |r| r.get::<_, bool>(0),
            )?;
            if !valid || switch_harness::switch_is_open(&tx, agent)?
                || crate::agent_move::reserved(&tx, agent)? || load(&tx, agent)?.is_some()
            {
                return Ok(false);
            }
            if let Some((expected, changed)) = revision_change {
                // A registration revision that advanced during the request makes its refusal stale.
                if tx.execute(
                    "UPDATE entorhinal_head_registration SET changed_revision=?3
                     WHERE agent_id=?1 AND registration_revision=?2",
                    params![agent, expected, changed],
                )? != 1 {
                    return Ok(false);
                }
            }
            let now = attempt.started_at_ms;
            save(&tx, agent, Some(&attempt))?;
            crate::inbox::establish_agent_move_hold(&tx, agent, now)?;
            tx.commit_at(now)?;
            Ok(true)
        }).map_err(store_error)?;
        self.follows_newest.changed();
        Ok(requested)
    }

    /// The runner refused a Fonso's stream because its chat has left. That is often the
    /// first sign of it, before anybody writes to the Fonso. The stream is tried again and
    /// again, so this only writes once.
    pub fn note_chat_left(
        &self,
        binding: &RunnerHeadBinding,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        if self.follow_newest_attempt(&binding.agent_id)?.is_some() {
            return Ok(false);
        }
        let epoch = self.with_read(|conn| {
            conn.query_row(
                "SELECT residence_epoch FROM agent WHERE agent_id=?1",
                [&binding.agent_id],
                |row| row.get::<_, i64>(0),
            )
            .optional()
        })?;
        let Some(epoch) = epoch else {
            return Ok(false);
        };
        self.request_follow_newest(
            &binding.agent_id,
            &binding.harness,
            &binding.runner_module,
            &binding.native_session,
            epoch,
            now,
        )
    }

    pub fn postpone_follow_newest(
        &self,
        agent: &str,
        expected: &Attempt,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction_with_behavior(
                conn,
                TransactionBehavior::Immediate,
            )?;
            if load(&tx, agent)?.as_ref() != Some(expected) {
                return Ok(());
            }
            let mut next = expected.clone();
            let delay = 1_000_i64 << expected.retries.min(8);
            next.retries = next.retries.saturating_add(1);
            next.retry_at_ms = now.saturating_add(delay);
            save(&tx, agent, Some(&next))?;
            if now.saturating_sub(expected.started_at_ms) >= 15 * 60 * 1_000 {
                let told = if matches!(expected.phase, Phase::CheckRollback | Phase::UseNewer) {
                    Told::RollbackWaiting
                } else {
                    Told::StillOnItsWay
                };
                notice(&tx, agent, expected, told, now)?;
            }
            tx.commit_at(now)
        })
        .map_err(store_error)
    }

    /// Keep looking with the same hold, even if the binding already points to a chat that left.
    pub fn schedule_follow_newest_search(
        &self,
        agent: &str,
        expected: &Attempt,
        replacement_known: bool,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction_with_behavior(
                conn,
                TransactionBehavior::Immediate,
            )?;
            if !matches!(expected.phase, Phase::Find | Phase::Adopt)
                || !current(&tx, agent, expected)?
            {
                return Ok(());
            }
            let mut next = expected.clone();
            next.phase = Phase::Find;
            next.retries = 0;
            next.retry_at_ms = if replacement_known {
                now
            } else {
                now.saturating_add(60 * 60 * 1_000)
            };
            save(&tx, agent, Some(&next))?;
            if !replacement_known {
                notice(&tx, agent, &next, Told::NobodyNamesOne, now)?;
            }
            tx.commit_at(now)
        })
        .map_err(store_error)
    }

    /// Clear the inbox delivery hold when dropping an obsolete check. A move or switch in
    /// progress still needs that hold and will either replace the check or let it continue.
    pub fn forget_follow_newest(
        &self,
        agent: &str,
        expected: &Attempt,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        let changed = self
            .with_conn(|conn| {
                let tx = crate::board_generations::transaction_with_behavior(
                    conn,
                    TransactionBehavior::Immediate,
                )?;
                if load(&tx, agent)?.as_ref() != Some(expected)
                    || crate::agent_move::frozen(&tx, agent)?
                    || switch_harness::switch_is_open(&tx, agent)?
                {
                    return Ok(false);
                }
                save(&tx, agent, None)?;
                crate::entorhinal_head_registration::forget_registration_change(&tx, agent)?;
                switch_harness::clear_hold(&tx, agent, now)?;
                tx.commit_at(now)?;
                Ok(true)
            })
            .map_err(store_error)?;
        if changed {
            self.inbox_changed_for(&crate::inbox::InboxTarget::Head(agent.into()));
        }
        Ok(())
    }

    pub fn bind_follow_newest(
        &self,
        source: &RunnerHeadBinding,
        expected: &Attempt,
        destination: &RunnerHeadBinding,
        sends: &[(
            crate::inbox::FollowNewestSend,
            crate::inbox::FollowNewestReceipt,
        )],
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        use crate::agent_registry::{ResidenceHarness, ResidenceState};

        let agent = &source.agent_id;
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction_with_behavior(
                conn,
                TransactionBehavior::Immediate,
            )?;
            if source.agent_id != destination.agent_id
                || !matches!(
                    expected.phase,
                    Phase::Find | Phase::CheckRollback | Phase::UseNewer
                )
                || !expected.matches_binding(source)
                || expected.matches_binding(destination)
                || !current(&tx, agent, expected)?
                || crate::session_scope::bound_session_conflicts(
                    &tx,
                    agent,
                    &destination.harness,
                    &destination.native_session,
                )?
            {
                return Ok(false);
            }
            let Some(residence) = crate::agent_registry::load_agent(&tx, agent)?
                .and_then(|a| a.residence)
                .filter(|r| r.epoch == expected.residence_epoch && r.state == ResidenceState::Live)
            else {
                return Ok(false);
            };
            let mut next = residence.clone();
            next.harness = ResidenceHarness::parse(&destination.harness)
                .ok_or(rusqlite::Error::InvalidQuery)?;
            next.epoch = residence
                .epoch
                .checked_add(1)
                .ok_or(rusqlite::Error::InvalidQuery)?;
            next.address_json = switch_harness::runner_address(
                &destination.runner_module,
                &destination.harness,
                &destination.native_session,
                &destination.project_root,
            )
            .to_string();

            // Recheck the exact set under the writer. Closing a send and then
            // changing the binding must not admit a new, unprobed send between them.
            if !crate::inbox::apply_follow_newest_receipts(&tx, source, sends, now)? {
                return Ok(false);
            }
            if self
                .set_runner_head_residence_tx(
                    &tx,
                    agent,
                    Some(&residence),
                    &next,
                    now,
                    true,
                    false,
                )?
                .is_err()
                || !switch_harness::replace_switched_binding(&tx, source, destination, None, now)?
            {
                return Ok(false);
            }
            crate::session_scope::raise_head_epoch_to_wall_clock_tx(&tx, agent, now)?;
            crate::entorhinal_head_registration::clear_revisions(&tx, agent)?;
            save(
                &tx,
                agent,
                Some(&Attempt {
                    harness: destination.harness.clone(),
                    runner: destination.runner_module.clone(),
                    session: destination.native_session.clone(),
                    residence_epoch: next.epoch,
                    phase: Phase::Adopt,
                    retry_at_ms: now,
                    retries: 0,
                    started_at_ms: now,
                    choice: None,
                }),
            )?;
            tx.commit_at(now)?;
            Ok(true)
        })
        .map_err(store_error)
    }

    pub fn finish_follow_newest(
        &self,
        binding: &RunnerHeadBinding,
        expected: &Attempt,
        runner_generation: i64,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        let agent = &binding.agent_id;
        let changed = self.with_conn(|conn| {
            let tx = crate::board_generations::transaction_with_behavior(conn, TransactionBehavior::Immediate)?;
            if expected.phase != Phase::Adopt || !expected.matches_binding(binding)
                || binding.plan_identity.is_empty() || !current(&tx, agent, expected)?
                || !Self::mark_runner_head_tx(&tx, agent, &binding.plan_identity, "adopted_at_ms", now)?
            {
                return Ok(false);
            }
            tx.execute("UPDATE runner_head_binding SET host_started_at_ms=COALESCE(host_started_at_ms,?2),
                refresh_generation=MAX(refresh_generation,?3) WHERE agent_id=?1",
                params![agent, now, runner_generation])?;
            save(&tx, agent, None)?;
            switch_harness::clear_hold(&tx, agent, now)?;
            notice(&tx, agent, expected, Told::GoesOn, now)?;
            tx.commit_at(now)?;
            Ok(true)
        }).map_err(store_error)?;
        if changed {
            self.inbox_changed_for(&crate::inbox::InboxTarget::Head(agent.clone()));
        }
        Ok(changed)
    }

    pub fn pin_follow_newest_plan(
        &self,
        binding: &RunnerHeadBinding,
        expected: &Attempt,
        guard: Option<&crate::catalog_plan::Guard>,
        routes: Option<crate::runner_head_typed::RouteProjection>,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        let plan =
            crate::runner_head_typed::PreparedPlan::new(&binding.plan_identity, &binding.plan)
                .map_err(store_error)?
                .with_route_projection(routes);
        let agent = &binding.agent_id;
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction_with_behavior(
                conn,
                TransactionBehavior::Immediate,
            )?;
            if expected.phase != Phase::Adopt
                || !expected.matches_binding(binding)
                || !current(&tx, agent, expected)?
            {
                return Ok(false);
            }
            let projection = self.read_catalog_projection();
            if let Some(guard) = guard {
                if !self.check_catalog_plan(&tx, agent, guard, *projection)? {
                    return Ok(false);
                }
            }
            if tx.execute(
                "UPDATE runner_head_binding SET plan_json=?2, plan_identity=?3, updated_at_ms=?4
                 WHERE agent_id=?1 AND harness=?5 AND runner_module=?6 AND native_session=?7
                   AND plan_identity='' AND adopted_at_ms IS NULL",
                params![
                    agent,
                    plan.full_json(),
                    binding.plan_identity,
                    now,
                    binding.harness,
                    binding.runner_module,
                    binding.native_session
                ],
            )? != 1
            {
                return Ok(false);
            }
            crate::runner_head_typed::initialize_admission_conn(&tx, agent, Some(false), &plan)?;
            if let Some(guard) = guard {
                crate::catalog_plan::apply(&tx, agent, 0, 0, guard, now)?;
            }
            tx.commit_at(now)?;
            Ok(true)
        })
        .map_err(store_error)
    }

    pub fn unpin_follow_newest_plan(
        &self,
        binding: &RunnerHeadBinding,
        expected: &Attempt,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction_with_behavior(
                conn,
                TransactionBehavior::Immediate,
            )?;
            if !current(&tx, &binding.agent_id, expected)? {
                return Ok(());
            }
            tx.execute(
                "UPDATE runner_head_binding SET plan_json='null',plan_identity='',updated_at_ms=?3
                        WHERE agent_id=?1 AND plan_identity=?2 AND adopted_at_ms IS NULL",
                params![binding.agent_id, binding.plan_identity, now],
            )?;
            tx.commit_at(now)
        })
        .map_err(store_error)
    }
}

fn current(conn: &Connection, agent: &str, expected: &Attempt) -> rusqlite::Result<bool> {
    Ok(load(conn, agent)?.as_ref() == Some(expected)
        && !switch_harness::switch_is_open(conn, agent)?
        && !crate::agent_move::reserved(conn, agent)?
        && !crate::entorhinal_residence::not_held_here(conn, agent)?
        && conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM runner_head_binding b JOIN agent a USING(agent_id)
               JOIN machine_binding m ON m.machine_id=a.residence_machine_id AND m.binding_kind='local'
             WHERE b.agent_id=?1 AND b.harness=?2 AND b.runner_module=?3 AND b.native_session=?4
               AND a.residence_epoch=?5 AND a.residence_state='live' AND a.terminal_reason IS NULL
               AND a.residence_harness=b.harness AND COALESCE(json_extract(a.residence_address_json,'$.session'),
                   json_extract(a.residence_address_json,'$.lineage'))=b.native_session)",
            params![agent, expected.harness, expected.runner, expected.session, expected.residence_epoch],
            |r| r.get::<_, bool>(0),
        )?)
}

enum Told {
    GoesOn,
    StillOnItsWay,
    NobodyNamesOne,
    RollbackWaiting,
    NewerGone,
}

/// Each of them once for one stay of the Fonso.
fn notice(
    conn: &Connection,
    agent: &str,
    attempt: &Attempt,
    told: Told,
    now: i64,
) -> rusqlite::Result<()> {
    let name = crate::user_notice::system::agent_name(conn, agent)?;
    let (kind, state) = match told {
        Told::GoesOn => ("followed-newest-chat", "goes_on"),
        Told::StillOnItsWay => ("newest-chat-wait", "not_yet"),
        Told::NobodyNamesOne => ("no-newest-chat", "not_found"),
        Told::RollbackWaiting => ("newest-chat-rollback-wait", "not_known"),
        Told::NewerGone => ("newest-chat-choice-gone", "newer_gone"),
    };
    crate::user_notice::send_system_notice_content_conn(
        conn,
        Some(agent),
        &format!("{kind}:{agent}:{}", attempt.residence_epoch),
        || {
            FonsoNewestChat {
                fonso: Thing::new(agent, &name),
                state,
            }
            .content()
        },
        || now,
    )
}
