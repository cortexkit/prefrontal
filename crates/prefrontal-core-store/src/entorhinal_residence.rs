//! Entorhinal's computer claim is independent of the local runner residence.

use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};

use crate::{
    agent_registry::{list_nonterminal_flips, LocalMachineIdSource},
    AlfonsoCoreStore, CoreStoreError,
};

#[cfg(test)]
mod tests;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EntorhinalResidence {
    pub agent_id: String,
    pub status: String,
    pub holder: Option<String>,
    pub holder_box: Option<String>,
    pub holder_name: Option<String>,
    pub epoch: i64,
    pub observed_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WaitingModule {
    pub module: String,
    pub since_ms: i64,
    pub reason: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detail: Option<WaitingModuleDetail>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct WaitingModuleDetail {
    pub code: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

/// The computer in the agent's last accepted location from Entorhinal, not a live check.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct HoldingComputer {
    pub id: String,
    pub name: String,
}

impl HoldingComputer {
    fn from_claim(status: Option<&str>, id: Option<&str>, name: Option<&str>) -> Option<Self> {
        if !matches!(status, Some("held_here" | "held_elsewhere")) {
            return None;
        }
        let id = id.filter(|id| id.len() == 32 && id.bytes().all(|b| b.is_ascii_hexdigit()))?;
        Some(Self {
            id: id.to_ascii_lowercase(),
            name: known_computer_name(name)?.to_owned(),
        })
    }

    pub(crate) fn from_row(
        row: &rusqlite::Row<'_>,
        start: usize,
    ) -> rusqlite::Result<Option<Self>> {
        Ok(Self::from_claim(
            row.get::<_, Option<String>>(start)?.as_deref(),
            row.get::<_, Option<String>>(start + 1)?.as_deref(),
            row.get::<_, Option<String>>(start + 2)?.as_deref(),
        ))
    }
}

fn known_computer_name(name: Option<&str>) -> Option<&str> {
    name.map(str::trim)
        .filter(|name| !name.is_empty() && !name.eq_ignore_ascii_case("This machine"))
}

impl EntorhinalResidence {
    pub fn holding_computer(&self) -> Option<HoldingComputer> {
        HoldingComputer::from_claim(
            Some(&self.status),
            self.holder_box.as_deref(),
            self.holder_name.as_deref(),
        )
    }

    pub fn local_computer_name(&self) -> Option<&str> {
        (self.status == "held_here")
            .then(|| known_computer_name(self.holder_name.as_deref()))
            .flatten()
    }
}

#[derive(Clone, Copy)]
pub enum LivenessResidence {
    Here,
    Away,
    Handover,
}

#[derive(Debug, PartialEq, Eq)]
pub struct RemoteHeadRetirement {
    pub agent_id: String,
    pub harness: String,
    pub session: String,
    pub runner: Option<String>,
    pub end_recorded: bool,
    pub local_box: String,
    pub holder_box: Option<String>,
    pub claim_epoch: i64,
    residence_epoch: i64,
}

pub enum RemoteHeadEnd {
    Ended { ended_at_ms: Option<i64> },
    NotFound,
    RunnerMismatch,
}

// A move that is still running manages its source and destination sessions.
// Only retire the local residence once the move is no longer in progress.
const RETIRING_HEADS: &str = concat!(
    "
    FROM agent a JOIN entorhinal_residence c ON c.agent_id = a.agent_id
    JOIN machine_binding m ON m.machine_id = a.residence_machine_id AND m.binding_kind = 'local'
    WHERE m.machine_id = ?2 AND c.epoch > 0 AND (
        (?3 AND c.status = 'archived' AND c.holder IS NULL AND c.holder_box IS NULL) OR
        (NOT ?3 AND c.status = 'held_elsewhere'
         AND length(c.holder_box) = 32 AND length(CAST(c.holder_box AS BLOB)) = 32
         AND c.holder_box NOT GLOB '*[^0-9a-fA-F]*'
         AND lower(c.holder_box) <> m.machine_id AND lower(COALESCE(c.holder, '')) <> m.machine_id))
      AND a.terminal_reason IS NULL
      AND a.role IN ",
    crate::agent_registry::head_roles_sql!(),
    " AND a.residence_state = 'live'
      AND NOT EXISTS (SELECT 1 FROM agent_move_incoming_fence f WHERE f.agent_id=a.agent_id)
      AND NOT EXISTS (SELECT 1 FROM agent_move_freeze f WHERE f.agent_id=a.agent_id)
      AND NOT EXISTS (SELECT 1 FROM residence_flip f WHERE f.agent_id = a.agent_id
          AND f.phase NOT IN ('completed', 'quarantined', 'failed'))"
);

fn head_retirements(
    connection: &Connection,
    agent_id: Option<&str>,
    local_box: &str,
    archived: bool,
) -> rusqlite::Result<Vec<RemoteHeadRetirement>> {
    connection.prepare(&format!("
        WITH current AS (
            SELECT a.agent_id, a.residence_harness AS harness, a.residence_epoch,
                CASE WHEN json_valid(a.residence_address_json)
                    THEN json_extract(a.residence_address_json, '$.session') END AS session,
                c.epoch AS claim_epoch, lower(c.holder_box) AS holder_box, m.machine_id AS local_box
            {RETIRING_HEADS} AND (?1 IS NULL OR a.agent_id = ?1)
        ), binding AS (
            SELECT h.*, COALESCE(r.runner, b.runner_module,
                CASE WHEN h.harness = 'broca' THEN 'broca' END) AS runner,
                r.registered_at_ms
            FROM current h
            LEFT JOIN entorhinal_head_registration r ON r.agent_id = h.agent_id
                AND r.harness = h.harness AND r.native_session = h.session AND r.may_have_registered = 1
            LEFT JOIN runner_head_binding b ON b.agent_id = h.agent_id
                AND b.harness = h.harness AND b.native_session = h.session
            WHERE typeof(h.session) = 'text' AND length(h.session) > 0 AND NOT EXISTS (SELECT 1 FROM agent other
                WHERE other.agent_id <> h.agent_id AND other.terminal_reason IS NULL
                  AND other.residence_harness = h.harness
                  AND CASE WHEN json_valid(other.residence_address_json)
                      THEN json_extract(other.residence_address_json, '$.session') END = h.session)
        )
        SELECT b.agent_id, b.harness, b.session, b.runner, b.residence_epoch, b.claim_epoch,
            EXISTS (SELECT 1 FROM entorhinal_head_session_end e WHERE e.agent_id = b.agent_id
                AND e.harness = b.harness AND e.native_session = b.session AND e.runner = COALESCE(b.runner, '')
                AND e.residence_epoch = b.residence_epoch AND e.outcome IS NOT NULL
                 AND COALESCE(b.registered_at_ms, 0) <= COALESCE(e.last_attempt_at_ms, 0)),
            b.local_box, b.holder_box
        FROM binding b ORDER BY b.agent_id"))?.query_map(params![agent_id, local_box, archived], |row| Ok(RemoteHeadRetirement {
            agent_id: row.get(0)?, harness: row.get(1)?, session: row.get(2)?, runner: row.get(3)?,
            residence_epoch: row.get(4)?, claim_epoch: row.get(5)?, end_recorded: row.get(6)?,
            local_box: row.get(7)?, holder_box: row.get(8)?,
        }))?.collect()
}

/// The name last seen for each computer that holds an agent, by computer id.
pub(crate) fn computer_names(
    connection: &Connection,
) -> rusqlite::Result<std::collections::BTreeMap<String, String>> {
    let mut rows = connection.prepare_cached(
        "SELECT status,holder_box,holder_name FROM entorhinal_residence
         WHERE holder_box IS NOT NULL ORDER BY observed_at_ms",
    )?;
    let mut names = std::collections::BTreeMap::new();
    for computer in rows.query_map([], |row| HoldingComputer::from_row(row, 0))? {
        if let Some(computer) = computer? {
            names.insert(computer.id, computer.name);
        }
    }
    Ok(names)
}

pub(crate) fn held_elsewhere(connection: &Connection, agent_id: &str) -> rusqlite::Result<bool> {
    connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM entorhinal_residence WHERE agent_id=?1 AND status='held_elsewhere')",
        [agent_id],
        |row| row.get(0),
    )
}

pub(crate) fn claim_held_here(conn: &Connection, agent: &str) -> rusqlite::Result<bool> {
    let claimed = conn.prepare_cached(
        "SELECT EXISTS(SELECT 1 FROM entorhinal_residence e JOIN agent a USING (agent_id)
         WHERE e.agent_id=?1 AND e.status='held_here' AND e.epoch>0 AND COALESCE(e.moving,0)=0
           AND a.terminal_reason IS NULL AND a.role IN ('assistant','head','hiree','workspace_head'))"
    )?.query_row([agent], |row| row.get::<_, bool>(0))?;
    Ok(claimed && !not_held_here(conn, agent)?)
}

pub(crate) fn away(connection: &Connection, agent_id: &str) -> rusqlite::Result<bool> {
    connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM entorhinal_residence WHERE agent_id=?1 AND status IN ('held_elsewhere','archived'))",
        [agent_id],
        |row| row.get(0),
    )
}

/// Whether this computer does not hold `agent_id`: Entorhinal places it on
/// another computer or in an archive, a move onto this computer has not
/// finished adopting it, or a finished move away left a tombstone naming its
/// destination or archive.
pub(crate) fn not_held_here(connection: &Connection, agent_id: &str) -> rusqlite::Result<bool> {
    Ok(away(connection, agent_id)?
        || crate::agent_move::reserved(connection, agent_id)?
        || crate::agent_move::destination(connection, agent_id)?.is_some())
}

// A residence claim can match the current address or any of the retained
// session identities used by a runner. Keep single and batch reads in sync.
// A head that moved away stays away while it comes back: Entorhinal already
// names this computer then, but waits until its old session here is gone.
macro_rules! select_session_away {
    ($requested:literal, $order:literal) => {
        concat!(
            "WITH requested(harness,session,ordinal) AS (", $requested, ")
             SELECT EXISTS(SELECT 1 FROM (
                SELECT agent_id FROM entorhinal_residence WHERE status IN ('held_elsewhere','archived')
                UNION SELECT agent_id FROM agent_move_tombstone) e WHERE (
                EXISTS(SELECT 1 FROM agent a WHERE a.agent_id=e.agent_id AND a.residence_harness=q.harness AND json_extract(a.residence_address_json,'$.session')=q.session)
                OR EXISTS(SELECT 1 FROM runner_head_binding b WHERE b.agent_id=e.agent_id AND b.harness=q.harness AND b.native_session=q.session)
                OR EXISTS(SELECT 1 FROM entorhinal_head_registration r WHERE r.agent_id=e.agent_id AND r.harness=q.harness AND r.native_session=q.session)
                OR EXISTS(SELECT 1 FROM entorhinal_head_session_end s WHERE s.agent_id=e.agent_id
                    AND s.harness=q.harness AND s.native_session=q.session AND s.outcome IS NOT NULL)))
             FROM requested q", $order
        )
    };
}

fn sessions_away(
    connection: &Connection,
    sessions: &[(&str, &str)],
) -> rusqlite::Result<Vec<bool>> {
    if sessions.is_empty() {
        return Ok(Vec::new());
    }
    let sessions = serde_json::to_string(sessions)
        .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
    connection
        .prepare_cached(select_session_away!(
            "SELECT json_extract(value,'$[0]'),json_extract(value,'$[1]'),key FROM json_each(?1)",
            " ORDER BY q.ordinal"
        ))?
        .query_map([sessions], |row| row.get(0))?
        .collect()
}

impl AlfonsoCoreStore {
    /// Whether this computer holds `agent_id`, by the same test inbox delivery
    /// uses for heads. Agents with no residence observation count as held here.
    pub fn agent_held_here(&self, agent_id: &str) -> Result<bool, CoreStoreError> {
        self.with_read(|connection| not_held_here(connection, agent_id).map(|away| !away))
            .map_err(|error| CoreStoreError::new(error.to_string()))
    }

    pub fn entorhinal_session_away(
        &self,
        harness: &str,
        session: &str,
    ) -> Result<bool, CoreStoreError> {
        self.with_read(|connection| {
            connection
                .prepare_cached(select_session_away!("VALUES (?1,?2,0)", ""))?
                .query_row(params![harness, session], |row| row.get(0))
        })
    }

    /// Read all requested `(harness, session)` pairs in one snapshot, returning
    /// one away decision per pair in the same order as the request.
    pub fn entorhinal_sessions_away(
        &self,
        sessions: &[(&str, &str)],
    ) -> Result<Vec<bool>, CoreStoreError> {
        if sessions.is_empty() {
            return Ok(Vec::new());
        }
        self.with_read(|connection| sessions_away(connection, sessions))
    }

    /// Read handovers and away claims in one snapshot, in request order.
    pub fn session_liveness_residences(
        &self,
        sessions: &[(&str, &str)],
    ) -> Result<Vec<LivenessResidence>, CoreStoreError> {
        if sessions.is_empty() {
            return Ok(Vec::new());
        }
        self.with_read(|connection| {
            let Ok(flips) = list_nonterminal_flips(connection) else {
                // A missing flip list must not make an idle session safe to move.
                return Ok(vec![LivenessResidence::Handover; sessions.len()]);
            };
            let mut decisions = vec![LivenessResidence::Handover; sessions.len()];
            let (indices, unflipped): (Vec<_>, Vec<_>) = sessions
                .iter()
                .copied()
                .enumerate()
                .filter(|&(_, (harness, session))| {
                    !flips.iter().any(|flip| flip.has_session(harness, session))
                })
                .unzip();
            for (index, away) in indices
                .into_iter()
                .zip(sessions_away(connection, &unflipped)?)
            {
                decisions[index] = if away {
                    LivenessResidence::Away
                } else {
                    LivenessResidence::Here
                };
            }
            Ok(decisions)
        })
    }

    /// Follow live heads and shared-room members unless the local registry
    /// marks them terminal. A mirror need not have an agent row for a member.
    pub fn entorhinal_residence_agents(&self) -> Result<Vec<String>, CoreStoreError> {
        self.with_read(|connection| {
            let head_role = crate::inbox::HEAD_ROLE_SQL;
            connection
                .prepare(&format!(
                    "SELECT agent_id FROM agent
                WHERE {head_role} AND terminal_reason IS NULL
                UNION SELECT m.agent_id FROM room_members m JOIN rooms r USING(room_id)
                WHERE r.hub_mode IN ('seeding','hub') AND m.agent_id IS NOT NULL
                  AND NOT EXISTS (SELECT 1 FROM agent a
                    WHERE a.agent_id=m.agent_id AND a.terminal_reason IS NOT NULL)
                ORDER BY agent_id",
                ))?
                .query_map([], |row| row.get(0))?
                .collect()
        })
        .map_err(|error| CoreStoreError::new(error.to_string()))
    }

    /// Do not carry full-read completeness across process starts or watch gaps.
    pub fn set_entorhinal_residence_current(&self, current: bool) {
        self.entorhinal_residence_current
            .store(current, std::sync::atomic::Ordering::Release);
    }

    pub fn entorhinal_residence_is_current(&self) -> bool {
        self.entorhinal_residence_current
            .load(std::sync::atomic::Ordering::Acquire)
    }

    /// Keep the last holders, but do not display waits without a fresh read.
    pub fn invalidate_waiting_modules(&self) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            conn.execute(
                "UPDATE entorhinal_residence SET waiting_modules_known=0, waiting_modules_json=NULL WHERE waiting_modules_known",
                [],
            )?;
            Ok(())
        })
    }

    pub fn entorhinal_held_elsewhere(&self, agent_id: &str) -> Result<bool, CoreStoreError> {
        self.with_read(|connection| held_elsewhere(connection, agent_id))
            .map_err(|error| CoreStoreError::new(error.to_string()))
    }

    pub fn entorhinal_residence(
        &self,
        agent_id: &str,
    ) -> Result<Option<EntorhinalResidence>, CoreStoreError> {
        self.with_read(|connection| {
            connection.query_row("SELECT agent_id,status,holder,holder_name,epoch,observed_at_ms,holder_box FROM entorhinal_residence WHERE agent_id=?1", [agent_id], |row| Ok(EntorhinalResidence {
                agent_id: row.get(0)?, status: row.get(1)?, holder: row.get(2)?, holder_name: row.get(3)?, epoch: row.get(4)?, observed_at_ms: row.get(5)?, holder_box: row.get(6)?,
            })).optional()
        }).map_err(|error| CoreStoreError::new(error.to_string()))
    }

    /// The name Agents and Projects has for this computer, read off the agents
    /// held here. `None` while it holds none.
    pub fn local_computer_name(&self) -> Result<Option<String>, CoreStoreError> {
        self.with_read(|connection| {
            let mut names = connection.prepare_cached(
                "SELECT holder_name FROM entorhinal_residence WHERE status='held_here'
                 ORDER BY observed_at_ms DESC",
            )?;
            for name in names.query_map([], |row| row.get::<_, Option<String>>(0))? {
                if let Some(name) = known_computer_name(name?.as_deref()) {
                    return Ok(Some(name.to_owned()));
                }
            }
            Ok(None)
        })
        .map_err(|error| CoreStoreError::new(error.to_string()))
    }

    /// Clear cached holders for agents omitted from a successful `where_many`
    /// reply or confirmed deleted so stale claims cannot admit hand-offs.
    pub fn clear_entorhinal_residence_claims<'a>(
        &self,
        agents: impl Iterator<Item = &'a str>,
    ) -> Result<bool, CoreStoreError> {
        let agents: Vec<_> = agents.collect();
        if agents.is_empty() {
            return Ok(false);
        }
        let agents = serde_json::json!(agents).to_string();
        self.with_conn(|connection| {
            connection
                .execute(
                    "DELETE FROM entorhinal_residence WHERE agent_id IN (SELECT value FROM json_each(?1))",
                    [agents],
                )
                .map(|count| count > 0)
        })
    }

    pub fn remote_head_retirements(&self) -> Result<Vec<RemoteHeadRetirement>, CoreStoreError> {
        self.head_retirements(false)
    }

    pub fn archived_head_retirements(&self) -> Result<Vec<RemoteHeadRetirement>, CoreStoreError> {
        self.head_retirements(true)
    }

    fn head_retirements(
        &self,
        archived: bool,
    ) -> Result<Vec<RemoteHeadRetirement>, CoreStoreError> {
        let LocalMachineIdSource::Daemon(local_box) = self.local_machine_id_source() else {
            return Ok(Vec::new());
        };
        self.with_read(|connection| head_retirements(connection, None, &local_box, archived))
            .map_err(|error| CoreStoreError::new(error.to_string()))
    }

    pub fn remote_head_retirement_is_current(
        &self,
        head: &RemoteHeadRetirement,
    ) -> Result<bool, CoreStoreError> {
        self.with_read(|connection| {
            if crate::replaced_computer::active(connection)? {
                return Ok(false);
            }
            self.remote_head_retirement_matches(connection, head)
        })
        .map_err(|error| CoreStoreError::new(error.to_string()))
    }

    fn remote_head_retirement_matches(
        &self,
        connection: &Connection,
        head: &RemoteHeadRetirement,
    ) -> rusqlite::Result<bool> {
        if self.local_machine_id_source() != LocalMachineIdSource::Daemon(head.local_box.clone()) {
            return Ok(false);
        }
        let current = head_retirements(
            connection,
            Some(&head.agent_id),
            &head.local_box,
            head.holder_box.is_none(),
        )?;
        Ok(matches!(current.as_slice(), [candidate] if candidate == head))
    }

    /// Keep the end receipt and clear the residence together. A new claim or
    /// local flip may have replaced the candidate while the end was in flight.
    pub fn finish_remote_head_retirement(
        &self,
        head: &RemoteHeadRetirement,
        end: Option<RemoteHeadEnd>,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|connection| {
            let tx = crate::board_generations::transaction(connection)?;
            if !self.remote_head_retirement_matches(&tx, head)? {
                return Ok(false);
            }
            if let Some(end) = end {
                let (outcome, ended_at_ms) = match end {
                    RemoteHeadEnd::Ended { ended_at_ms } => ("ended", ended_at_ms),
                    RemoteHeadEnd::NotFound => ("not_found", None),
                    RemoteHeadEnd::RunnerMismatch => ("runner_mismatch", None),
                };
                tx.execute("INSERT INTO entorhinal_head_session_end
                    (agent_id,residence_epoch,harness,native_session,runner,queued_at_ms,
                     outcome,ended_at_ms,attempts,last_attempt_at_ms)
                    VALUES (?1,?2,?3,?4,COALESCE(?5,''),?6,?7,?8,1,?6)
                    ON CONFLICT DO UPDATE SET outcome=excluded.outcome,ended_at_ms=excluded.ended_at_ms,
                        attempts=attempts+1,last_attempt_at_ms=excluded.last_attempt_at_ms,
                        last_error=NULL,retry_due_at_ms=NULL",
                    params![head.agent_id,head.residence_epoch,head.harness,head.session,head.runner,
                        now,outcome,ended_at_ms])?;
            } else if !head.end_recorded {
                return Ok(false);
            }
            if let Some(holder_box) = &head.holder_box {
                tx.execute("UPDATE entorhinal_head_session_end SET released_at_ms=?6,
                release_reason='held_elsewhere',release_holder_box=?7
                WHERE agent_id=?1 AND residence_epoch=?2 AND harness=?3 AND native_session=?4 AND runner=COALESCE(?5,'')",
                params![head.agent_id,head.residence_epoch,head.harness,head.session,head.runner,now,holder_box])?;
            }
            // A same-session adoption may reuse the local residence epoch. It
            // still needs to register again, even if its prior receipt matches.
            tx.execute("UPDATE entorhinal_head_registration SET registered_at_ms=NULL,retry_due_at_ms=NULL,
                    registration_revision=NULL,changed_revision=NULL
                WHERE agent_id=?1 AND harness=?2 AND native_session=?3",
                params![head.agent_id,head.harness,head.session])?;
            crate::ask::supervisor::escalate_all(&tx, &head.agent_id, now)?;
            crate::inbox::head_catalog::retire_head(&tx, &head.agent_id, now)?;
            crate::runner_head_session_hold::forget(&tx, &head.agent_id)?;
            crate::inbox::restart_cut::retire_head(&tx, &head.agent_id, now)?;
            tx.execute("UPDATE agent_residence SET residence_machine_id=NULL,residence_harness=NULL,
                residence_address_json=NULL,residence_epoch=NULL,residence_state=NULL,updated_at_ms=?2
                WHERE agent_id=?1", params![head.agent_id,now])?;
            let reason = if head.holder_box.is_some() { "head_moved" } else { "agent_archived" };
            crate::head_reader::forget_head(&tx, &head.agent_id, reason, now)?;
            crate::restored::forget_head_folder(&tx, &head.agent_id)?;
            crate::runner_head::switch_harness::close_restored_switch(&tx, &head.agent_id, now)?;
            crate::session_scope::refresh_agent_scope_tx(&tx, &head.agent_id, now)?;
            tx.commit_at(now)?;
            Ok(true)
        }).map_err(|error| CoreStoreError::new(error.to_string()))
    }

    /// Only Entorhinal epochs order these observations. Unknown verdicts cannot
    /// erase a known claim, even if they arrive with a higher epoch.
    pub fn record_entorhinal_residence(
        &self,
        claim: &EntorhinalResidence,
    ) -> Result<bool, CoreStoreError> {
        self.record_entorhinal_residence_with_move_state(claim, None)
    }

    pub fn record_entorhinal_residence_with_move_state(
        &self,
        claim: &EntorhinalResidence,
        moving: Option<bool>,
    ) -> Result<bool, CoreStoreError> {
        self.record_entorhinal_residence_batch(std::iter::once((claim, moving, None, false)))
            .map(|recorded| recorded[0])
    }

    /// Record one read chunk together, returning whether each claim was accepted
    /// in input order. An accepted re-read still refreshes `observed_at_ms`.
    /// `None` for waiting modules means the caller didn't read the list. An
    /// empty slice is an explicit observation that no modules are waiting.
    /// The last value says that no move or archive wrote the claim. Such a claim
    /// on this computer, above the one a Fonso left it with, means that the
    /// person took the Fonso back from a lost computer.
    pub fn record_entorhinal_residence_batch<'a>(
        &self,
        claims: impl Iterator<
            Item = (
                &'a EntorhinalResidence,
                Option<bool>,
                Option<&'a [WaitingModule]>,
                bool,
            ),
        >,
    ) -> Result<Vec<bool>, CoreStoreError> {
        let mut claims = claims.peekable();
        if claims.peek().is_none() {
            return Ok(Vec::new());
        }
        self.with_conn(|connection| {
            let tx = rusqlite::Transaction::new_unchecked(connection, rusqlite::TransactionBehavior::Immediate)?;
            let recorded = {
                let mut upsert = tx.prepare_cached("INSERT INTO entorhinal_residence (agent_id,status,holder,holder_name,epoch,observed_at_ms,holder_box,moving,waiting_modules_json,waiting_modules_known)
                    VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,COALESCE(?10,0)) ON CONFLICT(agent_id) DO UPDATE SET
                    status=excluded.status,holder=excluded.holder,holder_name=excluded.holder_name,holder_box=excluded.holder_box,
                    epoch=excluded.epoch,observed_at_ms=excluded.observed_at_ms,moving=excluded.moving,
                    waiting_modules_json=CASE WHEN excluded.status='held_here' THEN
                        COALESCE(excluded.waiting_modules_json, CASE WHEN entorhinal_residence.status='held_here'
                            AND excluded.epoch=entorhinal_residence.epoch THEN entorhinal_residence.waiting_modules_json END)
                    END,
                    waiting_modules_known=CASE WHEN ?10 IS NOT NULL THEN excluded.waiting_modules_known
                        WHEN excluded.status=entorhinal_residence.status AND excluded.epoch=entorhinal_residence.epoch
                        THEN entorhinal_residence.waiting_modules_known ELSE 0 END
                    WHERE excluded.epoch >= entorhinal_residence.epoch
                      AND (excluded.status <> 'unknown' OR entorhinal_residence.status='unknown')")?;
                let mut recorded = Vec::new();
                for (claim, moving, waiting_modules, without_move) in claims {
                    let status = match claim.status.as_str() {
                        "held_here" | "held_elsewhere" | "unclaimed" | "archived" => claim.status.as_str(),
                        _ => "unknown",
                    };
                    let waiting_modules_known = waiting_modules.map(|_| status != "unknown");
                    let waiting_modules_json = waiting_modules.filter(|_| status == "held_here")
                        .map(|modules| {
                            let mut modules = modules.iter().collect::<Vec<_>>();
                            modules.sort_by(|a, b| a.module.cmp(&b.module));
                            serde_json::to_string(&modules).expect("waiting module entries serialize to JSON")
                        });
                    let changed = upsert.execute(params![claim.agent_id,status,claim.holder,claim.holder_name,
                        claim.epoch,claim.observed_at_ms,claim.holder_box,moving,waiting_modules_json,waiting_modules_known])? != 0;
                    if changed && status == "held_here" && moving == Some(false) {
                        tx.prepare_cached("UPDATE catalog_use_state SET after_residence=0 WHERE agent_id=?1 AND after_residence")?
                            .execute([&claim.agent_id])?;
                        if without_move {
                            self.end_departure_on_take(&tx, &claim.agent_id, claim.epoch, claim.observed_at_ms)?;
                        }
                    }
                    recorded.push(changed);
                }
                recorded
            };
            tx.commit()?;
            Ok(recorded)
        }).map_err(|error| CoreStoreError::new(error.to_string()))
    }
}
