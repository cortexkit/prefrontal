//! Short operator-app grants. Ended leases are kept briefly for audit, then
//! the periodic retention pass deletes them; live leases are never touched.

use rusqlite::{params, Connection};
use serde::{Deserialize, Serialize};

use crate::{runner_head::RunnerHeadBinding, AlfonsoCoreStore, CoreStoreError};

pub const LEASE_MS: i64 = 10 * 60 * 1000;

#[cfg(test)]
mod tests {
    use super::*;

    /// A hired head reads its own runner session like a project head: the
    /// reader grant admits it.
    #[test]
    fn a_hired_runner_head_is_granted_a_reader() {
        let scratch = crate::ScratchDir::new("head-reader-hiree");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "head-reader-hiree",
            scratch.join("store.db").to_string_lossy(),
        ))
        .unwrap()
        .with_test_scratch(scratch);
        let binding = RunnerHeadBinding {
            agent_id: "agent_hired".into(),
            runner_module: "thalamus-harness".into(),
            harness: "opencode".into(),
            native_session: "ses_hired".into(),
            project_root: "/work/project".into(),
            model: serde_json::json!({"provider": "anthropic", "model": "claude"}),
            plan: serde_json::json!({"identity": "plan-a"}),
            plan_identity: "plan-a".into(),
            host_started_at_ms: None,
            adopted_at_ms: None,
        };
        store
            .register_inbox_test_head(&binding.agent_id, &binding.harness, &binding.native_session)
            .unwrap();
        store
            .with_board_write_for_test(|c| {
                c.execute(
                    "UPDATE agent SET role='hiree' WHERE agent_id=?1",
                    [&binding.agent_id],
                )
            })
            .unwrap();
        store.record_runner_head_plan(&binding, 1).unwrap();
        assert!(store
            .mark_runner_head_adopted(&binding.agent_id, &binding.plan_identity, 2)
            .unwrap());
        let lease = store
            .head_reader_grant(
                &binding.agent_id,
                "reader",
                AppRoute::Phone,
                10,
                &binding.runner_module,
                &binding.native_session,
                1,
            )
            .unwrap();
        assert!(lease.is_some(), "a hired head's reader is refused");
    }
}

#[derive(Debug, Default, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Purpose {
    #[default]
    Read,
    VoiceFront,
}
impl Purpose {
    pub fn is_read(&self) -> bool {
        *self == Self::Read
    }
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Read => "read",
            Self::VoiceFront => "voice_front",
        }
    }
    pub fn lifetime_ms(self) -> i64 {
        match self {
            Self::Read => LEASE_MS,
            Self::VoiceFront => 2 * 60 * 1000,
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum AppRoute {
    Phone,
    Desktop,
}
impl AppRoute {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Phone => "phone",
            Self::Desktop => "desktop",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Lease {
    pub lease_id: i64,
    pub agent_id: String,
    pub reader_module: String,
    #[serde(default, skip_serializing_if = "Purpose::is_read")]
    pub purpose: Purpose,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub call_id: Option<String>,
    pub app_route: String,
    pub granted_at: i64,
    pub last_renewed_at: Option<i64>,
    pub renewal_count: i64,
    pub expires_at: i64,
    pub ended_at: Option<i64>,
    pub end_reason: Option<String>,
    pub ended_route: Option<String>,
    pub revoked_on_runner: bool,
}

const COLUMNS: &str = "lease_id,agent_id,reader_module,app_route,granted_at,last_renewed_at,renewal_count,expires_at,ended_at,end_reason,ended_route,revoked_on_runner,purpose,call_id";
fn row(r: &rusqlite::Row<'_>) -> rusqlite::Result<Lease> {
    Ok(Lease {
        lease_id: r.get(0)?,
        agent_id: r.get(1)?,
        reader_module: r.get(2)?,
        app_route: r.get(3)?,
        granted_at: r.get(4)?,
        last_renewed_at: r.get(5)?,
        renewal_count: r.get(6)?,
        expires_at: r.get(7)?,
        ended_at: r.get(8)?,
        end_reason: r.get(9)?,
        ended_route: r.get(10)?,
        revoked_on_runner: r.get(11)?,
        purpose: if r.get::<_, String>(12)? == "voice_front" {
            Purpose::VoiceFront
        } else {
            Purpose::Read
        },
        call_id: r.get(13)?,
    })
}

// Match the recorded session, not the residence epoch: a hold or a new epoch
// can invalidate a lease without removing the session from the runner.
const CURRENT_READER_RUNNER: &str = "EXISTS (
    SELECT 1 FROM runner_head_binding b JOIN agent a ON a.agent_id=b.agent_id
    WHERE b.agent_id=l.agent_id AND b.runner_module=l.runner_module
      AND b.native_session=l.native_session AND a.terminal_reason IS NULL
      AND a.residence_harness=b.harness
      AND json_extract(a.residence_address_json,'$.session')=b.native_session
)";

/// End leases in the lifecycle transaction so plan composition cannot reuse them.
pub(crate) fn close_head(
    c: &Connection,
    agent: &str,
    reason: &str,
    now: i64,
) -> rusqlite::Result<()> {
    c.execute(
        &format!(
            "UPDATE head_reader_lease AS l
          SET runner_cleanup_pending=CASE WHEN NOT {CURRENT_READER_RUNNER} THEN 0
                WHEN ended_at IS NULL THEN NOT revoked_on_runner ELSE runner_cleanup_pending END,
              end_reason=CASE WHEN ended_at IS NULL THEN ?3 ELSE end_reason END,
              ended_at=COALESCE(ended_at,?2)
          WHERE agent_id=?1 AND (ended_at IS NULL OR runner_cleanup_pending=1)"
        ),
        params![agent, now, reason],
    )?;
    Ok(())
}

/// The head has been retired or released, so there is no local plan to reconcile.
pub(crate) fn forget_head(
    c: &Connection,
    agent: &str,
    reason: &str,
    now: i64,
) -> rusqlite::Result<()> {
    c.execute(
        "UPDATE head_reader_lease SET runner_cleanup_pending=0,
            end_reason=CASE WHEN ended_at IS NULL THEN ?3 ELSE end_reason END,
            ended_at=COALESCE(ended_at,?2)
         WHERE agent_id=?1 AND (ended_at IS NULL OR runner_cleanup_pending=1)",
        params![agent, now, reason],
    )?;
    Ok(())
}

impl AlfonsoCoreStore {
    pub fn head_reader_restart(&self, now: i64) -> Result<(), CoreStoreError> {
        self.with_conn(|c| {
            c.execute(
                &format!("UPDATE head_reader_lease AS l SET
                    runner_cleanup_pending=CASE WHEN NOT {CURRENT_READER_RUNNER} THEN 0
                        WHEN ended_at IS NULL THEN NOT revoked_on_runner ELSE runner_cleanup_pending END,
                    end_reason=CASE WHEN ended_at IS NULL THEN 'core_restart' ELSE end_reason END,
                    revoked_on_runner=CASE WHEN ended_at IS NULL THEN 0 ELSE revoked_on_runner END,
                    ended_at=COALESCE(ended_at,?1)
                 WHERE ended_at IS NULL OR runner_cleanup_pending=1"),
                [now],
            )?;
            Ok(())
        })
    }

    /// Recheck the agent's residence inside the write transaction after all
    /// catalog and runner reads have finished.
    pub fn head_reader_grant(
        &self,
        agent: &str,
        reader: &str,
        route: AppRoute,
        now: i64,
        runner: &str,
        session: &str,
        epoch: i64,
    ) -> Result<Option<Lease>, CoreStoreError> {
        self.head_reader_grant_for(
            agent,
            reader,
            Purpose::Read,
            None,
            route,
            now,
            runner,
            session,
            epoch,
        )
    }

    pub fn head_reader_grant_for(
        &self,
        agent: &str,
        reader: &str,
        purpose: Purpose,
        call_id: Option<&str>,
        route: AppRoute,
        now: i64,
        runner: &str,
        session: &str,
        epoch: i64,
    ) -> Result<Option<Lease>, CoreStoreError> {
        self.with_conn(|c| {
            let tx = c.unchecked_transaction()?;
            let eligible: bool = tx.query_row(concat!("SELECT EXISTS(SELECT 1 FROM agent a JOIN runner_head_binding b ON b.agent_id=a.agent_id WHERE a.agent_id=?1 AND a.terminal_reason IS NULL AND a.role IN ", crate::agent_registry::head_roles_sql!(), " AND a.residence_state='live' AND a.residence_epoch=?4 AND b.runner_module=?2 AND b.native_session=?3 AND b.adopted_at_ms IS NOT NULL AND b.harness=a.residence_harness AND b.native_session=json_extract(a.residence_address_json,'$.session') AND NOT EXISTS(SELECT 1 FROM inbox_dnd_layer WHERE layer='move_hold' AND agent_id=a.agent_id AND (until_ms IS NULL OR until_ms>?5)))"),params![agent,runner,session,epoch,now],|r|r.get(0))?;
            if !eligible { return Ok(None); }
            if let Some(call_id) = call_id {
                let ended: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM head_reader_lease WHERE agent_id=?1 AND purpose=?2 AND call_id=?3 AND (ended_at IS NOT NULL OR expires_at<=?4))", params![agent,purpose.as_str(),call_id,now], |r| r.get(0))?;
                if ended {
                    // Leave overdue rows open for the expiry pass to revoke runner permissions.
                    return Err(crate::StoreRefusal::HeadReaderCallEnded.error());
                }
            }
            // A successor for the same reader and purpose carries the admission.
            // Other overdue leases still need the grant's refresh to strip it.
            tx.execute("UPDATE head_reader_lease SET ended_at=expires_at,end_reason='expired',
                            runner_cleanup_pending=NOT revoked_on_runner AND runner_module=?5 AND native_session=?6
                                AND (reader_module<>?3 OR purpose<>?4)
                        WHERE agent_id=?1 AND ended_at IS NULL AND expires_at<=?2",
                params![agent,now,reader,purpose.as_str(),runner,session])?;
            tx.execute("UPDATE head_reader_lease SET ended_at=?4,end_reason='replaced_by_call',runner_cleanup_pending=0 WHERE agent_id=?1 AND reader_module=?2 AND purpose=?3 AND ended_at IS NULL AND call_id IS NOT ?5",params![agent,reader,purpose.as_str(),now,call_id])?;
            let updated = tx.execute("UPDATE head_reader_lease SET last_renewed_at=?3,renewal_count=renewal_count+1,expires_at=?4,revoked_on_runner=0 WHERE agent_id=?1 AND reader_module=?2 AND purpose=?5 AND ended_at IS NULL",params![agent,reader,now,now+purpose.lifetime_ms(),purpose.as_str()])?;
            if updated == 0 {
                tx.execute("INSERT INTO head_reader_lease(agent_id,reader_module,app_route,granted_at,expires_at,runner_module,native_session,residence_epoch,purpose,call_id) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)",params![agent,reader,route.as_str(),now,now+purpose.lifetime_ms(),runner,session,epoch,purpose.as_str(),call_id])?;
            }
            let lease = tx.query_row(&format!("SELECT {COLUMNS} FROM head_reader_lease WHERE agent_id=?1 AND reader_module=?2 AND purpose=?3 AND ended_at IS NULL"),params![agent,reader,purpose.as_str()],row)?;
            tx.commit()?;
            Ok(Some(lease))
        })
    }

    pub fn head_reader_list(&self, agent: Option<&str>) -> Result<Vec<Lease>, CoreStoreError> {
        self.with_read(|c| c.prepare(&format!("SELECT {COLUMNS} FROM head_reader_lease WHERE (?1 IS NULL OR agent_id=?1) ORDER BY lease_id DESC LIMIT 100"))?.query_map([agent],row)?.collect())
    }

    pub fn head_reader_open(&self) -> Result<Vec<Lease>, CoreStoreError> {
        self.with_read(|c| {
            c.prepare(&format!(
                "SELECT {COLUMNS} FROM head_reader_lease WHERE ended_at IS NULL ORDER BY lease_id"
            ))?
            .query_map([], row)?
            .collect()
        })
    }

    /// The last lease for each reader on each current binding is sufficient to
    /// remove permissions left behind by a failed end or a core restart.
    pub fn head_reader_reconcile_leases(&self) -> Result<Vec<Lease>, CoreStoreError> {
        self.with_read(|c| c.prepare(&format!("SELECT {COLUMNS} FROM head_reader_lease l WHERE lease_id IN (SELECT max(lease_id) FROM head_reader_lease GROUP BY agent_id,reader_module,purpose,runner_module,native_session) AND {CURRENT_READER_RUNNER} ORDER BY agent_id,lease_id"))?.query_map([],row)?.collect())
    }

    /// Completing cleanup leaves `revoked_on_runner` as recorded at closure.
    pub fn head_reader_cleanup_complete(
        &self,
        binding: &RunnerHeadBinding,
        leases: &[Lease],
    ) -> Result<(), CoreStoreError> {
        // Most reconciliations find only active leases or settled history.
        if leases.is_empty()
            || !self.with_read(|c| {
                c.query_row(
                    "SELECT EXISTS(SELECT 1 FROM head_reader_lease
                     WHERE agent_id=?1 AND runner_module=?2 AND native_session=?3
                        AND ended_at IS NOT NULL AND runner_cleanup_pending=1)",
                    params![
                        binding.agent_id,
                        binding.runner_module,
                        binding.native_session
                    ],
                    |r| r.get::<_, bool>(0),
                )
            })?
        {
            return Ok(());
        }
        self.with_conn(|c| {
            let tx = c.unchecked_transaction()?;
            {
                let mut update = tx.prepare_cached(
                    "UPDATE head_reader_lease SET runner_cleanup_pending=0
                     WHERE agent_id=?1 AND runner_module=?2 AND native_session=?3
                        AND reader_module=?4 AND purpose=?5 AND lease_id<=?6
                        AND ended_at IS NOT NULL AND runner_cleanup_pending=1",
                )?;
                for lease in leases {
                    update.execute(params![
                        binding.agent_id,
                        binding.runner_module,
                        binding.native_session,
                        lease.reader_module,
                        lease.purpose.as_str(),
                        lease.lease_id
                    ])?;
                }
            }
            tx.commit()?;
            Ok(())
        })
    }

    pub fn head_reader_deadline(&self) -> Result<Option<i64>, CoreStoreError> {
        self.with_read(|c| {
            c.query_row(
                "SELECT min(expires_at) FROM head_reader_lease WHERE ended_at IS NULL",
                [],
                |r| r.get(0),
            )
        })
    }

    pub fn head_reader_active_modules(
        &self,
        agent: &str,
        now: i64,
    ) -> Result<Vec<String>, CoreStoreError> {
        Ok(self
            .head_reader_active_leases(agent, now)?
            .into_iter()
            .map(|lease| lease.reader_module)
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect())
    }

    pub fn head_reader_active_leases(
        &self,
        agent: &str,
        now: i64,
    ) -> Result<Vec<Lease>, CoreStoreError> {
        self.with_read(|c| c.prepare(&format!("SELECT {COLUMNS} FROM head_reader_lease WHERE lease_id IN (SELECT l.lease_id FROM head_reader_lease l JOIN agent a ON a.agent_id=l.agent_id JOIN runner_head_binding b ON b.agent_id=a.agent_id WHERE l.agent_id=?1 AND l.ended_at IS NULL AND l.expires_at>?2 AND a.terminal_reason IS NULL AND a.residence_state='live' AND l.residence_epoch=a.residence_epoch AND b.runner_module=l.runner_module AND b.native_session=l.native_session AND b.native_session=json_extract(a.residence_address_json,'$.session') AND NOT EXISTS(SELECT 1 FROM inbox_dnd_layer WHERE layer='move_hold' AND agent_id=a.agent_id AND (until_ms IS NULL OR until_ms>?2))) ORDER BY reader_module,purpose"))?.query_map(params![agent,now],row)?.collect())
    }

    pub fn head_reader_close(
        &self,
        id: i64,
        reason: &str,
        route: Option<AppRoute>,
        now: i64,
        revoked: bool,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|c| {
            c.execute(
                &format!("UPDATE head_reader_lease AS l SET ended_at=CASE WHEN ?2='expired' THEN expires_at ELSE ?4 END,
                       end_reason=?2,ended_route=?3,revoked_on_runner=?5,
                       runner_cleanup_pending=NOT ?5 AND {CURRENT_READER_RUNNER}
                 WHERE lease_id=?1 AND ended_at IS NULL"),
                params![id,reason,route.map(AppRoute::as_str),now,revoked],
            )?;
            Ok(())
        })
    }

    pub fn head_reader_mark_revoked(
        &self,
        agent: &str,
        revoked: bool,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|c| { c.execute("UPDATE head_reader_lease SET revoked_on_runner=?2 WHERE agent_id=?1 AND ended_at IS NULL",params![agent,revoked])?; Ok(()) })
    }

    pub fn head_reader_move_held(&self, agent: &str, now: i64) -> Result<bool, CoreStoreError> {
        self.with_read(|c| c.query_row("SELECT EXISTS(SELECT 1 FROM inbox_dnd_layer WHERE layer='move_hold' AND agent_id=?1 AND (until_ms IS NULL OR until_ms>?2))",params![agent,now],|r|r.get(0)))
    }
}
