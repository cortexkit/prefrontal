//! Local residence releases, kept alongside the exact session's end receipt.

use rusqlite::{params, Connection, OptionalExtension, Row};
use serde::Serialize;

use crate::{agent_registry::ResidenceFlipRow, AlfonsoCoreStore, CoreStoreError};

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ReleasedHere {
    at_ms: i64,
    reason: String,
    end_confirmed: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    detail: Option<ReleaseDetail>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
struct ReleaseDetail {
    holder_box: String,
}

pub(crate) const COLUMNS: &str = "e.released_at_ms, e.release_reason, e.release_holder_box,
    COALESCE(e.outcome = 'ended' AND (e.release_reason = 'held_elsewhere'
        OR e.last_attempt_at_ms >= e.released_at_ms), 0)";

pub(crate) fn from_row(row: &Row<'_>, start: usize) -> rusqlite::Result<Option<ReleasedHere>> {
    let (Some(at_ms), Some(reason)) = (row.get(start)?, row.get(start + 1)?) else {
        return Ok(None);
    };
    Ok(Some(ReleasedHere {
        at_ms,
        reason,
        end_confirmed: row.get(start + 3)?,
        detail: row
            .get::<_, Option<String>>(start + 2)?
            .map(|holder_box| ReleaseDetail { holder_box }),
    }))
}

impl AlfonsoCoreStore {
    pub fn released_here(&self, agent_id: &str) -> Result<Option<ReleasedHere>, CoreStoreError> {
        self.with_read(|c| {
            c.prepare_cached(&format!(
                "SELECT {COLUMNS} FROM entorhinal_head_session_end e
                 WHERE agent_id=?1 AND released_at_ms IS NOT NULL
                 ORDER BY released_at_ms DESC, rowid DESC LIMIT 1"
            ))?
            .query_row([agent_id], |row| from_row(row, 0))
            .optional()
            .map(Option::flatten)
        })
        .map_err(|error| CoreStoreError::new(error.to_string()))
    }
}

pub(crate) fn clear_on_local_live(c: &Connection, agent_id: &str) -> rusqlite::Result<()> {
    // Re-adoption can reuse the same residence epoch (the counter that moves
    // each time the head changes host or session) and the same native session.
    // Clear every display receipt, not just the one a current binding would hide.
    c.execute(
        "UPDATE entorhinal_head_session_end SET released_at_ms=NULL,release_reason=NULL,release_holder_box=NULL
         WHERE agent_id=?1 AND released_at_ms IS NOT NULL AND EXISTS (
             SELECT 1 FROM agent_residence d JOIN machine_binding m ON m.machine_id=d.residence_machine_id
             WHERE d.agent_id=?1 AND d.residence_state='live' AND m.binding_kind='local'
             AND typeof(json_extract(d.residence_address_json,'$.session'))='text'
             AND length(trim(json_extract(d.residence_address_json,'$.session')))>0)",
        [agent_id],
    )?;
    Ok(())
}

fn record_local_release(
    c: &Connection,
    agent_id: &str,
    source: (&str, &str, &str, i64),
    reason: &str,
    now: i64,
) -> rusqlite::Result<()> {
    let (machine, harness, address, epoch) = source;
    let Some(session) = crate::residence_session::address_session_text(address) else {
        return Ok(());
    };
    c.execute(
        concat!(
            "INSERT INTO entorhinal_head_session_end
            (agent_id,residence_epoch,harness,native_session,runner,queued_at_ms,
             released_at_ms,release_reason,release_only)
         SELECT a.agent_id,?2,?3,?4,
            CASE WHEN r.agent_id IS NOT NULL THEN COALESCE(r.runner,'')
                 ELSE COALESCE(b.runner_module, CASE WHEN ?3='broca' THEN 'broca' ELSE '' END) END,
            ?6,?6,?7,1
         FROM agent a JOIN machine_binding m ON m.machine_id=?5 AND m.binding_kind='local'
         LEFT JOIN entorhinal_head_registration r ON r.agent_id=a.agent_id AND r.residence_epoch=?2
            AND r.harness=?3 AND r.native_session=?4 AND r.may_have_registered=1
         LEFT JOIN runner_head_binding b ON b.agent_id=a.agent_id AND b.harness=?3 AND b.native_session=?4
         WHERE a.agent_id=?1 AND a.role IN ",
            crate::agent_registry::head_roles_sql!(),
            "
         ON CONFLICT DO UPDATE SET released_at_ms=excluded.released_at_ms,
            release_reason=excluded.release_reason,release_holder_box=NULL"
        ),
        params![agent_id, epoch, harness, session, machine, now, reason],
    )?;
    Ok(())
}

pub(crate) fn record_current_residence_release(
    c: &Connection,
    agent_id: &str,
    reason: &str,
    now: i64,
) -> rusqlite::Result<()> {
    let source: Option<(String, String, String, i64)> = c
        .query_row(
            "SELECT residence_machine_id,residence_harness,residence_address_json,residence_epoch
             FROM agent WHERE agent_id=?1 AND residence_machine_id IS NOT NULL",
            [agent_id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .optional()?;
    if let Some((machine, harness, address, epoch)) = source {
        record_local_release(
            c,
            agent_id,
            (&machine, &harness, &address, epoch),
            reason,
            now,
        )?;
    }
    Ok(())
}

pub(crate) fn record_terminal_release(
    c: &Connection,
    agent_id: &str,
    now: i64,
) -> rusqlite::Result<()> {
    let reason: Option<String> = c
        .query_row(
            "SELECT terminal_reason FROM agent WHERE agent_id=?1 AND terminal_reason IS NOT NULL",
            [agent_id],
            |r| r.get(0),
        )
        .optional()?;
    if let Some(reason) = reason {
        record_current_residence_release(c, agent_id, &reason, now)?;
    }
    Ok(())
}

pub(crate) fn record_move(
    c: &Connection,
    flip: &ResidenceFlipRow,
    now: i64,
) -> rusqlite::Result<()> {
    if let (Some(source), Some(harness), Some(address)) = (
        flip.source_machine_id.as_deref(),
        flip.source_harness,
        flip.source_address_json.as_deref(),
    ) {
        if source != flip.destination_machine_id {
            record_local_release(
                c,
                &flip.agent_id,
                (source, harness.as_str(), address, flip.starting_epoch),
                "moved",
                now,
            )?;
        }
    }
    Ok(())
}

pub(crate) fn release_pi_residences(
    c: &Connection,
    registrations: &str,
    prefix: &str,
    release_foreign: bool,
    now: i64,
) -> rusqlite::Result<usize> {
    const LOST_REGISTRATION: &str = "FROM agent_residence WHERE residence_harness='pi'
        AND json_extract(residence_address_json,'$.route')='pi_plugin'
        AND json_extract(residence_address_json,'$.registration_id') NOT IN (SELECT value FROM json_each(?1))
        AND (?3 OR substr(json_extract(residence_address_json,'$.registration_id'),1,length(?2))=?2)
        AND EXISTS (SELECT 1 FROM core_agent WHERE core_agent.agent_id=agent_residence.agent_id
                    AND terminal_reason IS NULL)";
    let mut rows = c.prepare(&format!("SELECT agent_id {LOST_REGISTRATION}"))?;
    let agents = rows
        .query_map(params![registrations, prefix, release_foreign], |r| {
            r.get::<_, String>(0)
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for agent in &agents {
        record_current_residence_release(c, agent, "registration_lost", now)?;
    }
    c.execute(
        "UPDATE agent_residence SET residence_machine_id=NULL,residence_harness=NULL,
         residence_address_json=NULL,residence_epoch=NULL,residence_state=NULL,updated_at_ms=?2
         WHERE agent_id IN (SELECT value FROM json_each(?1))",
        params![serde_json::json!(agents).to_string(), now],
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Releasing a hired head's local session records the release like a
    /// project head's, so its old session is ended and the app can say so.
    #[test]
    fn a_hired_head_release_is_recorded() {
        let scratch = crate::ScratchDir::new("released-here-hiree");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "released-here-hiree",
            scratch.join("store.db").to_string_lossy(),
        ))
        .unwrap()
        .with_test_scratch(scratch);
        store
            .register_inbox_test_head("agent_hired", "broca", "alfonso:head:agent_hired")
            .unwrap();
        store
            .with_board_write_for_test(|c| {
                c.execute(
                    "UPDATE agent SET role='hiree' WHERE agent_id='agent_hired'",
                    [],
                )?;
                record_current_residence_release(c, "agent_hired", "registration_lost", 10)
            })
            .unwrap();
        assert!(
            store.released_here("agent_hired").unwrap().is_some(),
            "a hired head's release is not recorded"
        );
    }
}
