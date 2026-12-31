//! Whether a hired agent's chat didn't start, and whether core goes on with
//! the hire by itself, or whether a running one is held for a module.
//! `agent.details` and the fleet view both read it here.

use std::collections::BTreeMap;

use super::*;
use crate::ask::hire_decision::{
    active_approved_hire_in, active_edited_hire_in, approval_runner_goes_on,
};
use crate::fonso_admission::{AdmissionMarkers, FonsoWait};
use crate::import_run::{imported_starts, ImportedStart};

/// Why an agent has no chat yet, or takes no turn in it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CatalogHireStartStatus {
    WaitingForPersona,
    StartFailed {
        failure: HireFailure,
        /// Core tries the start again without anyone asking for it.
        retrying: bool,
        harness: Option<String>,
    },
    /// Its persona needs a module that the person hasn't allowed in chats. Holds
    /// what [`AlfonsoCoreStore::hold_head_for_module`] saved.
    WaitsForModule(serde_json::Value),
}

#[derive(Clone, Debug, PartialEq)]
pub enum AppStartStatus {
    Hire(CatalogHireStartStatus),
    Admission(FonsoWait),
    Import(Box<ImportedStart>),
}

/// The deferred starts that `resume_deferred_catalog_hires` goes on with.
pub(super) const DEFERRED_START_RESUMES: &str = "state='waiting'";

/// The tables this status reads that the fleet's residence read doesn't.
pub(crate) const START_STATUS_INPUTS: &[&str] = &[
    "hire_requests",
    "catalog_hire_deferred_start",
    "catalog_cutover_pending_local_hire",
    "hire_decisions",
    "ask_requests",
    "runner_head_delivery_refusals",
];

/// Each listed agent's newest hire, when it failed to start the chat (step D) or to
/// send its first message (step E). A chat that someone started another way
/// settles a failed start.
const FAILED_DIRECT_STARTS: &str =
    "SELECT listed.value,h.request_key,h.reply_json,json_extract(h.params_json,'$.harness') FROM json_each(?1) listed
    CROSS JOIN hire_requests h ON h.request_key=(SELECT request_key FROM hire_requests
        WHERE agent_id=listed.value ORDER BY created_at_ms DESC,request_key DESC LIMIT 1)
    WHERE h.state='failed'
      AND (h.last_completed_step='d' OR (h.last_completed_step='c'
        AND NOT EXISTS (SELECT 1 FROM runner_head_binding WHERE agent_id=listed.value)))
      AND EXISTS (SELECT 1 FROM agent WHERE agent_id=listed.value AND terminal_reason IS NULL)";

const MODULE_HOLDS: &str = "SELECT listed.value,r.module_hold FROM json_each(?1) listed
    CROSS JOIN runner_head_delivery_refusals r ON r.agent_id=listed.value
    WHERE r.module_hold IS NOT NULL";

fn deferred_starts_sql(detail: &str, with_markers: bool) -> String {
    let marker_column = if with_markers { ",0" } else { "" };
    format!(
        "SELECT listed.value,last_error,{detail},{DEFERRED_START_RESUMES},
           (SELECT json_extract(h.params_json,'$.harness') FROM hire_requests h WHERE h.request_key=d.request_key){marker_column}
         FROM json_each(?1) listed
         CROSS JOIN catalog_hire_deferred_start d ON d.agent_id=listed.value
         WHERE state IN ('waiting','failed')"
    )
}

fn catalog_recovery_sql() -> String {
    format!(
        "SELECT EXISTS(SELECT 1 FROM hire_requests h
         WHERE h.request_key=?1 AND {CATALOG_HIRE_RECOVERY_PENDING})"
    )
}

/// The decision a pending catalog hire is resumed under: `Some(None)` when it
/// needs none, `None` when catalog recovery leaves the hire alone.
fn catalog_hire_recovery_in(
    c: &Connection,
    key: &str,
) -> rusqlite::Result<Option<Option<HireDecision>>> {
    match key.strip_prefix("hire-ask:") {
        Some(ask) => Ok(active_approved_hire_in(c, ask)?.map(Some)),
        None => active_edited_hire_in(c, key).map(Some),
    }
}

/// Whether core runs a failed hire again by itself. Three loops of the core
/// module do that, and each has its own rule here:
/// - `resume_deferred_catalog_hires` starts the chats that wait for their
///   persona. The caller knows that rule from [`DEFERRED_START_RESUMES`],
///   because such a hire isn't recorded as failed while it is tried again.
/// - `recover_catalog_hires` resumes the hires that name a catalog package, and the
///   ones without an approval that name an installed persona or take the default.
/// - The approval runner (`due_hire_decisions`) repeats every other approved hire
///   until the approval has an outcome.
///
/// A loop added to them needs its rule here too, or the apps tell the person
/// to retire an agent that core is still starting.
fn core_goes_on_with(c: &Connection, key: &str, reply: &HireReply) -> rusqlite::Result<bool> {
    if !reply.is_retryable() {
        return Ok(false);
    }
    let catalog_recovery: bool = c
        .prepare_cached(&catalog_recovery_sql())?
        .query_row([key], |row| row.get(0))?;
    if catalog_recovery {
        return Ok(catalog_hire_recovery_in(c, key)?.is_some());
    }
    approval_runner_goes_on(c, key)
}

/// The start status of each of `agents` that has one. The fleet asks this for every
/// live agent on every pass, so it is one statement per kind for all of them, and
/// each statement seeks by agent. Only a failed start is then looked at by itself.
pub(crate) fn start_statuses(
    conn: &Connection,
    read_only: bool,
    agents: &[&str],
) -> rusqlite::Result<BTreeMap<String, CatalogHireStartStatus>> {
    read_start_statuses(conn, read_only, agents, None)
}

pub(crate) fn app_start_statuses(
    conn: &Connection,
    read_only: bool,
    agents: &[&str],
) -> rusqlite::Result<BTreeMap<String, AppStartStatus>> {
    let mut markers = AdmissionMarkers::default();
    let hires = read_start_statuses(conn, read_only, agents, Some(&mut markers))?;
    let statuses = with_admission_statuses(conn, agents, hires, &markers)?;
    with_imported_starts(conn, read_only, agents, statuses)
}

pub(crate) fn fleet_start_statuses(
    conn: &Connection,
    read_only: bool,
    agents: &[&str],
    markers: &AdmissionMarkers,
) -> rusqlite::Result<BTreeMap<String, AppStartStatus>> {
    let hires = start_statuses(conn, read_only, agents)?;
    let statuses = with_admission_statuses(conn, agents, hires, markers)?;
    with_imported_starts(conn, read_only, agents, statuses)
}

/// Every other reason comes first: it says why the Fonso can't work even if its import
/// went on.
fn with_imported_starts(
    conn: &Connection,
    read_only: bool,
    agents: &[&str],
    mut statuses: BTreeMap<String, AppStartStatus>,
) -> rusqlite::Result<BTreeMap<String, AppStartStatus>> {
    // Read-only startup skips migrations, so the table can be missing.
    if read_only {
        return Ok(statuses);
    }
    for (agent, start) in imported_starts(conn, agents)? {
        statuses
            .entry(agent)
            .or_insert_with(|| AppStartStatus::Import(Box::new(start)));
    }
    Ok(statuses)
}

fn with_admission_statuses(
    conn: &Connection,
    agents: &[&str],
    hires: BTreeMap<String, CatalogHireStartStatus>,
    markers: &AdmissionMarkers,
) -> rusqlite::Result<BTreeMap<String, AppStartStatus>> {
    if markers.is_empty() {
        return Ok(hires
            .into_iter()
            .map(|(id, status)| (id, AppStartStatus::Hire(status)))
            .collect());
    }
    let other: Vec<_> = agents
        .iter()
        .copied()
        .filter(|id| !hires.contains_key(*id))
        .collect();
    let waits = markers.waits(conn, &other)?;
    Ok(hires
        .into_iter()
        .map(|(id, status)| (id, AppStartStatus::Hire(status)))
        .chain(waits.into_iter().filter_map(|(id, wait)| {
            (wait.reason != FonsoWait::NotHere)
                .then_some((id, AppStartStatus::Admission(wait.reason)))
        }))
        .collect())
}

fn read_start_statuses(
    conn: &Connection,
    read_only: bool,
    agents: &[&str],
    mut markers: Option<&mut AdmissionMarkers>,
) -> rusqlite::Result<BTreeMap<String, CatalogHireStartStatus>> {
    // Read-only startup skips migrations, so a table or a column can be missing.
    let mut detail = "last_error_detail";
    let mut holds = true;
    if read_only {
        let tables: i64 = conn.query_row(
            &format!(
                "SELECT count(*) FROM sqlite_schema WHERE type='table' AND name IN ('{}')",
                START_STATUS_INPUTS.join("','")
            ),
            [],
            |row| row.get(0),
        )?;
        if tables != START_STATUS_INPUTS.len() as i64 {
            // The store is from before there were hires.
            return Ok(BTreeMap::new());
        }
        if !conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM pragma_table_info('catalog_hire_deferred_start') WHERE name='last_error_detail')",
            [],
            |row| row.get::<_, bool>(0),
        )? {
            detail = "NULL";
        }
        holds = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM pragma_table_info('runner_head_delivery_refusals') WHERE name='module_hold')",
            [],
            |row| row.get(0),
        )?;
    }

    // The first kind that knows an agent decides about it, even if the answer is that
    // there is nothing to show.
    let mut decided: BTreeMap<String, Option<CatalogHireStartStatus>> = BTreeMap::new();
    let undecided = |decided: &BTreeMap<String, Option<CatalogHireStartStatus>>| {
        let agents: Vec<_> = agents
            .iter()
            .filter(|agent| !decided.contains_key(**agent))
            .collect();
        serde_json::to_string(&agents)
            .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))
    };

    let mut deferred_sql = deferred_starts_sql(detail, markers.is_some());
    if markers.is_some() {
        // Check these keys once in the existing statement, not once per agent.
        deferred_sql.push_str(&format!(
            " UNION ALL SELECT key,value_json,NULL,NULL,NULL,1 FROM module_config WHERE key IN {}",
            AdmissionMarkers::KEYS
        ));
    }
    {
        let mut query = conn.prepare_cached(&deferred_sql)?;
        let mut rows = query.query([undecided(&decided)?])?;
        while let Some(row) = rows.next()? {
            if let Some(markers) = markers.as_deref_mut() {
                if row.get::<_, bool>(5)? {
                    markers.load(&row.get::<_, String>(0)?, &row.get::<_, String>(1)?)?;
                    continue;
                }
            }
            let status = match row.get::<_, Option<String>>(1)? {
                Some(code) => CatalogHireStartStatus::StartFailed {
                    failure: HireFailure {
                        code,
                        detail: row.get(2)?,
                    },
                    retrying: row.get(3)?,
                    harness: row.get(4)?,
                },
                None => CatalogHireStartStatus::WaitingForPersona,
            };
            decided.insert(row.get(0)?, Some(status));
        }
    }

    let failed = conn
        .prepare_cached(FAILED_DIRECT_STARTS)?
        .query_map([undecided(&decided)?], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
        })?
        .collect::<rusqlite::Result<Vec<(String, String, String, Option<String>)>>>()?;
    for (agent, key, reply, harness) in failed {
        // One unreadable reply must not hide the whole fleet.
        let status = match serde_json::from_str::<HireReply>(&reply) {
            Ok(reply) => {
                let retrying = core_goes_on_with(conn, &key, &reply)?;
                match reply {
                    HireReply::Failed { code, detail, .. } => {
                        Some(CatalogHireStartStatus::StartFailed {
                            failure: HireFailure { code, detail },
                            retrying,
                            harness,
                        })
                    }
                    _ => None,
                }
            }
            Err(_) => None,
        };
        decided.insert(agent, status);
    }

    if holds {
        let held = conn
            .prepare_cached(MODULE_HOLDS)?
            .query_map([undecided(&decided)?], |row| Ok((row.get(0)?, row.get(1)?)))?
            .collect::<rusqlite::Result<Vec<(String, String)>>>()?;
        for (agent, hold) in held {
            let hold = serde_json::from_str(&hold).ok();
            decided.insert(agent, hold.map(CatalogHireStartStatus::WaitsForModule));
        }
    }
    Ok(decided
        .into_iter()
        .filter_map(|(agent, status)| Some((agent, status?)))
        .collect())
}

impl AlfonsoCoreStore {
    pub fn app_start_status(&self, agent: &str) -> Result<Option<AppStartStatus>, CoreStoreError> {
        self.with_read(|c| Ok(app_start_statuses(c, self.is_read_only(), &[agent])?.remove(agent)))
    }

    pub fn catalog_hire_start_status(
        &self,
        agent: &str,
    ) -> Result<Option<CatalogHireStartStatus>, CoreStoreError> {
        self.with_read(|c| Ok(start_statuses(c, self.is_read_only(), &[agent])?.remove(agent)))
    }

    /// The decision to resume a pending catalog hire under: `Some(None)` when
    /// it needs none, `None` when recovery leaves the hire alone.
    pub fn catalog_hire_recovery(
        &self,
        key: &str,
    ) -> Result<Option<Option<HireDecision>>, CoreStoreError> {
        self.with_read(|c| catalog_hire_recovery_in(c, key))
    }
}

#[cfg(test)]
#[path = "start_status_tests.rs"]
mod tests;
