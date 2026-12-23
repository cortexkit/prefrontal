//! Explain an agent move between two store copies without moving anything.
//!
//! The source side freezes the agent and reads its carried rows exactly as a
//! move's export does. The destination side runs the import's own checks,
//! but lists every reason it would refuse instead of stopping at the first,
//! and can run the real stage and install on a throwaway copy so SQL
//! constraint failures show up too. Only the `agent_move_dry_run` example
//! and its tests use this; it is never compiled into the daemon.

use std::path::Path;

use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior};
use serde_json::{json, Value};

use super::{
    active, admit, local_archive_id, replaced_head, IncomingRefusal, IncomingStage, IncomingStep,
    MoveCheckoutPlan, MoveImport, ReplacedHead,
};
use crate::agent_move::{
    active_cut, leftover, load_cut, membership, MoveAdvanced, MoveContent, MoveHeader,
    PrepareSource,
};
use crate::{AlfonsoCoreStore, CoreStoreError};

#[cfg(test)]
mod tests;

/// One reason this computer would refuse the import, printed as
/// `table key reason`. `table` names a store table, or the check's subject
/// when no single table is involved.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MoveFinding {
    pub table: String,
    pub key: String,
    pub reason: String,
}

/// What a dry-run step found. Notes explain the path the import takes and
/// are not refusals.
#[derive(Debug, Default)]
pub struct MoveDryRunReport {
    pub notes: Vec<String>,
    pub findings: Vec<MoveFinding>,
}

impl MoveDryRunReport {
    fn refuse(&mut self, table: &str, key: &str, reason: impl Into<String>) {
        self.findings.push(MoveFinding {
            table: table.into(),
            key: key.into(),
            reason: reason.into(),
        });
    }

    fn refused(&mut self, agent: &str, step: &str, refusal: IncomingRefusal) {
        match refusal {
            IncomingRefusal::Collision(row) => {
                self.refuse(row.table, &row.key, format!("{step} refused: collision"))
            }
            other => self.refuse("import", agent, format!("{step} refused: {other:?}")),
        }
    }
}

/// The carried frames of one agent, in the order a move streams them.
pub struct DryRunExport {
    pub header: MoveHeader,
    pub frames: Vec<Vec<u8>>,
    /// The agent was already frozen for a move in this store, so its cut and
    /// header were reused instead of freezing it again.
    pub reused_freeze: bool,
    /// Inbox items the real export rewrites as plain-text handoff notices.
    /// This crate cannot render them, so their frames keep the stored form;
    /// the row keys the import checks are the same either way.
    pub text_notices: usize,
}

impl AlfonsoCoreStore {
    /// Freeze `agent` under `cut` the way a move's prepare does, or reuse the
    /// freeze already in place, and read its carried frames the way the
    /// export does. Returns the source's refusal when it would not export.
    /// The freeze is committed: run this on a copy of the store only.
    pub fn dry_run_move_export(
        &self,
        agent: &str,
        cut: &str,
        now: i64,
    ) -> Result<Result<DryRunExport, String>, CoreStoreError> {
        let (header, reused_freeze) = match self.with_read(|c| active_cut(c, agent))? {
            Some(active) => match self.agent_move_header(&active)? {
                Some(header) => (header, true),
                None => {
                    return Ok(Err(format!(
                        "the agent is frozen under cut {active}, which has no move header"
                    )))
                }
            },
            None => {
                let request = json!({ "cutId": cut, "dryRun": true });
                match self.begin_agent_move(agent, cut, &json!([]), &request, now)? {
                    PrepareSource::Frozen(header) => (*header, false),
                    refusal => return Ok(Err(format!("{refusal:?}"))),
                }
            }
        };
        let Some(snapshot) = self.agent_move_snapshot(&header)? else {
            return Ok(Err("the freeze ended before its rows were read".into()));
        };
        let text_notices = snapshot
            .records
            .iter()
            .filter(|record| record.text_notice.is_some())
            .count();
        Ok(Ok(DryRunExport {
            header,
            frames: snapshot
                .records
                .into_iter()
                .map(|record| record.json)
                .collect(),
            reused_freeze,
            text_notices,
        }))
    }

    /// Every reason this computer would refuse importing `content`, from the
    /// same read the import's check uses. Nothing is written: the
    /// transaction, including a leftover agent's trial removal, is rolled back.
    pub fn dry_run_move_import(
        &self,
        header: &MoveHeader,
        content: &MoveContent,
        incoming: &MoveImport<'_>,
        now: i64,
    ) -> Result<MoveDryRunReport, CoreStoreError> {
        let agent = header.agent_id.as_str();
        let mut report = MoveDryRunReport::default();
        // Entorhinal asks this before it sends the import.
        match self.agent_move_advanced(agent, incoming.cut)? {
            Some(MoveAdvanced::HeldHere) => report.refuse(
                "agent_residence",
                agent,
                "diverged: this computer still holds the agent (a head binding or residence in use here)",
            ),
            Some(MoveAdvanced::MovingFromHere) => report.refuse(
                "agent_move_freeze",
                agent,
                "diverged: a move from this computer is freezing the agent",
            ),
            None => {}
        }
        self.with_conn(|c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            import_findings(&tx, header, content, incoming, now, &mut report)?;
            Ok(report)
        })
    }

    /// Copy this store into the new directory `trial` (which must not exist),
    /// open the copy with `open`, and run the real stage and install of the
    /// import there, so a failure only the writes reveal, such as an SQL
    /// constraint, is reported. The directory is deleted afterwards. The copy
    /// needs a directory of its own because a store's writer lease lives in
    /// its directory and is keyed by the module, so a copy next to this store
    /// would find the lease this store holds. Runner adoption and activation
    /// are not run: they need the runner.
    pub fn dry_run_trial_import(
        &self,
        trial: &Path,
        open: impl FnOnce(&str) -> Result<AlfonsoCoreStore, CoreStoreError>,
        header: &MoveHeader,
        content: &MoveContent,
        incoming: &MoveImport<'_>,
        now: i64,
    ) -> Result<MoveDryRunReport, CoreStoreError> {
        std::fs::create_dir(trial).map_err(|error| {
            CoreStoreError::new(format!("cannot create {}: {error}", trial.display()))
        })?;
        let path = trial.join("store.db").to_string_lossy().into_owned();
        let archive_copy = trial.join("archive.db").to_string_lossy().into_owned();
        let result = self
            .with_conn(|c| c.execute("VACUUM INTO ?1", [&path]))
            // The store refuses to open without the archive its rows moved into,
            // so the trial gets its own copy of that file too.
            .and_then(|_| {
                self.with_conn(|c| {
                    let archive = crate::payload_archive::archive_path(c)?;
                    if archive.exists() {
                        let source = rusqlite::Connection::open_with_flags(
                            &archive,
                            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
                        )?;
                        source.execute("VACUUM INTO ?1", [&archive_copy])?;
                    }
                    Ok(())
                })
            })
            .and_then(|_| open(&path))
            .and_then(|store| {
                let result = trial_import(&store, header, content, incoming, now);
                drop(store);
                result
            });
        let _ = std::fs::remove_dir_all(trial);
        result
    }
}

fn trial_import(
    store: &AlfonsoCoreStore,
    header: &MoveHeader,
    content: &MoveContent,
    incoming: &MoveImport<'_>,
    now: i64,
) -> Result<MoveDryRunReport, CoreStoreError> {
    let agent = header.agent_id.as_str();
    let mut report = MoveDryRunReport::default();
    // A cut this computer already recorded, for example by refusing an
    // earlier attempt, would stop staging before any write. The check above
    // reports that; the trial uses a fresh cut so the writes still run.
    let fresh;
    let mut cut = incoming.cut;
    if store.with_read(|c| load_cut(c, cut))?.is_some() {
        fresh = format!("agent-move-dry-run-{now}");
        report.notes.push(format!(
            "trial: this computer already records cut {cut}; the trial stages under {fresh}"
        ));
        cut = &fresh;
    }
    let incoming = MoveImport { cut, ..*incoming };
    let stage = IncomingStage {
        step: IncomingStep::Staged,
        staged_name: "agent-move-dry-run".into(),
        plan: MoveCheckoutPlan {
            project_root: header.residence_address["project_root"]
                .as_str()
                .unwrap_or("/agent-move-dry-run")
                .into(),
            plan: Value::Null,
            identity: String::new(),
            catalog_guard: None,
            missing_tool_providers: Default::default(),
            route_projection: None,
        },
        resume_head: false,
    };
    let request = json!({ "dryRun": true });
    let staged = store.stage_move_import(
        header,
        content,
        &stage,
        &incoming,
        &json!([]),
        &request,
        &json!({}),
        now,
    );
    match staged {
        Ok(Ok(())) => {}
        Ok(Err(refusal)) => {
            report.refused(agent, "trial stage", refusal);
            return Ok(report);
        }
        Err(error) => {
            report.refuse("import", agent, format!("trial stage failed: {error}"));
            return Ok(report);
        }
    }
    match store.install_move_incoming(header, content, &incoming, || Ok(None), now) {
        Ok(Ok(())) => report
            .notes
            .push("trial: stage and install committed on the throwaway copy".into()),
        Ok(Err(refusal)) => report.refused(agent, "trial install", refusal),
        Err(error) => report.refuse("import", agent, format!("trial install failed: {error}")),
    }
    Ok(report)
}

/// The import's checks (`admit` and `preconditions`), each evaluated on its
/// own so every refusal is listed. `admit` itself runs last as a cross-check.
fn import_findings(
    tx: &Transaction<'_>,
    header: &MoveHeader,
    content: &MoveContent,
    incoming: &MoveImport<'_>,
    now: i64,
    report: &mut MoveDryRunReport,
) -> rusqlite::Result<()> {
    let agent = header.agent_id.as_str();
    let cut = incoming.cut;
    if load_cut(tx, cut)?.is_some() {
        report.refuse(
            "agent_move_cut",
            cut,
            "cut_changed: this computer already records this move cut, so staging it is refused",
        );
    }
    let archive = match local_archive_id(tx, header, incoming)? {
        Ok(archive) => archive,
        Err(_) => {
            report.refuse(
                "agent_move_tombstone",
                agent,
                "archive_source: the stream does not match the archive this computer recorded",
            );
            None
        }
    };
    if let Some(archive) = &archive {
        report
            .notes
            .push(format!("restores local archive {archive}"));
    }
    let replaced = replaced_head(tx, header, cut, archive.is_some())?;
    match replaced {
        Some(ReplacedHead::Archived) => report
            .notes
            .push("replaces the head binding of an older archive of the agent".into()),
        Some(ReplacedHead::Leftover) => report.notes.push(
            "leftover agent: activation removes its local rows first, so they are not collisions"
                .into(),
        ),
        None => {}
    }
    preconditions(tx, header, archive.is_some() || replaced.is_some(), report)?;
    let collisions = if replaced == Some(ReplacedHead::Leftover) {
        leftover::with_removed(tx, header, cut, now, |tx| {
            content.all_import_collisions(tx, false, &[])
        })?
    } else {
        content.all_import_collisions(
            tx,
            archive.is_some(),
            replaced.map_or(&[], ReplacedHead::tables),
        )?
    };
    for (row, reason) in collisions {
        report.refuse(row.table, &row.key, format!("collision: {reason}"));
    }
    if let Err(refusal) = admit(tx, header, content, incoming, now)? {
        report.notes.push(format!(
            "the import's own check refuses first with {refusal:?}"
        ));
        if report.findings.is_empty() {
            report.refuse(
                "import",
                agent,
                format!("the import's check refuses ({refusal:?}) for a reason this dry run does not itemize"),
            );
        }
    }
    Ok(())
}

/// `incoming::preconditions` for an import (not an activation), with each
/// condition checked and reported on its own.
fn preconditions(
    c: &Connection,
    header: &MoveHeader,
    allow_archived_head: bool,
    report: &mut MoveDryRunReport,
) -> rusqlite::Result<()> {
    let agent = header.agent_id.as_str();
    if !crate::board_manifest::boot_applied(c)? {
        report.refuse(
            "board_manifest",
            "-",
            "board_not_converted: board storage has not been converted on this computer",
        );
    }
    let identity: Option<(Option<String>, i64, bool)> = c
        .query_row(
            "SELECT project_id,generation,terminal_reason IS NOT NULL FROM agent_identity_replica_agent WHERE agent_id=?1",
            [agent],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?;
    let table = "agent_identity_replica_agent";
    match identity {
        None => report.refuse(
            table,
            agent,
            "identity_behind: this computer's identity replica has no row for the agent",
        ),
        Some((project, generation, retired)) => {
            if retired {
                report.refuse(table, agent, "identity_changed: the agent is retired here");
            }
            if generation < header.generation {
                report.refuse(
                    table,
                    agent,
                    format!(
                        "identity_behind: identity generation here is {generation}, the move carries {}",
                        header.generation
                    ),
                );
            }
            if project.as_deref() != Some(header.project_id.as_str()) {
                report.refuse(
                    table,
                    agent,
                    format!(
                        "identity_changed: the agent's project here is {}, the move's is {}",
                        project.as_deref().unwrap_or("none"),
                        header.project_id
                    ),
                );
            }
        }
    }
    if crate::runner_head::switch_harness::switch_is_open(c, agent)? {
        report.refuse(
            "harness_switch",
            agent,
            "reserved: a harness switch is open for the agent",
        );
    }
    if let Some(freeze) = active_cut(c, agent)? {
        report.refuse(
            "agent_move_freeze",
            agent,
            format!("reserved: a move from this computer is freezing the agent (cut {freeze})"),
        );
    }
    if let Some(other) = active(c, agent)? {
        report.refuse(
            "agent_move_incoming",
            &other,
            "reserved: another incoming move of the agent is in progress",
        );
    }
    if c.query_row(
        "SELECT EXISTS(SELECT 1 FROM residence_flip WHERE agent_id=?1 AND phase NOT IN ('completed','quarantined','failed'))",
        [agent],
        |r| r.get::<_, bool>(0),
    )? {
        report.refuse(
            "residence_flip",
            agent,
            "flip_in_progress: a residence flip of the agent is in progress",
        );
    }
    if !allow_archived_head
        && c.query_row(
            "SELECT EXISTS(SELECT 1 FROM runner_head_binding WHERE agent_id=?1)",
            [agent],
            |r| r.get::<_, bool>(0),
        )?
    {
        report.refuse(
            "runner_head_binding",
            agent,
            "live_state: the agent has a head binding here that is neither a leftover nor an older archive's",
        );
    }
    if c.query_row(
        "SELECT EXISTS(SELECT 1 FROM agent_residence r JOIN machine_binding m ON m.machine_id=r.residence_machine_id WHERE r.agent_id=?1 AND m.binding_kind='local')",
        [agent],
        |r| r.get::<_, bool>(0),
    )? {
        report.refuse(
            "agent_residence",
            agent,
            "live_state: the agent's residence is this computer",
        );
    }
    let kept = c
        .prepare_cached("SELECT k.table_name,k.row_key FROM agent_move_tombstone t JOIN agent_move_kept k USING(cut_id) WHERE t.agent_id=?1 ORDER BY k.table_name,k.row_key")?
        .query_map([agent], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for (table, key) in kept {
        let table = membership::table(&table)?;
        if membership::project(c, table, &key).optional()?.is_some() {
            report.refuse(
                table.name,
                &key,
                "collision: a row an earlier departure kept here still exists",
            );
        }
    }
    Ok(())
}
