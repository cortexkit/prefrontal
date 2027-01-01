//! Durable, expendable identity post-images and core-owned local state.
//! No transaction in this module crosses a network await. Snapshot publication
//! and activation deliberately have separate commits so startup can finish a
//! replica-ready activation after a crash.

use std::collections::{BTreeMap, BTreeSet};

use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::agent_registry::{
    AgentResidence, AgentRole, GithubIdentity, ResidenceHarness, ResidenceState,
};
use crate::wake_policy::{end_wake_schedules_for_agent_conn, EndedWakeSchedules};
use crate::{AlfonsoCoreStore, CoreStoreError};
mod live_again;
mod read;
pub(crate) use read::{query_cutover_state, query_placement_snapshot, query_placement_workspace};
mod snapshot_rows;
mod team_notice;
pub(crate) mod terminal_residence;

mod create_recovery;
pub use create_recovery::DueIdentityCreate;

/// SQL expression for the workspace an agent row belongs to, where `alias` is
/// the alias of the `agent` table or view in the surrounding query.
///
/// An agent's stored `workspace_id` is not a reliable workspace: for most
/// heads it holds their own project id (the namespace their name was claimed
/// in), not a workspace row. Project-bound agents (heads and hirees) therefore
/// take the workspace their project is placed in, from `agent_placement`, the
/// local copy of Entorhinal's project placement that the projects consumer
/// keeps current. An unplaced project, or one the copy does not list yet,
/// gives no workspace. Agents without a project (assistants and workspace
/// heads) keep their stored value, which for a workspace head is the
/// workspace it heads.
pub fn placement_workspace_sql(alias: &str) -> String {
    format!(
        "CASE WHEN {alias}.project_id IS NULL THEN {alias}.workspace_id \
         ELSE (SELECT placed.workspace_id FROM agent_placement placed \
         WHERE placed.project_id={alias}.project_id) END"
    )
}

pub(crate) fn workspace_names_available(
    conn: &Connection,
    read_only: bool,
) -> rusqlite::Result<bool> {
    // Read-only startup skips migrations and can serve an older replica.
    if !read_only {
        return Ok(true);
    }
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='agent_placement_workspace' AND type='table')",
        [],
        |row| row.get(0),
    )
}

/// Called once when opening a store, never on an agent read/write hot path.
pub(crate) fn detect_cut_at_open(conn: &Connection) -> rusqlite::Result<bool> {
    conn.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='agent_identity_cutover')", [], |r| r.get(0))
}

/// A disk that refused is not a refusal to import: the caller tries again.
fn zero_import_io(error: std::io::Error) -> CoreStoreError {
    CoreStoreError::with_kind(
        format!("zero_import_file: {error}"),
        crate::CoreStoreErrorKind::Backend,
    )
}

/// Fill the empty import database under another name and rename it into place,
/// so a stop in between never leaves a half-written file under the real name.
fn write_zero_import_file(path: &std::path::Path) -> std::io::Result<()> {
    let unfinished = path.with_extension("sqlite.new");
    let mut journal = unfinished.clone().into_os_string();
    journal.push("-journal");
    for leftover in [&unfinished, &std::path::PathBuf::from(journal)] {
        match std::fs::remove_file(leftover) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
    }
    let connection = Connection::open(&unfinished).map_err(std::io::Error::other)?;
    connection
        .execute_batch("PRAGMA journal_mode=DELETE; PRAGMA user_version=1;")
        .map_err(std::io::Error::other)?;
    drop(connection);
    std::fs::File::options()
        .write(true)
        .open(&unfinished)?
        .sync_all()?;
    std::fs::rename(&unfinished, path)?;
    path.parent().map_or(Ok(()), sync_zero_import_directory)
}

fn sync_zero_import_directory(path: &std::path::Path) -> std::io::Result<()> {
    #[cfg(windows)]
    let directory = {
        use std::os::windows::fs::OpenOptionsExt;

        const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x0200_0000;
        // Windows needs backup semantics to open a directory and write access
        // to flush it with FlushFileBuffers.
        std::fs::File::options()
            .write(true)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
            .open(path)?
    };
    #[cfg(not(windows))]
    let directory = std::fs::File::open(path)?;

    directory.sync_all()
}

impl AlfonsoCoreStore {
    /// Prepare the internal zero-import intent before any upstream send. Only a
    /// ledger genuinely absent before migration qualifies, even after restore.
    pub fn prepare_agent_identity_zero_import(
        &self,
        now: i64,
    ) -> Result<Option<RelayIntent>, CoreStoreError> {
        if self.agent_identity_cutover_state()? != Some(CutoverState::AwaitingImport) {
            return Ok(None);
        }
        if let Some(enrollment) = self.agent_identity_import_enrollment()? {
            let key = enrollment["request_key"]
                .as_str()
                .ok_or_else(|| CoreStoreError::new("invalid import enrollment".into()))?;
            let zero: bool = self.with_conn(|c| c.query_row("SELECT provenance='zero_import' FROM agent_identity_import_enrollment WHERE request_key=?1", [key], |r| r.get(0)))?;
            return if zero {
                self.agent_identity_relay_intent(key)
            } else {
                Ok(None)
            };
        }
        let eligible: bool = self.with_conn(|c| {
            c.query_row(
                "SELECT zero_import_eligible=1 FROM agent_identity_cutover WHERE singleton=1",
                [],
                |r| r.get(0),
            )
        })?;
        if !eligible {
            return Err(CoreStoreError::new("zero_import_ineligible: registry ledger predates this open; use a verified operator source, or delete the never-served store only with uncut upstream".into()));
        }
        let db: String = self.with_conn(|c| {
            c.query_row(
                "SELECT file FROM pragma_database_list WHERE name='main'",
                [],
                |r| r.get(0),
            )
        })?;
        let path = std::path::Path::new(&db).with_file_name("agent-registry-zero-import.sqlite");
        let empty = match std::fs::metadata(&path) {
            // An earlier version created the file first and filled it afterwards.
            // Only a stop between the two leaves it without a byte.
            Ok(file) => file.len() == 0,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => true,
            Err(e) => return Err(zero_import_io(e)),
        };
        if empty {
            write_zero_import_file(&path).map_err(zero_import_io)?;
        }
        let path = path.to_string_lossy().into_owned();
        if std::path::Path::new(&format!("{path}-wal")).exists()
            || std::path::Path::new(&format!("{path}-shm")).exists()
        {
            return Err(CoreStoreError::new("zero_import_file: closed rollback-journal SQLite required; never overwrite the existing file".into()));
        }
        let c = Connection::open_with_flags(&path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .map_err(|e| CoreStoreError::new(format!("zero_import_file: {e}")))?;
        let tables: i64 = c
            .query_row(
                "SELECT count(*) FROM sqlite_schema WHERE type='table'",
                [],
                |r| r.get(0),
            )
            .map_err(|e| CoreStoreError::new(format!("zero_import_file: {e}")))?;
        let mode: String = c
            .query_row("PRAGMA journal_mode", [], |r| r.get(0))
            .map_err(|e| CoreStoreError::new(e.to_string()))?;
        if tables != 0 || mode != "delete" {
            return Err(CoreStoreError::new("zero_import_file: existing file must have no tables and rollback journal; never overwritten".into()));
        }
        drop(c);
        use sha2::{Digest, Sha256};
        let bytes = std::fs::read(&path).map_err(|e| CoreStoreError::new(e.to_string()))?;
        if !bytes.starts_with(b"SQLite format 3\0") {
            return Err(CoreStoreError::new(
                "zero_import_file: existing file is not initialized SQLite; never overwritten"
                    .into(),
            ));
        }
        let digest = format!("sha256:{:x}", Sha256::digest(&bytes));
        self.with_conn(|c| {
            let tx = c.unchecked_transaction()?;
            let pending: bool = tx.query_row("SELECT state='awaiting_import' AND zero_import_eligible=1 AND NOT EXISTS(SELECT 1 FROM agent_identity_import_enrollment WHERE retired_at_ms IS NULL) FROM agent_identity_cutover WHERE singleton=1", [], |r| r.get(0))?;
            if !pending { return Err(invalid("zero-import enrollment changed; retry startup")); }
            let key: String = tx.query_row("SELECT lower(hex(randomblob(16)))", [], |r| r.get(0))?;
            let body = json!({"snapshot_path":path,"request_key":key});
            tx.execute("INSERT INTO agent_identity_relay(request_key,key_origin,op,frozen_body_json,admitted_at_ms,created_at_ms,updated_at_ms) VALUES(?1,'server','agent.import',?2,?3,?3,?3)", params![key,body.to_string(),now])?;
            tx.execute("INSERT INTO agent_identity_import_enrollment(request_key,snapshot_path,digest,registry_version,agent_count,claim_count,provenance,enrolled_at_ms) VALUES(?1,?2,?3,0,0,0,'zero_import',?4)", params![key,path,digest,now])?;
            let intent = load_relay(&tx,&key)?.ok_or_else(|| invalid("missing zero-import intent"))?;
            tx.commit()?;
            Ok(Some(intent))
        })
    }
}

pub(crate) fn ensure_runtime(c: &Connection, id: &str, now: i64) -> rusqlite::Result<()> {
    c.execute("INSERT OR IGNORE INTO agent_runtime(agent_id,updated_at_ms) SELECT ?1,?2 WHERE EXISTS(SELECT 1 FROM core_agent WHERE agent_id=?1 AND terminal_reason IS NULL)", params![id,now])?;
    Ok(())
}

/// Post-cut local writers keep the SQL liveness fence even when their caller
/// already loaded a live row. Neither creation nor mutation may touch a terminal
/// agent's retained local history, and identity generations are never advanced.
pub(crate) fn write_persona_ref(
    c: &Connection,
    id: &str,
    persona_ref: Option<&str>,
    now: i64,
) -> rusqlite::Result<usize> {
    ensure_runtime(c, id, now)?;
    c.execute(
        "UPDATE agent_runtime SET persona_ref=?2,updated_at_ms=?3 WHERE agent_id=?1 AND EXISTS(SELECT 1 FROM core_agent WHERE agent_id=?1 AND terminal_reason IS NULL)",
        params![id, persona_ref, now],
    )
}

pub(crate) fn write_residence(
    c: &Connection,
    id: &str,
    residence: &AgentResidence,
    now: i64,
) -> rusqlite::Result<usize> {
    let old = c.query_row(concat!("SELECT residence_harness,residence_address_json FROM agent WHERE agent_id=?1 AND residence_harness IS NOT NULL", " AND role IN ", crate::agent_registry::fonso_roles_sql!()), [id], |r| Ok((r.get::<_, String>(0)?,r.get::<_, String>(1)?))).optional()?;
    let changed = c.execute("UPDATE agent_residence SET residence_machine_id=?2,residence_harness=?3,residence_address_json=?4,residence_epoch=?5,residence_state=?6,updated_at_ms=?7 WHERE agent_id=?1 AND EXISTS(SELECT 1 FROM core_agent WHERE agent_id=?1 AND terminal_reason IS NULL)",params![id,residence.machine_id,residence.harness.as_str(),residence.address_json,residence.epoch,residence.state.as_str(),now])?;
    if changed == 1 {
        crate::released_here::clear_on_local_live(c, id)?;
        crate::head_reader::close_head(c, id, "head_moved", now)?;
        if let Some((harness, address)) = old {
            crate::room_residence_identity::follow_residence(c, id, &harness, &address, residence)?;
        }
    }
    Ok(changed)
}

pub(crate) fn write_residence_state(
    c: &Connection,
    id: &str,
    state: &str,
    now: i64,
) -> rusqlite::Result<usize> {
    let changed = c.execute("UPDATE agent_residence SET residence_state=?2,updated_at_ms=?3 WHERE agent_id=?1 AND EXISTS(SELECT 1 FROM core_agent WHERE agent_id=?1 AND terminal_reason IS NULL)",params![id,state,now])?;
    if changed == 1 && state == "live" {
        crate::released_here::clear_on_local_live(c, id)?;
    }
    Ok(changed)
}
pub(crate) fn resume_failed_residence(
    c: &Connection,
    id: &str,
    now: i64,
) -> rusqlite::Result<usize> {
    let changed = c.execute("UPDATE agent_residence SET residence_state='live',updated_at_ms=?2 WHERE agent_id=?1 AND residence_state IN ('migrating','forced_flip_pending') AND EXISTS(SELECT 1 FROM core_agent WHERE agent_id=?1 AND terminal_reason IS NULL) AND NOT EXISTS(SELECT 1 FROM agent_move_incoming WHERE agent_id=?1 AND phase<>'done') AND NOT EXISTS(SELECT 1 FROM agent_move_tombstone WHERE agent_id=?1)",params![id,now])?;
    if changed == 1 {
        crate::released_here::clear_on_local_live(c, id)?;
    }
    Ok(changed)
}

pub(crate) fn rekey_residence_machine(
    c: &Connection,
    old: &str,
    new: &str,
) -> rusqlite::Result<usize> {
    // Renaming a machine binding must also move residences without a live identity.
    let sql = "UPDATE agent_residence SET residence_machine_id=?2 WHERE residence_machine_id=?1";
    c.execute(sql, [old, new])
}

pub(crate) fn write_flip_destination(
    c: &Connection,
    flip: &crate::agent_registry::ResidenceFlipRow,
    now: i64,
) -> rusqlite::Result<usize> {
    check_live(c, &flip.agent_id)?;
    c.execute("INSERT OR IGNORE INTO agent_residence(agent_id,updated_at_ms) SELECT ?1,?2 WHERE EXISTS(SELECT 1 FROM core_agent WHERE agent_id=?1 AND terminal_reason IS NULL)",params![flip.agent_id,now])?;
    let changed = match (flip.source_machine_id.as_deref(),flip.source_harness,flip.source_address_json.as_deref()) {
        (Some(machine),Some(harness),Some(address)) => c.execute("UPDATE agent_residence SET residence_machine_id=?3,residence_harness=?4,residence_address_json=?5,residence_epoch=?6,residence_state='migrating',updated_at_ms=?7 WHERE agent_id=?1 AND residence_machine_id=?8 AND residence_harness=?9 AND residence_address_json=?10 AND residence_epoch=?2 AND EXISTS(SELECT 1 FROM core_agent WHERE agent_id=?1 AND terminal_reason IS NULL)",params![flip.agent_id,flip.starting_epoch,flip.destination_machine_id,flip.destination_harness.as_str(),flip.destination_address_json,flip.starting_epoch+1,now,machine,harness.as_str(),address]),
        (None,None,None) => c.execute("UPDATE agent_residence SET residence_machine_id=?2,residence_harness=?3,residence_address_json=?4,residence_epoch=?5,residence_state='migrating',updated_at_ms=?6 WHERE agent_id=?1 AND residence_machine_id IS NULL AND residence_harness IS NULL AND residence_address_json IS NULL AND residence_epoch IS NULL AND residence_state IS NULL AND EXISTS(SELECT 1 FROM core_agent WHERE agent_id=?1 AND terminal_reason IS NULL)",params![flip.agent_id,flip.destination_machine_id,flip.destination_harness.as_str(),flip.destination_address_json,flip.starting_epoch+1,now]),
        _ => Err(rusqlite::Error::InvalidQuery),
    }?;
    if changed == 1 {
        crate::released_here::record_move(c, flip, now)?;
        crate::room_residence_identity::follow_flip(c, flip)?;
    }
    Ok(changed)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CutoverState {
    AwaitingImport,
    ImportCommitted,
    ReplicaReady,
    Active,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AppliedPair {
    pub incarnation: String,
    pub generation: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RelayIntent {
    pub request_key: String,
    pub key_origin: String,
    pub op: String,
    pub body: Value,
    pub outcome_kind: Option<String>,
    pub outcome: Option<Value>,
    pub pair: Option<AppliedPair>,
    pub agent_id: Option<String>,
}

fn load_relay(c: &Connection, key: &str) -> rusqlite::Result<Option<RelayIntent>> {
    c.query_row("SELECT request_key,key_origin,op,frozen_body_json,outcome_kind,outcome_json,incarnation,generation,agent_id FROM agent_identity_relay WHERE request_key=?1", [key], |r| {
        let body: String = r.get(3)?;
        let outcome: Option<String> = r.get(5)?;
        let incarnation: Option<String> = r.get(6)?;
        Ok(RelayIntent {request_key:r.get(0)?,key_origin:r.get(1)?,op:r.get(2)?,body:serde_json::from_str(&body).map_err(|_|invalid("invalid frozen relay body"))?,outcome_kind:r.get(4)?,outcome:outcome.map(|s|serde_json::from_str(&s)).transpose().map_err(|_|invalid("invalid relay outcome"))?,pair:incarnation.map(|incarnation| Ok::<_,rusqlite::Error>(AppliedPair {incarnation,generation:r.get(7)?})).transpose()?,agent_id:r.get(8)?})
    }).optional()
}

impl AlfonsoCoreStore {
    /// Reopen a prepared cut store without installing the production cut chain.
    /// The cut release will use the ordinary open path once its chain ships.
    #[cfg(any(test, feature = "fault-seams"))]
    pub fn reopen_agent_identity_for_test(
        descriptor: &cortexkit_store_types::StorageDescriptor,
    ) -> Result<Self, CoreStoreError> {
        let store = cortexkit_store::open_sqlite(descriptor)
            .map_err(|e| CoreStoreError::new(e.to_string()))?;
        crate::statement_cache::size_statement_caches(&store)?;
        store
            .with_conn(crate::bus_peer::register_functions)
            .map_err(|e| CoreStoreError::new(e.to_string()))?;
        let cut = store
            .with_conn(detect_cut_at_open)
            .map_err(|e| CoreStoreError::new(e.to_string()))?;
        Ok(Self::from_connection(
            crate::CoreConnection::ReadWrite(store.into()),
            cut,
        ))
    }

    pub fn agent_identity_relay_intent(
        &self,
        key: &str,
    ) -> Result<Option<RelayIntent>, CoreStoreError> {
        self.with_conn(|c| load_relay(c, key))
    }

    /// Admission is rechecked by the module before consulting this cache. An
    /// insert race returns the winner's frozen body, never replaces its intent.
    pub fn freeze_agent_identity_relay(
        &self,
        intent: &RelayIntent,
        local: Option<&Value>,
        harness: Option<&str>,
        session: Option<&str>,
        now: i64,
    ) -> Result<RelayIntent, CoreStoreError> {
        self.freeze_agent_identity_relay_with_hire(intent, local, harness, session, now, None)
    }

    pub fn freeze_agent_identity_relay_with_hire(
        &self,
        intent: &RelayIntent,
        local: Option<&Value>,
        harness: Option<&str>,
        session: Option<&str>,
        now: i64,
        marker: Option<&crate::hire_request::CatalogHireMarker<'_>>,
    ) -> Result<RelayIntent, CoreStoreError> {
        self.with_conn(|c| {
            let tx = c.unchecked_transaction()?;
            let inserted = tx.execute("INSERT OR IGNORE INTO agent_identity_relay(request_key,key_origin,op,frozen_body_json,caller_harness,caller_session,admitted_at_ms,created_at_ms,updated_at_ms) VALUES(?1,?2,?3,?4,?5,?6,?7,?7,?7)",params![intent.request_key,intent.key_origin,intent.op,intent.body.to_string(),harness,session,now])?;
            if inserted == 1 && crate::hire_request::given_up::ended(&tx, &intent.request_key)? {
                return Err(invalid(crate::hire_request::given_up::CODE));
            }
            let saved = load_relay(&tx,&intent.request_key)?.ok_or_else(||invalid("relay insert failed"))?;
            if saved.op != intent.op { return Err(invalid("request_key_reused_across_ops")); }
            if let Some(local) = local {
                tx.execute("INSERT OR IGNORE INTO agent_identity_create_continuation(request_key,local_fields_json) VALUES(?1,?2)",params![intent.request_key,local.to_string()])?;
            }
            if let Some(marker) = marker.filter(|_| inserted == 1) {
                crate::hire_request::freeze_marker(&tx, marker)?;
            }
            tx.commit()?;
            Ok(saved)
        })
    }

    pub fn begin_agent_identity_relay_attempt(
        &self,
        key: &str,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|c| {
            let tx=c.unchecked_transaction()?;
            let imported: bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM agent_identity_relay WHERE request_key=?1 AND op='agent.import')",[key],|r|r.get(0))?;
            if imported {
                let current:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM agent_identity_import_enrollment WHERE request_key=?1 AND retired_at_ms IS NULL)",[key],|r|r.get(0))?;
                if !current {return Err(invalid("enrollment_mismatch"));}
            }
            tx.execute("UPDATE agent_identity_relay SET attempt=attempt+1,in_flight=1,updated_at_ms=?2 WHERE request_key=?1",params![key,now])?;
            tx.execute("UPDATE agent_identity_import_enrollment SET attempt=attempt+1,in_flight=1 WHERE request_key=?1 AND retired_at_ms IS NULL",[key])?;
            tx.commit()
        })
    }

    pub fn record_agent_identity_relay_outcome(
        &self,
        key: &str,
        kind: &str,
        outcome: &Value,
        pair: Option<&AppliedPair>,
        agent_id: Option<&str>,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|c| {
            let tx=c.unchecked_transaction()?;
            // A late ambiguous reply cannot erase a definite committed receipt
            // from a concurrent same-key attempt.
            tx.execute("UPDATE agent_identity_relay SET in_flight=0,outcome_kind=?2,outcome_json=?3,incarnation=?4,generation=?5,agent_id=?6,updated_at_ms=?7 WHERE request_key=?1 AND (outcome_kind IS NOT 'success' OR ?2='success')",params![key,kind,outcome.to_string(),pair.map(|p|&p.incarnation),pair.map(|p|p.generation),agent_id,now])?;
            tx.execute("UPDATE agent_identity_create_continuation SET agent_id=?2 WHERE request_key=?1 AND agent_id IS NULL",params![key,agent_id])?;
            let enrollment=tx.execute("UPDATE agent_identity_import_enrollment SET in_flight=0,outcome_kind=?2,outcome_json=?3 WHERE request_key=?1 AND retired_at_ms IS NULL AND (outcome_kind IS NOT 'success' OR ?2='success')",params![key,kind,outcome.to_string()])?;
            if enrollment==1 && kind=="success" {
                tx.execute("UPDATE agent_identity_cutover SET state='import_committed' WHERE singleton=1 AND state='awaiting_import'",[])?;
            }
            tx.commit()
        })
    }

    /// Read the frozen local registration inputs before the residence is bound.
    pub fn agent_identity_create_local_fields(&self, key: &str) -> Result<Value, CoreStoreError> {
        self.with_conn(|c| {
            let local: String = c.query_row("SELECT local_fields_json FROM agent_identity_create_continuation WHERE request_key=?1", [key], |r| r.get(0))?;
            serde_json::from_str(&local).map_err(|_| invalid("invalid local create fields"))
        })
    }

    /// Bind and finish the continuation in the same transaction as the head
    /// scope and local defaults. A competing Pi claim or flip is not replaced.
    pub fn finish_agent_identity_create(
        &self,
        key: &str,
        id: &str,
        now: i64,
    ) -> Result<String, CoreStoreError> {
        self.with_conn(|c| {
            let tx=crate::board_generations::transaction(c)?;
            let (state,local):(String,String)=tx.query_row("SELECT state,local_fields_json FROM agent_identity_create_continuation WHERE request_key=?1",[key],|r|Ok((r.get(0)?,r.get(1)?)))?;
            if state!="pending" { return Ok(state); }
            let local:Value=serde_json::from_str(&local).map_err(|_|invalid("invalid local create fields"))?;
            let persona=local["persona_ref"].as_str();
            let (bound, epoch)=if local["rootless_hire"]==true {
                check_live(&tx,id)?;
                let already_resident: bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM agent_residence WHERE agent_id=?1 AND residence_machine_id IS NOT NULL)",[id],|r|r.get(0))?;
                if !already_resident {
                    // Finish the local create without binding a session. The hire starts it later.
                    tx.execute("INSERT INTO agent_runtime(agent_id,persona_ref,updated_at_ms) VALUES(?1,?2,?3) ON CONFLICT(agent_id) DO UPDATE SET persona_ref=coalesce(excluded.persona_ref,agent_runtime.persona_ref)",params![id,persona,now])?;
                }
                (!already_resident,None)
            } else {
                let r=&local["residence"];
                let harness=r["harness"].as_str().and_then(ResidenceHarness::parse).ok_or_else(||invalid("invalid local create harness"))?;
                let residence=AgentResidence {machine_id:r["machine_id"].as_str().ok_or_else(||invalid("invalid local create machine"))?.into(),harness,address_json:r["address_json"].as_str().ok_or_else(||invalid("invalid local create address"))?.into(),epoch:0,state:ResidenceState::Live};
                let bound=first_bind_in_connection(&tx,id,&residence,persona,now)?;
                (bound,bound.then_some(residence.epoch))
            };
            let state=if bound {"bound"} else {"bound_elsewhere"};
            tx.execute("UPDATE agent_identity_create_continuation SET state=?2,agent_id=?3,bound_residence_epoch=?4,completed_at_ms=?5 WHERE request_key=?1",params![key,state,id,epoch,now])?;
            tx.execute("UPDATE agent_identity_relay SET completed_at_ms=?2 WHERE request_key=?1",params![key,now])?;
            tx.commit_at(now)?;
            Ok(state.to_string())
        })
    }

    pub fn close_agent_identity_relay(&self, key: &str, now: i64) -> Result<(), CoreStoreError> {
        self.with_conn(|c| {
            let tx=c.unchecked_transaction()?;
            tx.execute("UPDATE agent_identity_create_continuation SET state='closed',completed_at_ms=?2 WHERE request_key=?1 AND state='pending'",params![key,now])?;
            tx.execute("UPDATE agent_identity_relay SET completed_at_ms=?2 WHERE request_key=?1",params![key,now])?;
            tx.commit()
        })
    }

    pub fn agent_identity_import_enrollment(&self) -> Result<Option<Value>, CoreStoreError> {
        self.with_conn(|c| c.query_row("SELECT request_key,snapshot_path,digest,in_flight,outcome_kind,outcome_json FROM agent_identity_import_enrollment WHERE retired_at_ms IS NULL",[],|r| {
            let raw:Option<String>=r.get(5)?;
            Ok(json!({"request_key":r.get::<_,String>(0)?,"path":r.get::<_,String>(1)?,"digest":r.get::<_,String>(2)?,"in_flight":r.get::<_,bool>(3)?,"outcome_kind":r.get::<_,Option<String>>(4)?,"outcome":raw.map(|s|serde_json::from_str::<Value>(&s)).transpose().map_err(|_|invalid("invalid import outcome"))?}))
        }).optional())
    }

    pub fn agent_identity_import_source_facts(
        &self,
    ) -> Result<(i64, i64, i64, Option<i64>), CoreStoreError> {
        self.with_conn(|c| c.query_row("SELECT pre_migration_registry_version,source_agent_count,source_claim_count,source_max_updated_at_ms FROM agent_identity_cutover WHERE singleton=1",[],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))))
    }

    /// Serialize enrollment changes with attempts. An unreplied/ambiguous send
    /// blocks a new source even after a process restart.
    pub fn enroll_agent_identity_import(
        &self,
        intent: &RelayIntent,
        path: &str,
        digest: &str,
        session: &str,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|c| {
            let tx=c.unchecked_transaction()?;
            let old:Option<(String,String,String,bool,Option<String>)>=tx.query_row("SELECT request_key,snapshot_path,digest,in_flight,outcome_kind FROM agent_identity_import_enrollment WHERE retired_at_ms IS NULL",[],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?))).optional()?;
            if let Some((key,p,d,in_flight,outcome))=old {
                if key==intent.request_key && p==path && d==digest { return Ok(true); }
                if in_flight || !matches!(outcome.as_deref(),Some("refusal"|"not_sent")) || key==intent.request_key { return Ok(false); }
                tx.execute("UPDATE agent_identity_import_enrollment SET retired_at_ms=?2 WHERE request_key=?1",params![key,now])?;
                tx.execute("UPDATE agent_identity_relay SET completed_at_ms=?2 WHERE request_key=?1",params![key,now])?;
            }
            tx.execute("INSERT INTO agent_identity_relay(request_key,key_origin,op,frozen_body_json,caller_session,admitted_at_ms,created_at_ms,updated_at_ms) VALUES(?1,?2,?3,?4,?5,?6,?6,?6)",params![intent.request_key,intent.key_origin,intent.op,intent.body.to_string(),session,now])?;
            tx.execute("INSERT INTO agent_identity_import_enrollment(request_key,snapshot_path,digest,registry_version,agent_count,claim_count,max_updated_at_ms,provenance,enrolled_by_session,enrolled_at_ms) SELECT ?1,?2,?3,pre_migration_registry_version,source_agent_count,source_claim_count,source_max_updated_at_ms,'operator',?4,?5 FROM agent_identity_cutover WHERE singleton=1 AND state='awaiting_import'",params![intent.request_key,path,digest,session,now])?;
            tx.commit()?;
            Ok(true)
        })
    }

    /// Open the import copy read-only. Its ledger is deliberately not consulted:
    /// an operator's consistent dump contains only the carried tables.
    pub fn inspect_agent_identity_import_source(
        path: &std::path::Path,
    ) -> rusqlite::Result<Option<(i64, i64, Option<i64>)>> {
        let c = Connection::open_with_flags(
            path,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?;
        let tables:i64=c.query_row("SELECT count(*) FROM sqlite_schema WHERE type='table' AND name IN ('agent','agent_name_claim')",[],|r|r.get(0))?;
        if tables != 2 {
            return Ok(None);
        }
        c.query_row("SELECT (SELECT count(*) FROM agent),(SELECT count(*) FROM agent_name_claim),max(updated_at_ms) FROM agent",[],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).map(Some)
    }
}

fn required_option<'de, D, T>(d: D) -> Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    Option::deserialize(d)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IdentityAvatar {
    pub genome: String,
    #[serde(rename = "type")]
    pub avatar_type: String,
    #[serde(deserialize_with = "required_option")]
    pub version: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IdentityAgent {
    pub agent_id: String,
    pub name: String,
    pub name_version: i64,
    pub name_normalization_version: i64,
    pub tag: String,
    pub labels: Vec<String>,
    pub role: AgentRole,
    #[serde(deserialize_with = "required_option")]
    pub project_id: Option<String>,
    #[serde(deserialize_with = "required_option")]
    pub workspace_id: Option<String>,
    #[serde(deserialize_with = "required_option")]
    pub avatar: Option<IdentityAvatar>,
    #[serde(deserialize_with = "required_option")]
    pub github_identity: Option<GithubIdentity>,
    pub status: String,
    #[serde(deserialize_with = "required_option")]
    pub merged_into: Option<String>,
    #[serde(deserialize_with = "required_option")]
    pub supervisor_agent_id: Option<String>,
    #[serde(deserialize_with = "required_option")]
    pub request_key: Option<String>,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
    #[serde(deserialize_with = "required_option")]
    pub terminal_at_ms: Option<i64>,
    pub agent_generation: i64,
}

#[derive(Deserialize)]
struct WireAgent(#[serde(deserialize_with = "read_wire_agent")] IdentityAgent);

fn read_snapshot_agents<'de, D>(d: D) -> Result<Vec<IdentityAgent>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Ok(Vec::<WireAgent>::deserialize(d)?
        .into_iter()
        .map(|wire| wire.0)
        .collect())
}

fn read_wire_agent<'de, D>(d: D) -> Result<IdentityAgent, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let mut row = Value::deserialize(d)?;
    // A GitHub binding may grant use of a credential. Never use a binding we
    // cannot read in full, but still apply the rest of the agent's record.
    let mut unreadable_github_identity = false;
    if let Some(identity) = row.get_mut("github_identity") {
        if !identity.is_null() && GithubIdentity::deserialize(&*identity).is_err() {
            *identity = Value::Null;
            unreadable_github_identity = true;
        }
    }
    let agent: IdentityAgent = serde_json::from_value(row).map_err(serde::de::Error::custom)?;
    if unreadable_github_identity {
        tracing::warn!(
            agent_id = %agent.agent_id,
            agent_name = ?agent.name,
            "Ignoring an unreadable GitHub identity from Entorhinal"
        );
    }
    Ok(agent)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IdentityClaim {
    pub claim_id: i64,
    pub agent_id: String,
    pub namespace_kind: String,
    pub namespace_key: String,
    pub normalized_name: String,
    pub name_normalization_version: i64,
    pub display_name: String,
    pub claimed_at_ms: i64,
    #[serde(deserialize_with = "required_option")]
    pub released_at_ms: Option<i64>,
}

impl IdentityClaim {
    fn from_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            claim_id: r.get(0)?,
            agent_id: r.get(1)?,
            namespace_kind: r.get(2)?,
            namespace_key: r.get(3)?,
            normalized_name: r.get(4)?,
            name_normalization_version: r.get(5)?,
            display_name: r.get(6)?,
            claimed_at_ms: r.get(7)?,
            released_at_ms: r.get(8)?,
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IdentitySnapshot {
    pub incarnation: String,
    pub generation: i64,
    #[serde(deserialize_with = "read_snapshot_agents")]
    pub agents: Vec<IdentityAgent>,
    pub claims: Vec<IdentityClaim>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IdentityEntry {
    pub seq: i64,
    pub op: String,
    pub agent_id: String,
    pub agent_generation: i64,
    #[serde(deserialize_with = "read_wire_agent")]
    pub row: IdentityAgent,
    pub claims: Vec<IdentityClaim>,
    #[serde(deserialize_with = "required_option")]
    pub old_display_name: Option<String>,
    #[serde(deserialize_with = "required_option")]
    pub new_display_name: Option<String>,
    #[serde(deserialize_with = "required_option")]
    pub status: Option<String>,
    #[serde(deserialize_with = "required_option")]
    pub merged_into: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IdentityPage {
    pub incarnation: String,
    pub generation: i64,
    pub cursor: i64,
    pub entries: Vec<IdentityEntry>,
}

#[derive(Debug, Clone)]
pub struct AgentIdentityReadModel {
    pub pair: Option<AppliedPair>,
    pub agents: Vec<crate::agent_registry::AgentRow>,
    pub claims: Vec<IdentityClaim>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TerminalReceipt {
    pub agent_id: String,
    pub terminal_reason: String,
    pub terminal_at_ms: i64,
    pub bounced_deliveries: usize,
    pub revoked_flows: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Placement {
    pub project_id: String,
    pub workspace_id: Option<String>,
    pub roots: Vec<String>,
    /// Only set when Entorhinal reports that the project was registered rootless.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub rootless: bool,
}

impl Placement {
    pub fn is_rootless(&self) -> bool {
        self.rootless && self.roots.is_empty()
    }
}
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct PlacementSnapshot {
    pub watermark: String,
    pub last_success_ms: i64,
    pub lag_ms: i64,
    pub projects: Vec<Placement>,
}

pub(crate) fn project_working_root(
    address: Option<&str>,
    binding: Option<String>,
) -> Option<String> {
    address
        .and_then(|v| serde_json::from_str::<serde_json::Value>(v).ok())
        .and_then(|v| v.get("project_root")?.as_str().map(str::to_owned))
        .filter(|root| !root.is_empty())
        .or_else(|| binding.filter(|root| !root.is_empty()))
}

type ProjectInformation = (String, Option<String>, Vec<String>, Option<String>);

/// Read project information on an existing SQLite reader, including an offline snapshot.
pub fn read_agent_project_information(
    conn: &Connection,
    agent_id: &str,
) -> rusqlite::Result<Option<ProjectInformation>> {
    conn.prepare_cached(
        "SELECT a.project_id,p.name,p.roots_json,a.residence_address_json,h.project_root FROM agent a
         LEFT JOIN agent_placement p ON p.project_id=a.project_id
         LEFT JOIN runner_head_binding h ON h.agent_id=a.agent_id
         WHERE a.agent_id=?1 AND a.project_id IS NOT NULL",
    )?
    .query_row([agent_id], |r| {
        let roots: Option<String> = r.get(2)?;
        Ok((
            r.get(0)?,
            r.get(1)?,
            roots.and_then(|v| serde_json::from_str(&v).ok()).unwrap_or_default(),
            project_working_root(r.get::<_, Option<String>>(3)?.as_deref(), r.get(4)?),
        ))
    })
    .optional()
}

#[cfg(test)]
#[path = "agent_identity_replica/project_information_tests.rs"]
mod project_information_tests;

/// Refusals at approval time are distinct from storage failures so consent
/// intake can retain their typed detail when an installation is refused.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SettleRefusal {
    pub code: String,
    pub message: String,
    pub detail: Value,
}
impl std::fmt::Display for SettleRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.code, self.message)
    }
}
impl std::error::Error for SettleRefusal {}
impl SettleRefusal {
    pub(crate) fn sql_error(self) -> rusqlite::Error {
        rusqlite::Error::ToSqlConversionFailure(Box::new(self))
    }
}
pub(crate) fn check_live(conn: &Connection, id: &str) -> rusqlite::Result<()> {
    let row: Option<(Option<String>, Option<i64>, Option<String>)> = conn.query_row(
        "SELECT terminal_reason,terminal_at_ms,merged_into_agent_id FROM agent WHERE agent_id=?1",
        [id], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
    let quarantined = conn.query_row("SELECT EXISTS(SELECT 1 FROM agent_identity_quarantine WHERE agent_id=?1 AND recovered_at_ms IS NULL)", [id], |r| r.get::<_,bool>(0))?;
    let refusal = match row {
        None if quarantined => Some(SettleRefusal {
            code: "agent_quarantined".into(),
            message: "agent authority is quarantined".into(),
            detail: json!({"agent_id":id}),
        }),
        None => Some(SettleRefusal {
            code: "unknown_agent".into(),
            message: "agent is absent from the identity registry".into(),
            detail: json!({"agent_id":id}),
        }),
        Some((Some(reason), at, target)) => {
            let mut gone = json!({"reason":reason,"at":at});
            if let Some(target) = target {
                gone["into_agent_id"] = target.into();
            }
            Some(SettleRefusal {
                code: "gone".into(),
                message: "agent is terminal".into(),
                detail: gone,
            })
        }
        _ if quarantined => Some(SettleRefusal {
            code: "agent_quarantined".into(),
            message: "agent authority is quarantined".into(),
            detail: json!({"agent_id":id}),
        }),
        _ => None,
    };
    if let Some(refusal) = refusal {
        return Err(refusal.sql_error());
    }
    Ok(())
}

fn invalid(message: &str) -> rusqlite::Error {
    rusqlite::Error::InvalidParameterName(message.into())
}
fn validate_pair(incarnation: &str, generation: i64) -> rusqlite::Result<()> {
    if generation < 0
        || incarnation.len() != 16
        || !incarnation
            .bytes()
            .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
    {
        return Err(invalid("invalid identity pair"));
    }
    Ok(())
}
fn validate_agent(a: &IdentityAgent) -> rusqlite::Result<()> {
    let terminal = matches!(a.status.as_str(), "retired" | "merged");
    if a.agent_id.is_empty()
        || a.name_version <= 0
        || a.name_normalization_version != 1
        || a.agent_generation <= 0
        || a.created_at_ms < 0
        || a.updated_at_ms < 0
        || a.terminal_at_ms.is_some_and(|at| at < 0)
        || !matches!(a.status.as_str(), "live" | "retired" | "merged")
        || terminal != a.terminal_at_ms.is_some()
        || (a.status == "merged") != a.merged_into.is_some()
    {
        return Err(invalid("invalid identity row"));
    }
    Ok(())
}
fn validate_claim(c: &IdentityClaim) -> rusqlite::Result<()> {
    if c.claim_id <= 0
        || c.agent_id.is_empty()
        || c.name_normalization_version != 1
        || !matches!(c.namespace_kind.as_str(), "assistant" | "workspace")
        || c.claimed_at_ms < 0
        || c.released_at_ms.is_some_and(|at| at < 0)
    {
        return Err(invalid("invalid identity claim"));
    }
    Ok(())
}
struct EncodedAgent {
    labels: String,
    github_identity: Option<String>,
    row: String,
}

impl EncodedAgent {
    fn new(a: &IdentityAgent) -> Self {
        Self {
            labels: serde_json::to_string(&a.labels).unwrap(),
            github_identity: a
                .github_identity
                .as_ref()
                .map(|v| serde_json::to_string(v).unwrap()),
            row: serde_json::to_string(a).unwrap(),
        }
    }

    fn write(&self, conn: &Connection, a: &IdentityAgent, exists: bool) -> rusqlite::Result<()> {
        // An UPSERT still runs BEFORE INSERT triggers on a conflict. Use UPDATE
        // for existing agents so board invalidation runs once, not twice.
        let sql = if exists {
            "UPDATE agent_identity_replica_agent SET name=?2,name_version=?3,name_normalization_version=?4,tag=?5,labels_json=?6,role=?7,project_id=?8,workspace_id=?9,avatar_genome=?10,avatar_type=?11,avatar_version=?12,github_identity_json=?13,terminal_reason=?14,merged_into_agent_id=?15,supervisor_agent_id=?16,request_key=?17,created_at_ms=?18,updated_at_ms=?19,terminal_at_ms=?20,generation=?21,row_json=?22 WHERE agent_id=?1"
        } else {
            "INSERT INTO agent_identity_replica_agent(agent_id,name,name_version,name_normalization_version,tag,labels_json,role,project_id,workspace_id,avatar_genome,avatar_type,avatar_version,github_identity_json,terminal_reason,merged_into_agent_id,supervisor_agent_id,request_key,created_at_ms,updated_at_ms,terminal_at_ms,generation,row_json) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19,?20,?21,?22)"
        };
        conn.prepare_cached(sql)?.execute(params![
            a.agent_id,
            a.name,
            a.name_version,
            a.name_normalization_version,
            a.tag,
            self.labels,
            a.role.as_str(),
            a.project_id,
            a.workspace_id,
            a.avatar.as_ref().map(|v| &v.genome),
            a.avatar.as_ref().map(|v| &v.avatar_type),
            a.avatar.as_ref().and_then(|v| v.version),
            self.github_identity,
            match a.status.as_str() {
                "retired" => Some("deleted"),
                "merged" => Some("merged"),
                _ => None,
            },
            a.merged_into,
            a.supervisor_agent_id,
            a.request_key,
            a.created_at_ms,
            a.updated_at_ms,
            a.terminal_at_ms,
            a.agent_generation,
            self.row
        ])?;
        Ok(())
    }
}

#[cfg(test)]
fn put_agent(conn: &Connection, a: &IdentityAgent) -> rusqlite::Result<()> {
    validate_agent(a)?;
    EncodedAgent::new(a).write(conn, a, false)
}
fn put_claim(conn: &Connection, c: &IdentityClaim) -> rusqlite::Result<()> {
    validate_claim(c)?;
    conn.execute("INSERT INTO agent_identity_replica_claim(claim_id,agent_id,namespace_kind,namespace_key,normalized_name,name_normalization_version,display_name,claimed_at_ms,released_at_ms) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9) ON CONFLICT(claim_id) DO UPDATE SET agent_id=excluded.agent_id,namespace_kind=excluded.namespace_kind,namespace_key=excluded.namespace_key,normalized_name=excluded.normalized_name,name_normalization_version=excluded.name_normalization_version,display_name=excluded.display_name,claimed_at_ms=excluded.claimed_at_ms,released_at_ms=excluded.released_at_ms", params![c.claim_id,c.agent_id,c.namespace_kind,c.namespace_key,c.normalized_name,c.name_normalization_version,c.display_name,c.claimed_at_ms,c.released_at_ms])?;
    Ok(())
}

fn remove_scopes(conn: &Connection, id: &str, now: i64) -> rusqlite::Result<()> {
    for (table, kind, removed) in [
        ("session_scope", "session", "removed_at"),
        ("flow_scope", "flow", "removed_at_ms"),
    ] {
        conn.execute(&format!("INSERT OR IGNORE INTO agent_identity_scope_notification(scope_ref,scope_epoch,scope_kind,agent_id,created_at_ms) SELECT scope_ref,scope_epoch,?2,agent_id,?3 FROM {table} WHERE agent_id=?1 AND {removed} IS NULL"), params![id,kind,now])?;
        conn.execute(
            &format!("UPDATE {table} SET {removed}=?2 WHERE agent_id=?1 AND {removed} IS NULL"),
            params![id, now],
        )?;
    }
    Ok(())
}
fn has_terminal_receipt(conn: &Connection, agent_id: &str) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM agent_identity_terminal_receipt WHERE agent_id=?1)",
        [agent_id],
        |r| r.get(0),
    )
}

fn terminal_effects(
    conn: &rusqlite::Transaction<'_>,
    a: &IdentityAgent,
    now: i64,
) -> rusqlite::Result<Option<EndedWakeSchedules>> {
    if a.status == "live" || has_terminal_receipt(conn, &a.agent_id)? {
        return Ok(None);
    }
    let at = a
        .terminal_at_ms
        .ok_or_else(|| invalid("terminal timestamp missing"))?;
    let bounced = if a.status == "retired" {
        crate::agent_registry::bounce_queued_agent_deliveries_for_target(
            conn,
            &a.agent_id,
            &a.name,
            "agent_disposed",
            at,
        )?
    } else {
        0
    };
    conn.execute("UPDATE wake_fire SET superseded_at=?2 WHERE agent_id=?1 AND delivered_at IS NULL AND acked_at IS NULL AND superseded_at IS NULL", params![a.agent_id,at])?;
    let ended =
        end_wake_schedules_for_agent_conn(conn, &a.agent_id, a.merged_into.as_deref(), now)?;
    crate::inbox::retire_agent_tx(conn, &a.agent_id, at, now)?;
    crate::agent_configuration::delete(conn, &a.agent_id)?;
    crate::agent_move::forget_missing_tools(conn, &a.agent_id)?;
    crate::awaited_work::delivery::end_moved_head(conn, &a.agent_id, now)?;
    remove_scopes(conn, &a.agent_id, now)?;
    conn.execute("INSERT INTO agent_identity_terminal_receipt(agent_id,terminal_reason,terminal_at_ms,bounced_deliveries,revoked_flows,recorded_at_ms) VALUES(?1,?2,?3,?4,0,?5)",params![a.agent_id,a.status,at,crate::sql_int::bind(bounced)?,now])?;
    crate::change_seq::queue_agent_change(conn, &a.agent_id, &a.status)?;
    if let Some(survivor) = a.merged_into.as_deref() {
        crate::change_seq::queue_agent_change(conn, survivor, "merged")?;
    }
    terminal_residence::end(conn, &a.agent_id, now)?;
    Ok(ended)
}
fn reconcile(
    conn: &rusqlite::Transaction<'_>,
    now: i64,
) -> rusqlite::Result<Vec<EndedWakeSchedules>> {
    live_again::repair(conn, now)?;
    let agents = conn
        .prepare("SELECT row_json FROM agent_identity_replica_agent")?
        .query_map([], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut ended = Vec::new();
    for bytes in agents {
        let a: IdentityAgent =
            serde_json::from_str(&bytes).map_err(|_| invalid("corrupt replica row"))?;
        ended.extend(terminal_effects(conn, &a, now)?);
        if a.status == "live" {
            conn.execute("UPDATE agent_identity_quarantine SET recovered_at_ms=?2 WHERE agent_id=?1 AND recovered_at_ms IS NULL",params![a.agent_id,now])?;
        }
    }
    // Missing ids are recoverable, not terminal. Keep residence, persona and
    // approvals intact while removing only usable authority scopes.
    let absent = conn.prepare("SELECT agent_id FROM agent_residence UNION SELECT agent_id FROM agent_runtime UNION SELECT agent_id FROM session_scope WHERE agent_id IS NOT NULL UNION SELECT agent_id FROM agent_identity_quarantine WHERE recovered_at_ms IS NULL")?.query_map([],|r|r.get::<_,String>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
    for id in absent {
        if !conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM agent_identity_replica_agent WHERE agent_id=?1)",
            [&id],
            |r| r.get::<_, bool>(0),
        )? {
            conn.execute("INSERT INTO agent_identity_quarantine(agent_id,quarantined_at_ms) VALUES(?1,?2) ON CONFLICT(agent_id) DO UPDATE SET quarantined_at_ms=CASE WHEN recovered_at_ms IS NULL THEN quarantined_at_ms ELSE excluded.quarantined_at_ms END,recovered_at_ms=NULL",params![id,now])?;
            remove_scopes(conn, &id, now)?;
        }
    }
    Ok(ended)
}

#[derive(Debug, PartialEq, Eq)]
struct PageBasis {
    epoch: i64,
    revision: i64,
    active: bool,
    pair: Option<AppliedPair>,
}

fn page_basis(c: &Connection) -> rusqlite::Result<PageBasis> {
    c.query_row("SELECT sync_epoch,read_revision,state='active',incarnation,applied_generation FROM agent_identity_replica_state CROSS JOIN agent_identity_cutover WHERE agent_identity_replica_state.singleton=1 AND agent_identity_cutover.singleton=1", [], |r| {
        let pair = match r.get::<_, Option<String>>(3)? {
            Some(incarnation) => Some(AppliedPair { incarnation, generation: r.get(4)? }),
            None => None,
        };
        Ok(PageBasis {
            epoch: r.get(0)?,
            revision: r.get(1)?,
            active: r.get(2)?,
            pair,
        })
    })
}

fn encode_page(page: &IdentityPage) -> rusqlite::Result<Vec<EncodedAgent>> {
    validate_pair(&page.incarnation, page.generation)?;
    let mut previous = None;
    page.entries
        .iter()
        .map(|entry| {
            if entry.seq <= 0
                || entry.seq > page.cursor
                || previous.is_some_and(|seq| entry.seq <= seq)
            {
                return Err(invalid("invalid or duplicate page seq"));
            }
            previous = Some(entry.seq);
            if !matches!(
                entry.op.as_str(),
                "agent.create"
                    | "agent.rename"
                    | "agent.update_tag"
                    | "agent.set_labels"
                    | "agent.set_avatar"
                    | "agent.set_github_identity"
                    | "agent.set_namespace"
                    | "agent.set_supervisor"
                    | "agent.dispose"
                    | "agent.merge"
                    | "agent.import"
            ) || entry.agent_id != entry.row.agent_id
                || entry.agent_generation != entry.row.agent_generation
                || entry
                    .status
                    .as_ref()
                    .is_some_and(|s| s != &entry.row.status)
                || entry
                    .merged_into
                    .as_ref()
                    .is_some_and(|s| Some(s) != entry.row.merged_into.as_ref())
            {
                return Err(invalid("conflicting identity entry"));
            }
            validate_agent(&entry.row)?;
            if (entry.op == "agent.dispose" && entry.row.status != "retired")
                || (entry.op == "agent.merge" && entry.row.status != "merged")
            {
                return Err(invalid("conflicting terminal entry"));
            }
            let mut claims = BTreeSet::new();
            for claim in &entry.claims {
                validate_claim(claim)?;
                if claim.agent_id != entry.agent_id || !claims.insert(claim.claim_id) {
                    return Err(invalid("conflicting entry claim"));
                }
            }
            Ok(EncodedAgent::new(&entry.row))
        })
        .collect()
}

struct PlannedEntry {
    index: usize,
    // None means identical; Some(false) inserts and Some(true) updates.
    agent_exists: Option<bool>,
    claims: Vec<usize>,
    terminal: bool,
}

struct PagePlan {
    basis: PageBasis,
    entries: Vec<PlannedEntry>,
}

fn plan_page(
    c: &Connection,
    page: &IdentityPage,
    encoded: &[EncodedAgent],
    epoch: i64,
) -> rusqlite::Result<PagePlan> {
    let basis = page_basis(c)?;
    if basis.epoch != epoch {
        return Err(invalid("stale identity sync epoch"));
    }
    let pair = basis
        .pair
        .as_ref()
        .ok_or_else(|| invalid("snapshot_required"))?;
    if pair.incarnation != page.incarnation
        || page.cursor < pair.generation
        || page.cursor > page.generation
    {
        return Err(invalid("snapshot_required"));
    }
    let mut agents = BTreeMap::<&str, String>::new();
    let mut claims = BTreeMap::<i64, IdentityClaim>::new();
    let mut terminals = BTreeSet::new();
    let mut entries = Vec::new();
    let mut agent_query =
        c.prepare_cached("SELECT row_json FROM agent_identity_replica_agent WHERE agent_id=?1")?;
    let mut claim_query = c.prepare_cached("SELECT claim_id,agent_id,namespace_kind,namespace_key,normalized_name,name_normalization_version,display_name,claimed_at_ms,released_at_ms FROM agent_identity_replica_claim WHERE claim_id=?1")?;
    for (index, entry) in page.entries.iter().enumerate() {
        if entry.seq <= pair.generation {
            continue;
        }
        // Compare each entry with earlier resulting agent rows in this page and
        // with the committed replica. A rename followed by a rename-back must replay in order.
        if !agents.contains_key(entry.agent_id.as_str()) {
            if let Some(row) = agent_query
                .query_row([&entry.agent_id], |r| r.get(0))
                .optional()?
            {
                agents.insert(&entry.agent_id, row);
            }
        }
        let old = agents.get(entry.agent_id.as_str());
        let agent_exists = (old != Some(&encoded[index].row)).then_some(old.is_some());
        agents.insert(&entry.agent_id, encoded[index].row.clone());
        let mut changed_claims = Vec::new();
        for (claim_index, claim) in entry.claims.iter().enumerate() {
            if let std::collections::btree_map::Entry::Vacant(slot) = claims.entry(claim.claim_id) {
                if let Some(old) = claim_query
                    .query_row([claim.claim_id], IdentityClaim::from_row)
                    .optional()?
                {
                    slot.insert(old);
                }
            }
            if claims.get(&claim.claim_id) != Some(claim) {
                changed_claims.push(claim_index);
                claims.insert(claim.claim_id, claim.clone());
            }
        }
        let terminal = basis.active
            && entry.row.status != "live"
            && terminals.insert(&entry.agent_id)
            && !has_terminal_receipt(c, &entry.agent_id)?;
        if agent_exists.is_some() || !changed_claims.is_empty() || terminal {
            entries.push(PlannedEntry {
                index,
                agent_exists,
                claims: changed_claims,
                terminal,
            });
        }
    }
    Ok(PagePlan { basis, entries })
}

fn apply_page_plan(
    c: &Connection,
    page: &IdentityPage,
    encoded: &[EncodedAgent],
    plan: &PagePlan,
    now: i64,
) -> rusqlite::Result<bool> {
    let tx = crate::board_generations::transaction(c)?;
    // A snapshot replacement, another page, a new sync epoch or activation may
    // have committed while we diffed on a reader. Never apply a stale plan.
    if page_basis(&tx)? != plan.basis {
        return Ok(false);
    }
    let mut moves = team_notice::Moves::default();
    let mut ended = Vec::new();
    for planned in &plan.entries {
        let entry = &page.entries[planned.index];
        if let Some(exists) = planned.agent_exists {
            let previous: Option<(Option<String>, Option<String>)> = tx
                .query_row(
                    concat!(
                        "SELECT project_id, ",
                        team_notice::previous_supervisor_sql!(),
                        " FROM agent_identity_replica_agent WHERE agent_id=?1"
                    ),
                    [&entry.agent_id],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()?;
            let (previous_project, previous_supervisor) = previous.unwrap_or_default();
            moves.record(previous_supervisor.as_deref(), &entry.row);
            encoded[planned.index].write(&tx, &entry.row, exists)?;
            if previous_project.is_none() {
                crate::attribution::resolve_head_project(
                    &tx,
                    &entry.agent_id,
                    entry.row.project_id.as_deref(),
                    now,
                )?;
            }
            if !exists {
                crate::change_seq::queue_agent_change(&tx, &entry.agent_id, "created")?;
                crate::change_seq::queue_agent_flow_status(&tx, &entry.agent_id)?;
            }
        }
        for &index in &planned.claims {
            put_claim(&tx, &entry.claims[index])?;
        }
        if planned.terminal {
            ended.extend(terminal_effects(&tx, &entry.row, now)?);
        }
    }
    moves.file(&tx, now)?;
    // Freshness is independent of payload changes, including on duplicate pages.
    // The returned head may include an unseen tail. Only cursor is applied.
    checkpoint(&tx, &page.incarnation, page.cursor, page.generation, now)?;
    tx.commit_at(now)?;
    ended.into_iter().for_each(EndedWakeSchedules::log);
    Ok(true)
}

impl AlfonsoCoreStore {
    /// An immutable joined revision for batched name, list and avatar projections.
    /// Includes terminal rows and claim history; it does not guess liveness from
    /// the presence of local audit records after a restore.
    pub fn read_agent_identity_model(&self) -> Result<AgentIdentityReadModel, CoreStoreError> {
        self.with_read(|c| {
            #[cfg(any(test, feature = "fault-seams"))]
            let pair = if self.is_agent_identity_cut() { applied_pair(c)? } else { None };
            #[cfg(not(any(test, feature = "fault-seams")))]
            let pair = applied_pair(c)?;
            let ids=c.prepare("SELECT agent_id FROM agent ORDER BY agent_id")?.query_map([],|r|r.get::<_,String>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
            let agents=ids.iter().map(|id|crate::agent_registry::load_agent(c,id)?.ok_or(rusqlite::Error::QueryReturnedNoRows)).collect::<rusqlite::Result<Vec<_>>>()?;
            let claims=c.prepare("SELECT claim_id,agent_id,namespace_kind,namespace_key,normalized_name,name_normalization_version,display_name,claimed_at_ms,released_at_ms FROM agent_name_claim ORDER BY claim_id")?.query_map([],IdentityClaim::from_row)?.collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(AgentIdentityReadModel {pair,agents,claims})
        })
    }
    pub fn agent_identity_terminal_receipt(
        &self,
        id: &str,
    ) -> Result<Option<TerminalReceipt>, CoreStoreError> {
        self.with_conn(|c|c.query_row("SELECT agent_id,terminal_reason,terminal_at_ms,bounced_deliveries,revoked_flows FROM agent_identity_terminal_receipt WHERE agent_id=?1",[id],|r|Ok(TerminalReceipt {agent_id:r.get(0)?,terminal_reason:r.get(1)?,terminal_at_ms:r.get(2)?,bounced_deliveries:crate::sql_int::get(r, 3)?,revoked_flows:crate::sql_int::get(r, 4)?})).optional())
    }

    /// All payload reads in the callback and the applied pair share one SQLite
    /// revision. Callers must finish this synchronous callback before awaiting.
    pub fn with_agent_identity_read<T>(
        &self,
        read: impl FnOnce(&Connection, Option<AppliedPair>) -> rusqlite::Result<T>,
    ) -> Result<T, CoreStoreError> {
        self.with_conn(|c| {
            let tx = c.unchecked_transaction()?;
            #[cfg(any(test, feature = "fault-seams"))]
            if !self.is_agent_identity_cut() {
                let value = read(&tx, None)?;
                tx.commit()?;
                return Ok(value);
            }
            let pair = applied_pair(&tx)?;
            let value = read(&tx, pair)?;
            tx.commit()?;
            Ok(value)
        })
    }
    pub fn agent_identity_cutover_state(&self) -> Result<Option<CutoverState>, CoreStoreError> {
        self.with_read(|c| query_cutover_state(c, self.is_agent_identity_cut()))
    }
    pub fn agent_identity_applied_pair(&self) -> Result<Option<AppliedPair>, CoreStoreError> {
        self.with_read(|c| {
            #[cfg(any(test, feature = "fault-seams"))]
            if !self.is_agent_identity_cut() {
                return Ok(None);
            }
            applied_pair(c)
        })
    }
    /// Invalidate responses belonging to an earlier binding before making a
    /// replacement request. The committed last-good view remains readable.
    pub fn begin_agent_identity_sync(&self, reason: &str) -> Result<i64, CoreStoreError> {
        self.with_conn(|c| { c.execute("UPDATE agent_identity_replica_state SET sync_epoch=sync_epoch+1,last_reconnect_reason=?1 WHERE singleton=1",[reason])?; c.query_row("SELECT sync_epoch FROM agent_identity_replica_state WHERE singleton=1",[],|r|r.get(0)) })
    }
    pub fn replace_agent_identity_snapshot(
        &self,
        snapshot: &IdentitySnapshot,
        epoch: i64,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|c| {
            let tx = crate::board_generations::transaction(c)?;
            check_epoch(&tx, epoch)?;
            replace_snapshot_in_connection(&tx, snapshot, now)?;
            let active: bool = tx.query_row(
                "SELECT state='active' FROM agent_identity_cutover",
                [],
                |r| r.get(0),
            )?;
            let ended = if active {
                reconcile(&tx, now)?
            } else {
                tx.execute(
                    "UPDATE agent_identity_cutover SET state='replica_ready' WHERE singleton=1",
                    [],
                )?;
                Vec::new()
            };
            tx.commit_at(now)?;
            ended.into_iter().for_each(EndedWakeSchedules::log);
            Ok(())
        })
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn agent_identity_adoption(&self) -> Result<Option<AppliedPair>, CoreStoreError> {
        self.with_conn(|c|c.query_row("SELECT adopted_incarnation,adopted_generation FROM agent_identity_cutover WHERE singleton=1 AND adopted_incarnation IS NOT NULL",[],|r|Ok(AppliedPair {incarnation:r.get(0)?,generation:r.get(1)?})).optional())
    }

    /// Only startup's authenticated import refusal may authorize this transition.
    /// `zero_import_eligible` records that no registry ledger existed before
    /// migration. `read_revision` increases on every committed snapshot or page,
    /// even an empty one, and is never reset. Requiring both excludes historical
    /// registries and every store that has already applied identity.
    pub fn adopt_never_served_agent_identity_snapshot(
        &self,
        snapshot: &IdentitySnapshot,
        request_key: &str,
        epoch: i64,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|c| {
            let tx = crate::board_generations::transaction(c)?;
            check_epoch(&tx, epoch)?;
            let eligible: bool = tx.query_row(
                "SELECT state='awaiting_import' AND zero_import_eligible=1
                    AND adopted_incarnation IS NULL
                    AND (SELECT read_revision=0 FROM agent_identity_replica_state WHERE singleton=1)
                    AND EXISTS(SELECT 1 FROM agent_identity_import_enrollment
                        WHERE request_key=?1 AND provenance='zero_import' AND retired_at_ms IS NULL
                        AND in_flight=0 AND outcome_kind='refusal'
                        AND json_extract(outcome_json,'$.code')='import_already_done')
                 FROM agent_identity_cutover WHERE singleton=1",
                [request_key], |r| r.get(0),
            )?;
            if !eligible { return Err(invalid("zero_import_ineligible")); }
            replace_snapshot_in_connection(&tx, snapshot, now)?;
            // Consuming eligibility and recording the adopted pair are atomic
            // with the first snapshot. Even an empty snapshot counts as served.
            tx.execute("UPDATE agent_identity_cutover SET state='replica_ready',zero_import_eligible=0,adopted_incarnation=?1,adopted_generation=?2 WHERE singleton=1", params![snapshot.incarnation,snapshot.generation])?;
            tx.execute("UPDATE agent_identity_import_enrollment SET retired_at_ms=?2 WHERE request_key=?1", params![request_key,now])?;
            tx.execute("UPDATE agent_identity_relay SET completed_at_ms=?2 WHERE request_key=?1", params![request_key,now])?;
            tx.commit_at(now)
        })
    }

    /// Remove the import file of an adopted snapshot, if there still is one.
    pub fn cleanup_adopted_agent_identity_zero_import(&self) -> Result<(), CoreStoreError> {
        let path: Option<String> = self.with_conn(|c| c.query_row(
            "SELECT snapshot_path FROM agent_identity_import_enrollment
             WHERE provenance='zero_import' AND retired_at_ms IS NOT NULL
               AND EXISTS(SELECT 1 FROM agent_identity_cutover WHERE adopted_incarnation IS NOT NULL AND adopted_by_session IS NULL AND zero_import_eligible=0)
             LIMIT 1", [], |r| r.get(0)).optional())?;
        if let Some(path) = path {
            match std::fs::remove_file(&path) {
                Ok(()) => {
                    if let Some(parent) = std::path::Path::new(&path).parent() {
                        sync_zero_import_directory(parent).map_err(|e| {
                            CoreStoreError::new(format!("zero_import_cleanup: {e}"))
                        })?;
                    }
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(CoreStoreError::new(format!("zero_import_cleanup: {e}"))),
            }
        }
        Ok(())
    }

    pub fn activate_agent_identity_replica(&self, now: i64) -> Result<(), CoreStoreError> {
        self.activate_agent_identity_replica_with_pi_claims(&[], now)
    }

    /// Re-resolve unnamed registrations and worker parents in the activation
    /// commit. A failed/crashed commit leaves replica_ready, safe to retry.
    pub fn activate_agent_identity_replica_with_pi_claims(
        &self,
        claims: &[(String, AgentResidence)],
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|c| {
            let tx = crate::board_generations::transaction(c)?;
            let state: String = tx.query_row(
                "SELECT state FROM agent_identity_cutover WHERE singleton=1",
                [],
                |r| r.get(0),
            )?;
            if !matches!(state.as_str(), "replica_ready" | "active") {
                return Err(invalid("registry_not_activated"));
            }
            let ended = reconcile(&tx, now)?;
            for (project, residence) in claims {
                let id: Option<String> = tx.query_row(
                    "SELECT agent_id FROM agent_identity_replica_agent WHERE project_id=?1 AND role='head' AND terminal_reason IS NULL",
                    [project], |r|r.get(0),
                ).optional()?;
                if let Some(id) = id {
                    // A registration cannot replace an incumbent residence.
                    // first_bind also publishes the one head scope atomically.
                    first_bind_in_connection(&tx, &id, residence, None, now)?;
                }
            }
            crate::session_scope::reconcile_worker_parents_tx(&tx, now)?;
            tx.execute(
                "UPDATE agent_identity_cutover SET state='active' WHERE singleton=1",
                [],
            )?;
            tx.commit_at(now)?;
            ended.into_iter().for_each(EndedWakeSchedules::log);
            Ok(())
        })
    }
    pub fn apply_agent_identity_page(
        &self,
        page: &IdentityPage,
        epoch: i64,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        let encoded = encode_page(page).map_err(|e| CoreStoreError::new(e.to_string()))?;
        loop {
            let plan = self.with_read(|c| plan_page(c, page, &encoded, epoch))?;
            if self.with_conn(|c| apply_page_plan(c, page, &encoded, &plan, now))? {
                return Ok(());
            }
        }
    }
    pub fn replace_agent_placement(
        &self,
        snapshot: &PlacementSnapshot,
    ) -> Result<(), CoreStoreError> {
        self.replace_agent_placement_with_names(snapshot, &std::collections::BTreeMap::new())
    }

    /// Persist project display names from the same census as membership and roots.
    pub fn replace_agent_placement_with_names(
        &self,
        snapshot: &PlacementSnapshot,
        names: &std::collections::BTreeMap<String, String>,
    ) -> Result<(), CoreStoreError> {
        self.replace_agent_placement_from_census(snapshot, names, None)
    }

    /// Replace workspace names in the same commit as the census's project placement.
    pub fn replace_agent_placement_from_census(
        &self,
        snapshot: &PlacementSnapshot,
        names: &std::collections::BTreeMap<String, String>,
        workspace_names: Option<&std::collections::BTreeMap<String, String>>,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|c| {
            let tx = c.unchecked_transaction()?;
            let mut ids = BTreeSet::new();
            for p in &snapshot.projects {
                if p.project_id.is_empty() || !ids.insert(&p.project_id) || p.roots.iter().any(String::is_empty) {
                    return Err(invalid("invalid or duplicate placement"));
                }
            }
            // The five-second refresh must advance freshness, not rewrite every
            // project's unchanged roots. Keep replacement atomic, including removals.
            tx.execute("DELETE FROM agent_placement WHERE project_id NOT IN (SELECT value FROM json_each(?1))", [serde_json::to_string(&ids).unwrap()])?;
            for p in &snapshot.projects {
                tx.execute(
                    "INSERT INTO agent_placement(project_id,workspace_id,roots_json,name,rootless) VALUES(?1,?2,?3,?4,?5)
                     ON CONFLICT(project_id) DO UPDATE SET workspace_id=excluded.workspace_id,roots_json=excluded.roots_json,name=coalesce(excluded.name,agent_placement.name),rootless=excluded.rootless
                     WHERE agent_placement.workspace_id IS NOT excluded.workspace_id OR agent_placement.roots_json IS NOT excluded.roots_json OR (?4 IS NOT NULL AND agent_placement.name IS NOT ?4) OR agent_placement.rootless IS NOT excluded.rootless",
                    params![p.project_id, p.workspace_id, serde_json::to_string(&p.roots).unwrap(), names.get(&p.project_id), p.rootless],
                )?;
            }
            if let Some(workspace_names) = workspace_names {
                tx.execute(
                    "DELETE FROM agent_placement_workspace WHERE workspace_id NOT IN (SELECT key FROM json_each(?1))",
                    [serde_json::to_string(workspace_names).unwrap()],
                )?;
                for (id, name) in workspace_names {
                    tx.execute(
                        "INSERT INTO agent_placement_workspace(workspace_id,name) VALUES(?1,?2)
                         ON CONFLICT(workspace_id) DO UPDATE SET name=excluded.name
                         WHERE agent_placement_workspace.name IS NOT excluded.name",
                        params![id, name],
                    )?;
                }
            }
            tx.execute("INSERT INTO agent_placement_state(singleton,watermark,last_success_ms,lag_ms) VALUES(1,?1,?2,?3) ON CONFLICT(singleton) DO UPDATE SET watermark=excluded.watermark,last_success_ms=excluded.last_success_ms,lag_ms=excluded.lag_ms WHERE watermark IS NOT excluded.watermark OR last_success_ms IS NOT excluded.last_success_ms OR lag_ms IS NOT excluded.lag_ms",params![snapshot.watermark,snapshot.last_success_ms,snapshot.lag_ms])?;
            tx.commit()
        })
    }
    pub fn agent_placement_snapshot(&self) -> Result<Option<PlacementSnapshot>, CoreStoreError> {
        self.with_read(query_placement_snapshot)
    }

    /// Read one project's placement from the committed local project replica.
    pub fn project_placement(&self, project_id: &str) -> Result<Option<Placement>, CoreStoreError> {
        self.with_read(|conn| {
            conn.prepare_cached("SELECT * FROM agent_placement WHERE project_id=?1")?
                .query_row([project_id], read::placement_row)
                .optional()
        })
    }

    pub fn project_is_rootless(&self, project_id: &str) -> Result<bool, CoreStoreError> {
        Ok(self
            .project_placement(project_id)?
            .is_some_and(|placement| placement.is_rootless()))
    }

    /// The directory of the opened on-disk database, also used for module data.
    pub fn module_data_dir(&self) -> Result<Option<std::path::PathBuf>, CoreStoreError> {
        self.with_read(|conn| {
            Ok(conn.path().and_then(|path| {
                std::path::Path::new(path)
                    .parent()
                    .filter(|parent| parent.is_absolute())
                    .map(std::path::Path::to_path_buf)
            }))
        })
    }

    /// Read only the committed local project replica, never the writer connection.
    pub fn project_names(
        &self,
    ) -> Result<std::collections::BTreeMap<String, String>, CoreStoreError> {
        self.with_read(|c| {
            c.prepare("SELECT project_id,name FROM agent_placement WHERE name IS NOT NULL")?
                .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
                .collect()
        })
    }

    pub fn workspace_names(
        &self,
    ) -> Result<std::collections::BTreeMap<String, String>, CoreStoreError> {
        self.with_read(|conn| {
            if !workspace_names_available(conn, self.is_read_only())? {
                return Ok(Default::default());
            }
            conn.prepare("SELECT workspace_id,name FROM agent_placement_workspace")?
                .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
                .collect()
        })
    }

    pub fn workspace_name(&self, id: &str) -> Result<Option<String>, CoreStoreError> {
        self.with_read(|conn| {
            if !workspace_names_available(conn, self.is_read_only())? {
                return Ok(None);
            }
            conn.query_row(
                "SELECT name FROM agent_placement_workspace WHERE workspace_id=?1",
                [id],
                |row| row.get(0),
            )
            .optional()
        })
    }

    /// Read only the committed local project replica, never the writer connection.
    pub fn agent_project_information(
        &self,
        agent_id: &str,
    ) -> Result<Option<ProjectInformation>, CoreStoreError> {
        self.with_read(|c| read_agent_project_information(c, agent_id))
    }
    /// The workspace an agent belongs to, read from its project's placement in
    /// Entorhinal rather than from the agent row's stored `workspace_id`.
    /// See [`placement_workspace_sql`] for why the stored value is not used.
    pub fn agent_placement_workspace(
        &self,
        agent: &crate::agent_registry::AgentRow,
    ) -> Result<Option<String>, CoreStoreError> {
        if agent.project_id.is_none() {
            return Ok(agent.workspace_id.clone());
        }
        self.with_read(|c| query_placement_workspace(c, agent))
    }
    /// Atomic first binding of an already-issued id. The caller commits its
    /// continuation in the same transaction via first_bind_in_connection.
    pub fn bind_agent_first_residence(
        &self,
        id: &str,
        residence: &AgentResidence,
        persona_ref: Option<&str>,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|c| {
            if !self.is_agent_identity_cut() {
                return Err(invalid("cutover_not_recorded"));
            }
            let tx = crate::board_generations::transaction(c)?;
            let bound = first_bind_in_connection(&tx, id, residence, persona_ref, now)?;
            tx.commit_at(now)?;
            Ok(bound)
        })
    }
}
pub(crate) fn applied_pair(c: &Connection) -> rusqlite::Result<Option<AppliedPair>> {
    c.query_row("SELECT incarnation,applied_generation FROM agent_identity_replica_state WHERE singleton=1 AND incarnation IS NOT NULL",[],|r|Ok(AppliedPair {incarnation:r.get(0)?,generation:r.get(1)?})).optional()
}

fn replace_snapshot_in_connection(
    c: &Connection,
    snapshot: &IdentitySnapshot,
    now: i64,
) -> rusqlite::Result<()> {
    validate_pair(&snapshot.incarnation, snapshot.generation)?;
    let mut ids = BTreeSet::new();
    let mut claims = BTreeSet::new();
    for a in &snapshot.agents {
        validate_agent(a)?;
        if !ids.insert(&a.agent_id) {
            return Err(invalid("duplicate snapshot agent"));
        }
    }
    for claim in &snapshot.claims {
        validate_claim(claim)?;
        if !claims.insert(claim.claim_id) || !ids.contains(&claim.agent_id) {
            return Err(invalid("duplicate snapshot claim or missing owner"));
        }
    }
    let ids_json = serde_json::to_string(&ids).unwrap();
    let unresolved_heads=c.prepare("SELECT b.agent_id FROM runner_head_binding b LEFT JOIN agent_identity_replica_agent a ON a.agent_id=b.agent_id WHERE a.project_id IS NULL AND b.adopted_at_ms IS NOT NULL")?
        .query_map([],|r|r.get::<_,String>(0))?.collect::<rusqlite::Result<BTreeSet<_>>>()?;
    let previous = snapshot_rows::read_agents(c)?;
    let mut moves = team_notice::Moves::default();
    let live: BTreeSet<_> = snapshot
        .agents
        .iter()
        .filter(|a| a.status == "live")
        .map(|a| a.agent_id.as_str())
        .collect();
    for a in &snapshot.agents {
        moves.record(
            previous
                .get(&a.agent_id)
                .and_then(|row| row.supervisor.as_deref()),
            a,
        );
        if !previous.contains_key(&a.agent_id) {
            crate::change_seq::queue_agent_change(c, &a.agent_id, "created")?;
        }
    }
    for id in previous
        .keys()
        .map(String::as_str)
        .chain(ids.iter().map(|id| id.as_str()))
        .collect::<BTreeSet<_>>()
    {
        if previous.get(id).is_some_and(|agent| agent.live) != live.contains(id) {
            crate::change_seq::queue_agent_flow_status(c, id)?;
        }
    }
    c.execute("INSERT INTO agent_identity_quarantine(agent_id,quarantined_at_ms) SELECT agent_id,?2 FROM agent_identity_replica_agent WHERE agent_id NOT IN (SELECT value FROM json_each(?1)) ON CONFLICT(agent_id) DO UPDATE SET recovered_at_ms=NULL",params![ids_json,now])?;
    snapshot_rows::apply(c, snapshot, &previous, &ids_json, &claims)?;
    moves.file(c, now)?;
    for a in &snapshot.agents {
        if unresolved_heads.contains(&a.agent_id) {
            crate::attribution::resolve_head_project(c, &a.agent_id, a.project_id.as_deref(), now)?;
        }
    }
    // Preserve the first new-incarnation snapshot used to settle a known
    // pending commit. Later feed pages must not substitute another post-image
    // while retaining this snapshot's pair.
    let pending=c.prepare("SELECT request_key,agent_id,outcome_json FROM agent_identity_relay WHERE outcome_kind='success' AND completed_at_ms IS NULL AND incarnation IS NOT NULL AND incarnation<>?1")?.query_map([&snapshot.incarnation],|r|Ok((r.get::<_,String>(0)?,r.get::<_,Option<String>>(1)?,r.get::<_,String>(2)?)))?.collect::<rusqlite::Result<Vec<_>>>()?;
    for (key, id, raw) in pending {
        let mut outcome: Value =
            serde_json::from_str(&raw).map_err(|_| invalid("invalid pending relay outcome"))?;
        if outcome.get("_settlement").is_some() {
            continue;
        }
        let row = snapshot
            .agents
            .iter()
            .find(|a| Some(a.agent_id.as_str()) == id.as_deref());
        outcome["_settlement"] =
            json!({"incarnation":snapshot.incarnation,"generation":snapshot.generation,"row":row});
        c.execute(
            "UPDATE agent_identity_relay SET outcome_json=?2 WHERE request_key=?1",
            params![key, outcome.to_string()],
        )?;
    }
    checkpoint(
        c,
        &snapshot.incarnation,
        snapshot.generation,
        snapshot.generation,
        now,
    )
}
fn check_epoch(c: &Connection, epoch: i64) -> rusqlite::Result<()> {
    if c.query_row(
        "SELECT sync_epoch FROM agent_identity_replica_state WHERE singleton=1",
        [],
        |r| r.get::<_, i64>(0),
    )? != epoch
    {
        return Err(invalid("stale identity sync epoch"));
    }
    Ok(())
}
fn checkpoint(
    c: &Connection,
    incarnation: &str,
    cursor: i64,
    observed: i64,
    now: i64,
) -> rusqlite::Result<()> {
    c.execute("UPDATE agent_identity_replica_state SET incarnation=?1,applied_generation=?2,observed_generation=?3,last_success_ms=?4,read_revision=read_revision+1 WHERE singleton=1",params![incarnation,cursor,observed,now])?;
    Ok(())
}
pub fn first_bind_in_connection(
    c: &Connection,
    id: &str,
    residence: &AgentResidence,
    persona_ref: Option<&str>,
    now: i64,
) -> rusqlite::Result<bool> {
    crate::agent_registry::validate_residence(residence)
        .map_err(|_| invalid("invalid residence"))?;
    check_live(c, id)?;
    c.execute(
        "INSERT OR IGNORE INTO agent_residence(agent_id,updated_at_ms) SELECT ?1,?2 WHERE EXISTS(SELECT 1 FROM core_agent WHERE agent_id=?1 AND terminal_reason IS NULL)",
        params![id, now],
    )?;
    let bound=c.execute("UPDATE agent_residence SET residence_machine_id=?2,residence_harness=?3,residence_address_json=?4,residence_epoch=?5,residence_state=?6,updated_at_ms=?7 WHERE agent_id=?1 AND residence_machine_id IS NULL AND residence_harness IS NULL AND residence_address_json IS NULL AND residence_epoch IS NULL AND residence_state IS NULL AND EXISTS(SELECT 1 FROM core_agent WHERE agent_id=?1 AND terminal_reason IS NULL)",params![id,residence.machine_id,residence.harness.as_str(),residence.address_json,residence.epoch,residence.state.as_str(),now])?==1;
    if bound {
        crate::released_here::clear_on_local_live(c, id)?;
        c.execute("INSERT INTO agent_runtime(agent_id,persona_ref,updated_at_ms) SELECT ?1,?2,?3 WHERE EXISTS(SELECT 1 FROM core_agent WHERE agent_id=?1 AND terminal_reason IS NULL) ON CONFLICT(agent_id) DO UPDATE SET persona_ref=coalesce(excluded.persona_ref,agent_runtime.persona_ref) WHERE EXISTS(SELECT 1 FROM core_agent WHERE agent_id=?1 AND terminal_reason IS NULL)",params![id,persona_ref,now])?;
        crate::session_scope::refresh_agent_scope_tx(c, id, now)?;
    }
    Ok(bound)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent_registry::{ResidenceHarness, ResidenceState};
    use crate::{dev_descriptor, ScratchDir};
    mod admission_recovery_tests;
    mod awaited_work_tests;
    mod history_release_tests;
    mod snapshot_diff_tests;
    mod team_notice_tests;
    mod terminal_residence_tests;

    #[test]
    fn production_cut_opens_and_reopens_a_fresh_store() {
        let dir = ScratchDir::new("fresh-cut-store");
        let path = dir.join("store.db");
        let descriptor = crate::production_descriptor(path.to_string_lossy());
        assert!(!path.exists());
        let archive = dir.join("archive.db");
        assert!(!archive.exists());

        let store = AlfonsoCoreStore::open_cut_release(&descriptor).expect("open fresh cut store");
        assert_eq!(
            store.agent_identity_cutover_state().unwrap(),
            Some(CutoverState::AwaitingImport)
        );
        assert!(archive.is_file());
        assert!(store._archive_keeper.is_some());
        drop(store);

        let reopened = AlfonsoCoreStore::open_cut_release(&descriptor).expect("reopen cut store");
        assert_eq!(
            reopened.agent_identity_cutover_state().unwrap(),
            Some(CutoverState::AwaitingImport)
        );
        assert!(reopened._archive_keeper.is_some());
    }

    fn store() -> (ScratchDir, AlfonsoCoreStore) {
        let dir = ScratchDir::new("identity-replica");
        // These tests drive the replica's sync and activation themselves, so
        // the store starts as a new production store does: awaiting import.
        let store = crate::open_cut_migrated_for_tests(&dev_descriptor(
            "identity-replica",
            dir.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        store.with_conn(crate::test_agent_view::install).unwrap();
        store.with_conn(|c|c.execute("INSERT INTO machine_binding(machine_id,binding_kind,pairing_state) VALUES('machine-test','local','local')",[]).map(|_|())).unwrap();
        (dir, store)
    }
    fn agent(id: &str, name: &str) -> IdentityAgent {
        IdentityAgent {
            agent_id: id.into(),
            name: name.into(),
            name_version: 2,
            name_normalization_version: 1,
            tag: "fixture-tag".into(),
            labels: vec!["one".into(), "two".into()],
            role: AgentRole::Assistant,
            project_id: None,
            workspace_id: None,
            avatar: Some(IdentityAvatar {
                genome: "0".repeat(2048),
                avatar_type: "creature.classic".into(),
                version: Some(7),
            }),
            github_identity: None,
            status: "live".into(),
            merged_into: None,
            supervisor_agent_id: None,
            request_key: Some("fixture-key".into()),
            created_at_ms: 10,
            updated_at_ms: 20,
            terminal_at_ms: None,
            agent_generation: 51,
        }
    }
    fn claim(id: i64, owner: &str, name: &str, released: Option<i64>) -> IdentityClaim {
        IdentityClaim {
            claim_id: id,
            agent_id: owner.into(),
            namespace_kind: "assistant".into(),
            namespace_key: "global".into(),
            normalized_name: name.to_lowercase(),
            name_normalization_version: 1,
            display_name: name.into(),
            claimed_at_ms: 10,
            released_at_ms: released,
        }
    }
    fn snapshot(agents: Vec<IdentityAgent>, claims: Vec<IdentityClaim>) -> IdentitySnapshot {
        IdentitySnapshot {
            incarnation: "0123456789abcdef".into(),
            generation: 60,
            agents,
            claims,
        }
    }
    fn residence(session: &str) -> AgentResidence {
        AgentResidence {
            machine_id: "machine-test".into(),
            harness: ResidenceHarness::OpenCode,
            address_json: json!({"version":1,"server":"server","session":session}).to_string(),
            epoch: 1,
            state: ResidenceState::Live,
        }
    }
    fn entry(seq: i64, op: &str, row: IdentityAgent, claims: Vec<IdentityClaim>) -> IdentityEntry {
        IdentityEntry {
            seq,
            op: op.into(),
            agent_id: row.agent_id.clone(),
            agent_generation: row.agent_generation,
            row,
            claims,
            old_display_name: None,
            new_display_name: None,
            status: None,
            merged_into: None,
        }
    }
    fn activate(s: &AlfonsoCoreStore, snap: &IdentitySnapshot) -> i64 {
        let epoch = s.begin_agent_identity_sync("test").unwrap();
        s.replace_agent_identity_snapshot(snap, epoch, 31).unwrap();
        assert_eq!(
            s.agent_identity_cutover_state().unwrap(),
            Some(CutoverState::ReplicaReady)
        );
        s.activate_agent_identity_replica(32).unwrap();
        epoch
    }

    fn total_changes(s: &AlfonsoCoreStore) -> i64 {
        s.with_conn(|c| c.query_row("SELECT total_changes()", [], |r| r.get(0)))
            .unwrap()
    }

    fn rows(s: &AlfonsoCoreStore, table: &str) -> Vec<Vec<rusqlite::types::Value>> {
        s.with_read(|c| {
            let mut statement = c.prepare(&format!("SELECT * FROM {table} ORDER BY 1,2"))?;
            let columns = statement.column_count();
            let rows = statement
                .query_map([], |r| (0..columns).map(|i| r.get(i)).collect())?
                .collect();
            rows
        })
        .unwrap()
    }

    fn audit_replica_writes(s: &AlfonsoCoreStore) {
        s.seed_board_boot_agent_for_tests("fixture-board", "fixture-session", AgentRole::Head)
            .unwrap();
        s.with_conn(|c| c.execute_batch("CREATE TABLE replica_writes(kind TEXT, id TEXT);
            CREATE TRIGGER audit_agent_insert AFTER INSERT ON agent_identity_replica_agent BEGIN INSERT INTO replica_writes VALUES('insert',NEW.agent_id); END;
            CREATE TRIGGER audit_agent_update AFTER UPDATE ON agent_identity_replica_agent BEGIN INSERT INTO replica_writes VALUES('update',NEW.agent_id); END;
            CREATE TRIGGER audit_agent_delete AFTER DELETE ON agent_identity_replica_agent BEGIN INSERT INTO replica_writes VALUES('delete',OLD.agent_id); END;
            CREATE TRIGGER audit_claim_update AFTER UPDATE ON agent_identity_replica_claim BEGIN INSERT INTO replica_writes VALUES('claim',CAST(NEW.claim_id AS TEXT)); END;" )).unwrap();
    }

    fn change_events(s: &AlfonsoCoreStore) -> Vec<Value> {
        s.with_read(|c| c.prepare("SELECT payload_json FROM bus_outbox WHERE family IN ('board','agent','flow_install') ORDER BY outbox_seq")?
            .query_map([], |r| r.get::<_,String>(0))?
            .map(|r| Ok(serde_json::from_str(&r?).unwrap())).collect()).unwrap()
    }

    #[test]
    fn agent_flow_lifecycle_pages_snapshots_and_terminal_receipts_emit_once() {
        let (_dir, s) = store();
        let first = agent("agent_00000001", "First");
        let survivor = agent("agent_00000002", "Survivor");
        let epoch = activate(&s, &snapshot(vec![first.clone(), survivor.clone()], vec![]));
        assert_eq!(
            change_events(&s),
            [
                json!({"agent_id":first.agent_id,"change":"created","seq":31}),
                json!({"agent_id":survivor.agent_id,"change":"created","seq":31})
            ]
        );
        let mut added = agent("agent_00000003", "Added");
        let mut retired = first.clone();
        retired.status = "retired".into();
        retired.terminal_at_ms = Some(80);
        let mut page = IdentityPage {
            incarnation: "0123456789abcdef".into(),
            generation: 62,
            cursor: 62,
            entries: vec![
                entry(61, "agent.create", added.clone(), vec![]),
                entry(62, "agent.dispose", retired.clone(), vec![]),
            ],
        };
        s.apply_agent_identity_page(&page, epoch, 81).unwrap();
        assert_eq!(
            &change_events(&s)[2..],
            [
                json!({"agent_id":first.agent_id,"change":"retired","seq":81}),
                json!({"agent_id":added.agent_id,"change":"created","seq":81})
            ]
        );
        s.apply_agent_identity_page(&page, epoch, 82).unwrap();
        assert_eq!(change_events(&s).len(), 4);
        added.status = "merged".into();
        added.merged_into = Some(survivor.agent_id.clone());
        added.terminal_at_ms = Some(90);
        page.cursor = 63;
        page.generation = 63;
        page.entries = vec![entry(63, "agent.merge", added.clone(), vec![])];
        s.apply_agent_identity_page(&page, epoch, 91).unwrap();
        assert_eq!(
            &change_events(&s)[4..],
            [
                json!({"agent_id":survivor.agent_id,"change":"merged","seq":91}),
                json!({"agent_id":added.agent_id,"change":"merged","seq":91})
            ]
        );
        s.apply_agent_identity_page(&page, epoch, 92).unwrap();
        let mut snap = snapshot(vec![retired, survivor, added], vec![]);
        snap.generation = 63;
        s.replace_agent_identity_snapshot(&snap, epoch, 93).unwrap();
        s.replace_agent_identity_snapshot(&snap, epoch, 94).unwrap();
        assert_eq!(change_events(&s).len(), 6);
        assert_eq!(s.board_change_snapshot().unwrap().0, 91);
        let fresh = agent("agent_00000004", "Fresh");
        snap.agents.push(fresh.clone());
        s.replace_agent_identity_snapshot(&snap, epoch, 95).unwrap();
        assert_eq!(
            change_events(&s).last().unwrap(),
            &json!({"agent_id":fresh.agent_id,"change":"created","seq":95})
        );
    }

    #[test]
    fn attribution_identity_page_and_snapshot_resolve_null_projects_once() {
        let (_dir, s) = store();
        let mut first = agent("agent_00000001", "First");
        let mut second = agent("agent_00000002", "Second");
        let epoch = activate(&s, &snapshot(vec![first.clone(), second.clone()], vec![]));
        s.with_conn(|conn| {
            for (agent,session) in [(&first.agent_id,"head-page"),(&second.agent_id,"head-snapshot")] {
                conn.execute("INSERT INTO runner_head_binding(agent_id,runner_module,harness,native_session,project_root,model_json,plan_json,plan_identity,created_at_ms,updated_at_ms,adopted_at_ms) VALUES(?1,'broca','broca',?2,'/private/root','{}','{}','plan',1,1,1)",params![agent,session])?;
            }
            Ok(())
        }).unwrap();
        s.mark_runner_head_adopted(&first.agent_id, "plan", 10)
            .unwrap();
        first.role = AgentRole::Head;
        first.project_id = Some("project-page".into());
        first.agent_generation += 1;
        let page = IdentityPage {
            incarnation: "0123456789abcdef".into(),
            generation: 61,
            cursor: 61,
            entries: vec![entry(61, "agent.set_namespace", first.clone(), vec![])],
        };
        s.apply_agent_identity_page(&page, epoch, 20).unwrap();
        s.apply_agent_identity_page(&page, epoch, 21).unwrap();
        second.role = AgentRole::Head;
        second.project_id = Some("project-snapshot".into());
        let mut snap = snapshot(vec![first, second], vec![]);
        snap.generation = 61;
        s.replace_agent_identity_snapshot(&snap, epoch, 30).unwrap();
        s.replace_agent_identity_snapshot(&snap, epoch, 31).unwrap();
        let facts = s.attribution_read(0, 500).unwrap().facts;
        assert_eq!(facts.len(), 4);
        assert_eq!(facts[0].project_id, None);
        assert_eq!(facts[1].supersedes.as_ref(), Some(&facts[0].fact_id));
        assert_eq!(facts[1].project_id.as_deref(), Some("project-page"));
        assert_eq!(facts[2].project_id, None);
        assert_eq!(facts[3].supersedes.as_ref(), Some(&facts[2].fact_id));
        assert_eq!(facts[3].project_id.as_deref(), Some("project-snapshot"));
    }

    #[test]
    fn agent_flow_first_bind_and_mixed_transaction_share_board_sequence_and_rollback() {
        use prefrontal_core::rooms::{BoardPostInput, BoardWriteLane, RoomIdentity};
        let (_dir, s) = store();
        let mut a = agent("agent_00000001", "Owner");
        a.role = AgentRole::Head;
        a.project_id = Some("mixed-project".into());
        activate(&s, &snapshot(vec![a.clone()], vec![]));
        // Under a stopped clock, each change takes the next number.
        std::mem::forget(crate::InjectedClock::set(crate::now_ms()));
        let r = residence("mixed-session");
        let bind_seq = 40;
        assert!(s
            .bind_agent_first_residence(&a.agent_id, &r, None, 40)
            .unwrap());
        assert_eq!(
            change_events(&s).last().unwrap(),
            &json!({"agent_id":a.agent_id,"change":"residence_moved","seq":bind_seq})
        );
        assert!(!s
            .bind_agent_first_residence(&a.agent_id, &r, None, 41)
            .unwrap());
        let owner = RoomIdentity::new("opencode", "mixed-session");
        s.board_owner_post(
            &owner,
            &BoardPostInput {
                lane: BoardWriteLane::Artifacts,
                block_type: Some("artifact".into()),
                rev: None,
                props: Some(json!({})),
                text: None,
                block_id: Some("stored".into()),
                send_id: "seed".into(),
                now: Some(42),
            },
        )
        .unwrap();
        let before = change_events(&s);
        let mixed_seq = s.board_change_snapshot().unwrap().0 + 1;
        s.with_conn(|c| {
            let tx=crate::board_generations::transaction(c)?;
            tx.execute("UPDATE OR ABORT agent_residence SET residence_state='migrating' WHERE agent_id=?1",[&a.agent_id])?;
            tx.execute("UPDATE OR ABORT agent_residence SET residence_epoch=residence_epoch+1 WHERE agent_id=?1",[&a.agent_id])?;
            tx.execute("UPDATE board SET op_seq=op_seq+1 WHERE agent=?1",[&a.agent_id])?;
            tx.execute("INSERT INTO flow_package(package,version,code_hash,manifest_json,registered_at_ms) VALUES('mixed-package',1,?1,'{}',1)",["a".repeat(64)])?;
            tx.execute("INSERT INTO flow_instance(flow_id,package,agent_id,updated_at_ms) VALUES('mixed-flow','mixed-package',?1,1)",[&a.agent_id])?;
            tx.execute("UPDATE flow_package SET approval_state='approved' WHERE package='mixed-package'",[])?;
            tx.commit()
        }).unwrap();
        let after = change_events(&s);
        assert_eq!(
            &after[before.len()..],
            [
                json!({"agent_id":a.agent_id,"seq":mixed_seq}),
                json!({"agent_id":a.agent_id,"change":"residence_moved","seq":mixed_seq}),
                json!({"flow_id":"mixed-flow","seq":mixed_seq})
            ]
        );
        s.with_conn(|c| {
            let tx = crate::board_generations::transaction(c)?;
            tx.execute_batch(
                "SAVEPOINT rejected;
                UPDATE agent_residence SET residence_state='live';
                 UPDATE flow_package SET approval_state='revoked';
                 UPDATE board SET op_seq=op_seq+1;
                 ROLLBACK TO rejected; RELEASE rejected;
                 UPDATE agent_residence SET updated_at_ms=updated_at_ms+1;",
            )?;
            tx.commit()
        })
        .unwrap();
        assert_eq!(change_events(&s), after);
        assert_eq!(s.board_change_snapshot().unwrap().0, mixed_seq);
    }

    fn flow_fixture(s: &AlfonsoCoreStore) {
        s.with_conn(|c| {
            let tx=crate::board_generations::transaction(c)?;
            tx.execute("INSERT INTO flow_package(package,version,code_hash,manifest_json,registered_at_ms) VALUES('package',1,?1,'{\"params\":{},\"template\":{}}',1),('package',2,?1,'{}',1)",["a".repeat(64)])?;
            tx.execute_batch("INSERT INTO flow_instance(flow_id,package,agent_id,declared_version,updated_at_ms) VALUES('instance','package','agent_00000001',1,1);
                INSERT INTO flow_template_instance(flow_id,template,version,agent_id,expires_at,seq,state) VALUES('template-instance','package',1,'agent_00000001',999,1,'live');")?;
            tx.commit()
        }).unwrap();
    }

    fn flow_ids_since(s: &AlfonsoCoreStore, start: usize) -> Vec<String> {
        change_events(s)[start..]
            .iter()
            .filter_map(|row| row["flow_id"].as_str().map(str::to_owned))
            .collect()
    }

    #[test]
    fn agent_flow_package_liveness_and_admitted_versions_invalidate_status() {
        let (_dir, s) = store();
        let a = agent("agent_00000001", "Owner");
        let epoch = activate(&s, &snapshot(vec![a.clone()], vec![]));
        flow_fixture(&s);
        let before = change_events(&s).len();
        s.set_flow_package_approval(
            "package",
            1,
            crate::flow_package::PackageApprovalState::Approved,
            70,
        )
        .unwrap();
        assert_eq!(
            flow_ids_since(&s, before),
            ["instance", "template-instance"]
        );
        let before = change_events(&s).len();
        s.set_flow_package_registration_needed("package", 1, true)
            .unwrap();
        assert_eq!(
            flow_ids_since(&s, before),
            ["instance", "template-instance"]
        );
        s.set_flow_package_registration_needed("package", 1, false)
            .unwrap();
        s.set_flow_package_approval(
            "package",
            2,
            crate::flow_package::PackageApprovalState::Approved,
            71,
        )
        .unwrap();
        let before = change_events(&s).len();
        s.with_conn(|c| {
            let tx=crate::board_generations::transaction(c)?;
            tx.execute_batch("INSERT INTO flow_instance_admitted_version(flow_id,package,version) VALUES('instance','package',2);
                UPDATE OR ABORT flow_instance SET confirmed_version=1 WHERE flow_id='instance';")?;
            tx.commit()
        }).unwrap();
        assert_eq!(flow_ids_since(&s, before), ["instance"]);
        let before = change_events(&s).len();
        let mut retired = a;
        retired.status = "retired".into();
        retired.terminal_at_ms = Some(80);
        let page = IdentityPage {
            incarnation: "0123456789abcdef".into(),
            generation: 61,
            cursor: 61,
            entries: vec![entry(61, "agent.dispose", retired, vec![])],
        };
        s.apply_agent_identity_page(&page, epoch, 81).unwrap();
        assert_eq!(
            flow_ids_since(&s, before),
            ["instance", "template-instance"]
        );
        let before = change_events(&s);
        s.with_conn(|c| {
            let tx=crate::board_generations::transaction(c)?;
            tx.execute_batch("UPDATE agent_identity_replica_agent SET updated_at_ms=updated_at_ms+1;
                UPDATE flow_instance SET last_error='diagnostic',updated_at_ms=updated_at_ms+1;
                UPDATE flow_template_instance SET next_fire_at_ms=123,expiry_notified=1;
                UPDATE flow_package SET last_error='diagnostic',registered_at_ms=registered_at_ms+1;")?;
            tx.commit()
        }).unwrap();
        assert_eq!(
            change_events(&s),
            before,
            "heartbeat and bookkeeping must not enqueue changes"
        );
    }

    #[test]
    fn agent_flow_changes_publish_once_and_survive_restart() {
        let (dir, s) = store();
        let a = agent("agent_00000001", "Owner");
        activate(&s, &snapshot(vec![a.clone()], vec![]));
        s.bind_agent_first_residence(&a.agent_id, &residence("recovery"), None, 40)
            .unwrap();
        flow_fixture(&s);
        let before = change_events(&s).len();
        s.with_board_write_for_test(|c| c.execute_batch("UPDATE agent_residence SET residence_state='migrating'; UPDATE flow_instance SET disabled=1;")).unwrap();
        assert_eq!(change_events(&s).len(), before + 2);
        s.recover_board_changes().unwrap();
        assert_eq!(change_events(&s).len(), before + 2);
        s.with_board_write_for_test(|c| c.execute_batch("UPDATE agent_residence SET residence_state='live'; UPDATE flow_instance SET disabled=0;")).unwrap();
        assert_eq!(change_events(&s).len(), before + 4);
        drop(s);
        let descriptor = dev_descriptor("identity-replica", dir.join("store.db").to_string_lossy());
        let reopened = AlfonsoCoreStore::open_cut_release(&descriptor).unwrap();
        assert_eq!(change_events(&reopened).len(), before + 4);
        reopened.recover_board_changes().unwrap();
        assert_eq!(change_events(&reopened).len(), before + 4);
    }

    #[test]
    fn wal_overhead_measurement_excludes_frames_retained_by_a_reader() {
        let dir = ScratchDir::new("wal-overhead");
        let path = dir.join("store.db");
        let writer = Connection::open(&path).unwrap();
        writer
            .execute_batch(
                "PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0;
                 CREATE TABLE probe(value INTEGER); INSERT INTO probe VALUES(0);
                 PRAGMA wal_checkpoint(TRUNCATE);",
            )
            .unwrap();
        let reader = Connection::open(&path).unwrap();
        let snapshot = reader.unchecked_transaction().unwrap();
        let value: i32 = snapshot
            .query_row("SELECT value FROM probe", [], |row| row.get(0))
            .unwrap();
        assert_eq!(value, 0);
        writer.execute_batch("UPDATE probe SET value=1").unwrap();
        writer.busy_timeout(std::time::Duration::ZERO).unwrap();
        let checkpoint: (i32, i32) = writer
            .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| {
                Ok((row.get(0)?, row.get(1)?))
            })
            .unwrap();
        assert_eq!(checkpoint, (1, 1), "the reader must pin one old frame");

        let frames = crate::write_ledger::wal_frames_written(
            || crate::write_ledger::connection_wal_frames(&writer),
            || writer.execute_batch("UPDATE probe SET value=2"),
        )
        .unwrap();
        assert_eq!(frames, 1, "the sample must count only the measured update");
    }

    #[test]
    fn agent_flow_residence_flip_and_status_write_wal_overhead_measurement() {
        fn measure(enabled: bool, residence_write: bool) -> u64 {
            let (_dir, s) = store();
            let a = agent("agent_00000001", "Owner");
            activate(&s, &snapshot(vec![a.clone()], vec![]));
            s.bind_agent_first_residence(&a.agent_id, &residence("wal"), None, 40)
                .unwrap();
            flow_fixture(&s);
            if !enabled {
                s.with_conn(|c| {
                    c.execute_batch("DROP TABLE agent_change_pending; DROP TABLE flow_install_change_pending;
                        CREATE VIEW agent_change_pending AS SELECT CAST(NULL AS TEXT) AS agent_id,CAST(NULL AS TEXT) AS change WHERE 0;
                        CREATE VIEW flow_install_change_pending AS SELECT CAST(NULL AS TEXT) AS flow_id WHERE 0;
                        CREATE TRIGGER discard_agent_change INSTEAD OF INSERT ON agent_change_pending BEGIN SELECT 1; END;
                        CREATE TRIGGER discard_flow_change INSTEAD OF INSERT ON flow_install_change_pending BEGIN SELECT 1; END;")
                }).unwrap();
            }
            s.with_conn(|c| {
                crate::write_ledger::wal_frames_written(
                    || crate::write_ledger::connection_wal_frames(c),
                    || {
                        let tx = crate::board_generations::transaction(c)?;
                        tx.execute_batch(if residence_write {
                            "UPDATE agent_residence SET residence_epoch=residence_epoch+1,residence_state='migrating';"
                        } else {
                            "UPDATE flow_instance SET disabled=1;"
                        })?;
                        tx.commit()
                    },
                )
            }).unwrap()
        }
        for residence_write in [true, false] {
            let without = measure(false, residence_write);
            let with = measure(true, residence_write);
            let operation = if residence_write {
                "residence flip"
            } else {
                "flow status"
            };
            assert!(
                with >= without && without > 0,
                "{operation}: expected 0 < without_events <= with_events, got {without} and {with}"
            );
            println!(
                "{operation} WAL frames: without_events={without} with_events={with} extra={}",
                with - without
            );
        }
    }

    #[test]
    fn unchanged_page_and_replay_write_only_freshness_without_projection_invalidation() {
        let (_dir, s) = store();
        let a = agent("agent_00000001", "Owner");
        let c = claim(1, &a.agent_id, "Owner", None);
        let epoch = activate(&s, &snapshot(vec![a.clone()], vec![c.clone()]));
        audit_replica_writes(&s);
        s.set_approval_observer(std::sync::Arc::new(|_| {}));
        let page = IdentityPage {
            incarnation: "0123456789abcdef".into(),
            generation: 70,
            cursor: 61,
            entries: vec![entry(61, "agent.import", a, vec![c])],
        };
        let board = rows(&s, "board_owner_generation");
        let pending = rows(&s, "board_generation_pending");
        let revision: i64 = s
            .with_read(|c| {
                c.query_row(
                    "SELECT read_revision FROM agent_identity_replica_state",
                    [],
                    |r| r.get(0),
                )
            })
            .unwrap();
        for now in [81, 82] {
            let before = total_changes(&s);
            s.apply_agent_identity_page(&page, epoch, now).unwrap();
            assert_eq!(
                total_changes(&s) - before,
                1,
                "only the freshness checkpoint may write"
            );
            assert!(rows(&s, "replica_writes").is_empty());
            assert_eq!(rows(&s, "board_owner_generation"), board);
            assert_eq!(rows(&s, "board_generation_pending"), pending);
            assert!(s
                .with_read(|c| c.query_row(
                    "SELECT NOT EXISTS(SELECT 1 FROM board_generation_dirty_owner)",
                    [],
                    |r| r.get::<_, bool>(0)
                ))
                .unwrap());
            let after = s.read_agent_identity_model().unwrap();
            assert_eq!(after.pair.unwrap().generation, 61);
            s.with_read(|c| c.query_row("SELECT observed_generation,last_success_ms,read_revision FROM agent_identity_replica_state", [], |r| {
                assert_eq!(r.get::<_, i64>(0)?, 70);
                assert_eq!(r.get::<_, i64>(1)?, now);
                assert_eq!(r.get::<_, i64>(2)?, revision + now - 80);
                Ok(())
            })).unwrap();
        }
    }

    #[test]
    fn page_changes_exactly_one_agent_or_claim_and_replay_does_not_write_it_again() {
        let (_dir, s) = store();
        let a = agent("agent_00000001", "Owner");
        let other = agent("agent_00000002", "Other");
        let c = claim(1, &a.agent_id, "Owner", None);
        let epoch = activate(
            &s,
            &snapshot(vec![a.clone(), other.clone()], vec![c.clone()]),
        );
        audit_replica_writes(&s);
        let mut changed = a.clone();
        changed.tag = "changed-tag".into();
        let mut page = IdentityPage {
            incarnation: "0123456789abcdef".into(),
            generation: 63,
            cursor: 62,
            entries: vec![
                entry(61, "agent.import", other, vec![]),
                entry(62, "agent.update_tag", changed.clone(), vec![c.clone()]),
            ],
        };
        s.apply_agent_identity_page(&page, epoch, 81).unwrap();
        assert_eq!(
            rows(&s, "replica_writes"),
            vec![vec!["update".to_string().into(), a.agent_id.clone().into()]]
        );
        let board = rows(&s, "board_owner_generation");
        let before = total_changes(&s);
        s.apply_agent_identity_page(&page, epoch, 82).unwrap();
        assert_eq!(total_changes(&s) - before, 1);
        assert_eq!(rows(&s, "board_owner_generation"), board);

        let mut released = c;
        released.released_at_ms = Some(90);
        page.cursor = 63;
        page.entries = vec![entry(63, "agent.import", changed, vec![released])];
        s.apply_agent_identity_page(&page, epoch, 91).unwrap();
        assert_eq!(rows(&s, "replica_writes").len(), 2);
        assert_eq!(
            rows(&s, "replica_writes")[0],
            vec!["claim".to_string().into(), "1".to_string().into()]
        );
        assert_eq!(rows(&s, "board_owner_generation"), board);
    }

    // The deliberately unfiltered writer is the reference for the original
    // page algorithm, including intermediate agent rows and terminal effects.
    fn full_page_apply(
        s: &AlfonsoCoreStore,
        page: &IdentityPage,
        epoch: i64,
        now: i64,
    ) -> std::time::Duration {
        s.with_conn(|c| {
            let acquired = std::time::Instant::now();
            let tx = crate::board_generations::transaction(c)?;
            check_epoch(&tx, epoch)?;
            let pair = applied_pair(&tx)?.unwrap();
            let active: bool = tx.query_row(
                "SELECT state='active' FROM agent_identity_cutover",
                [],
                |r| r.get(0),
            )?;
            for e in &page.entries {
                if e.seq <= pair.generation {
                    continue;
                }
                tx.execute(
                    "DELETE FROM agent_identity_replica_agent WHERE agent_id=?1",
                    [&e.agent_id],
                )?;
                put_agent(&tx, &e.row)?;
                for claim in &e.claims {
                    put_claim(&tx, claim)?;
                }
                if active {
                    let _ = terminal_effects(&tx, &e.row, now)?;
                }
            }
            checkpoint(&tx, &page.incarnation, page.cursor, page.generation, now)?;
            tx.commit_at(now)?;
            Ok(acquired.elapsed())
        })
        .unwrap()
    }

    #[test]
    fn cutover_page_replay_is_byte_identical_to_full_apply() {
        let (_left_dir, left) = store();
        let (_right_dir, right) = store();
        let a = agent("agent_00000001", "Owner");
        let c = claim(1, &a.agent_id, "Owner", None);
        for s in [&left, &right] {
            let epoch = s.begin_agent_identity_sync("test").unwrap();
            s.replace_agent_identity_snapshot(
                &snapshot(vec![a.clone()], vec![c.clone()]),
                epoch,
                31,
            )
            .unwrap();
        }
        let mut renamed = a.clone();
        renamed.name = "Renamed".into();
        let mut terminal = a.clone();
        terminal.status = "retired".into();
        terminal.terminal_at_ms = Some(90);
        let page = IdentityPage {
            incarnation: "0123456789abcdef".into(),
            generation: 80,
            cursor: 65,
            entries: vec![
                entry(60, "agent.import", a.clone(), vec![c.clone()]),
                entry(
                    61,
                    "agent.rename",
                    renamed,
                    vec![
                        claim(1, &a.agent_id, "Owner", Some(70)),
                        claim(2, &a.agent_id, "Renamed", None),
                    ],
                ),
                entry(
                    62,
                    "agent.rename",
                    a.clone(),
                    vec![claim(2, &a.agent_id, "Renamed", Some(80)), c],
                ),
                entry(63, "agent.import", a.clone(), vec![]),
                entry(
                    64,
                    "agent.dispose",
                    terminal,
                    vec![claim(2, &a.agent_id, "Renamed", Some(90))],
                ),
                entry(
                    65,
                    "agent.create",
                    agent("agent_00000002", "New"),
                    vec![claim(3, "agent_00000002", "New", None)],
                ),
            ],
        };
        let epoch = left
            .with_read(|c| {
                c.query_row(
                    "SELECT sync_epoch FROM agent_identity_replica_state",
                    [],
                    |r| r.get(0),
                )
            })
            .unwrap();
        left.apply_agent_identity_page(&page, epoch, 91).unwrap();
        full_page_apply(&right, &page, epoch, 91);
        left.apply_agent_identity_page(&page, epoch, 92).unwrap();
        full_page_apply(&right, &page, epoch, 92);
        for s in [&left, &right] {
            s.activate_agent_identity_replica(93).unwrap();
        }
        for table in [
            "agent_identity_replica_agent",
            "agent_identity_replica_claim",
            "agent_identity_replica_state",
            "agent_identity_terminal_receipt",
            "agent_identity_scope_notification",
            "agent_runtime",
            "agent_residence",
            "agent",
        ] {
            assert_eq!(rows(&left, table), rows(&right, table), "{table}");
        }
    }

    #[test]
    fn page_before_first_snapshot_requires_snapshot_without_writes() {
        let (_dir, s) = store();
        let epoch = s.begin_agent_identity_sync("test").unwrap();
        let page = IdentityPage {
            incarnation: "0123456789abcdef".into(),
            generation: 61,
            cursor: 61,
            entries: vec![],
        };
        let before = total_changes(&s);
        assert!(s
            .apply_agent_identity_page(&page, epoch, 31)
            .unwrap_err()
            .to_string()
            .contains("snapshot_required"));
        assert_eq!(total_changes(&s), before);
    }

    #[test]
    fn page_plan_rejects_snapshot_activation_and_epoch_races() {
        let (_dir, s) = store();
        let a = agent("agent_00000001", "Owner");
        let epoch = s.begin_agent_identity_sync("test").unwrap();
        s.replace_agent_identity_snapshot(&snapshot(vec![a.clone()], vec![]), epoch, 31)
            .unwrap();
        let page = IdentityPage {
            incarnation: "0123456789abcdef".into(),
            generation: 61,
            cursor: 61,
            entries: vec![entry(61, "agent.import", a.clone(), vec![])],
        };
        let encoded = encode_page(&page).unwrap();
        for race in ["snapshot", "activation", "epoch"] {
            let plan = s
                .with_read(|c| plan_page(c, &page, &encoded, epoch))
                .unwrap();
            match race {
                "snapshot" => {
                    let mut changed = a.clone();
                    changed.tag = "snapshot-tag".into();
                    s.replace_agent_identity_snapshot(&snapshot(vec![changed], vec![]), epoch, 32)
                        .unwrap();
                }
                "activation" => s.activate_agent_identity_replica(33).unwrap(),
                _ => {
                    s.begin_agent_identity_sync("new epoch").unwrap();
                }
            }
            let before = total_changes(&s);
            assert!(!s
                .with_conn(|c| apply_page_plan(c, &page, &encoded, &plan, 34))
                .unwrap());
            assert_eq!(total_changes(&s), before);
        }
        assert!(s
            .apply_agent_identity_page(&page, epoch, 35)
            .unwrap_err()
            .to_string()
            .contains("stale identity sync epoch"));
    }

    #[test]
    fn placement_survives_a_reopen_before_the_replica_syncs() {
        let (dir, s) = store();
        let placement = PlacementSnapshot {
            watermark: "projects:8".into(),
            last_success_ms: 11,
            lag_ms: 0,
            projects: vec![Placement {
                rootless: false,
                project_id: "project".into(),
                workspace_id: Some("workspace".into()),
                roots: vec!["/project-root".into()],
            }],
        };
        s.replace_agent_placement(&placement).unwrap();
        drop(s);
        let s = AlfonsoCoreStore::open_cut_release(&dev_descriptor(
            "identity-replica",
            dir.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        assert_eq!(s.agent_placement_snapshot().unwrap(), Some(placement));
    }

    #[test]
    fn placement_refresh_writes_only_changed_projects_and_freshness() {
        let (_dir, s) = store();
        let mut snapshot = PlacementSnapshot {
            watermark: "8".into(),
            last_success_ms: 11,
            lag_ms: 0,
            projects: vec![
                Placement {
                    rootless: false,
                    project_id: "a".into(),
                    workspace_id: None,
                    roots: vec!["/a".into()],
                },
                Placement {
                    rootless: false,
                    project_id: "b".into(),
                    workspace_id: Some("w".into()),
                    roots: vec!["/b".into()],
                },
            ],
        };
        let changes = || {
            s.with_conn(|c| c.query_row("SELECT total_changes()", [], |r| r.get::<_, i64>(0)))
                .unwrap()
        };
        s.replace_agent_placement(&snapshot).unwrap();
        let before = changes();
        s.replace_agent_placement(&snapshot).unwrap();
        assert_eq!(
            changes() - before,
            0,
            "identical refresh must not rewrite rows"
        );
        snapshot.last_success_ms += 5_000;
        snapshot.projects.reverse();
        let before = changes();
        s.replace_agent_placement(&snapshot).unwrap();
        assert_eq!(
            changes() - before,
            1,
            "only the freshness row should change"
        );
        let stored = s.agent_placement_snapshot().unwrap().unwrap();
        assert_eq!(stored.last_success_ms, snapshot.last_success_ms);
        assert_eq!(stored.projects.len(), 2);
        snapshot.projects.retain(|p| p.project_id == "a");
        snapshot.projects[0].workspace_id = Some("new".into());
        snapshot.projects[0].roots.push("/a-second".into());
        let before = changes();
        s.replace_agent_placement(&snapshot).unwrap();
        // Two placement rows change (one removal, one changed project), and each
        // row change also bumps the placement read token the inbox readiness cache
        // checks (read_input_revisions), so SQLite counts four changes.
        assert_eq!(
            changes() - before,
            4,
            "one removal and one changed project, each with its read token bump"
        );
        assert_eq!(s.agent_placement_snapshot().unwrap(), Some(snapshot));
    }

    #[test]
    fn page_orders_repeated_post_images_and_claim_release_and_uses_cursor_not_head() {
        let (_dir, s) = store();
        let epoch = activate(&s, &snapshot(vec![], vec![]));
        let created = agent("agent_00000001", "First");
        let mut renamed = created.clone();
        renamed.name = "Second".into();
        renamed.name_version = 3;
        renamed.agent_generation = 52;
        let mut retired = renamed.clone();
        retired.status = "retired".into();
        retired.terminal_at_ms = Some(70);
        retired.agent_generation = 53;
        let mut page = IdentityPage {
            incarnation: "0123456789abcdef".into(),
            generation: 90,
            cursor: 63,
            entries: vec![
                entry(
                    61,
                    "agent.create",
                    created,
                    vec![claim(1, "agent_00000001", "First", None)],
                ),
                entry(
                    62,
                    "agent.rename",
                    renamed,
                    vec![
                        claim(1, "agent_00000001", "First", Some(62)),
                        claim(2, "agent_00000001", "Second", None),
                    ],
                ),
                entry(
                    63,
                    "agent.dispose",
                    retired,
                    vec![claim(2, "agent_00000001", "Second", Some(70))],
                ),
            ],
        };
        s.apply_agent_identity_page(&page, epoch, 71).unwrap();
        assert_eq!(
            s.agent_identity_applied_pair().unwrap().unwrap().generation,
            63
        );
        assert_eq!(
            s.get_agent_row("agent_00000001").unwrap().unwrap().name,
            "Second"
        );
        assert_eq!(s.with_conn(|c|c.query_row("SELECT count(*) FROM agent_identity_replica_claim WHERE released_at_ms IS NOT NULL",[],|r|r.get::<_,i64>(0))).unwrap(),2);
        let read = s.read_agent_identity_model().unwrap();
        assert_eq!(read.pair.unwrap().generation, 63);
        assert_eq!(read.agents[0].generation, 53);
        assert_eq!(read.claims.len(), 2);
        assert_eq!(read.claims[0].released_at_ms, Some(62));
        assert_eq!(read.claims[1].released_at_ms, Some(70));
        s.apply_agent_identity_page(&page, epoch, 72).unwrap();
        assert_eq!(
            s.with_conn(|c| c.query_row(
                "SELECT count(*) FROM agent_identity_terminal_receipt",
                [],
                |r| r.get::<_, i64>(0)
            ))
            .unwrap(),
            1
        );
        page.entries.clear();
        page.cursor = 90;
        s.apply_agent_identity_page(&page, epoch, 73).unwrap();
        assert_eq!(
            s.agent_identity_applied_pair().unwrap().unwrap().generation,
            90
        );
    }

    #[test]
    fn page_applies_published_supervisor_set_and_clear() {
        use sha2::{Digest, Sha256};

        #[derive(Deserialize)]
        struct ServedReply {
            result: IdentityPage,
        }
        #[derive(Deserialize)]
        struct ServedRecord {
            op: String,
            request: Value,
            reply: ServedReply,
        }

        let bytes = include_bytes!("../../../test-vectors/entorhinal-agent-supervisor-v1/agent-identity-changes-v1/agent-supervisor-changes.json");
        assert_eq!(
            format!("{:x}", Sha256::digest(bytes)),
            "e349a126702893b1ab3302bd56c5fa54a3419f0704d08edcabf5b0bc6b916691"
        );
        let records: Vec<ServedRecord> = serde_json::from_slice(bytes).unwrap();
        let [record] = records.as_slice() else {
            panic!("expected one published changes reply")
        };
        assert_eq!(record.op, "agent.changes");
        assert_eq!(record.request["cursor"], 5);
        let page = &record.reply.result;
        let [set, clear] = page.entries.as_slice() else {
            panic!("expected a set then a clear")
        };
        assert_eq!(set.op, "agent.set_supervisor");
        assert_eq!(clear.op, "agent.set_supervisor");
        let supervisor = "agent_1010101010101010";

        let (_dir, store) = store();
        let before = IdentityAgent {
            agent_generation: 1,
            supervisor_agent_id: None,
            ..set.row.clone()
        };
        let supervisor_row = IdentityAgent {
            agent_id: supervisor.into(),
            name: "Top-level head".into(),
            tag: "Top-level head".into(),
            request_key: None,
            ..before.clone()
        };
        let epoch = activate(
            &store,
            &IdentitySnapshot {
                generation: 5,
                ..snapshot(vec![before, supervisor_row], vec![])
            },
        );
        let set_page = IdentityPage {
            cursor: set.seq,
            entries: vec![set.clone()],
            ..page.clone()
        };
        store
            .apply_agent_identity_page(&set_page, epoch, 701)
            .unwrap();
        assert_eq!(
            store
                .agent_hire_metadata(&set.agent_id)
                .unwrap()
                .supervisor_agent_id
                .as_deref(),
            Some(supervisor)
        );
        store.apply_agent_identity_page(page, epoch, 702).unwrap();
        assert_eq!(
            store
                .agent_hire_metadata(&clear.agent_id)
                .unwrap()
                .supervisor_agent_id,
            None
        );
        assert_eq!(
            store
                .agent_identity_applied_pair()
                .unwrap()
                .unwrap()
                .generation,
            7
        );
        assert_eq!(
            store
                .get_agent_row(&clear.agent_id)
                .unwrap()
                .unwrap()
                .generation,
            3
        );
    }

    #[test]
    fn page_applies_served_set_namespace_vector_and_preserves_claim_history() {
        use sha2::{Digest, Sha256};

        #[derive(Deserialize)]
        struct ServedReply {
            result: IdentityPage,
        }
        #[derive(Deserialize)]
        struct ServedRecord {
            op: String,
            request: Value,
            reply: ServedReply,
        }

        let bytes =
            include_bytes!("../../../test-vectors/agent-identity-changes-v1/agent-changes.json");
        assert_eq!(
            format!("{:x}", Sha256::digest(bytes)),
            "5749b3344999ef3c322ce643137f922d6ad040e71727a9eba6c062fbe7c4b33e"
        );
        let mut records: Vec<ServedRecord> = serde_json::from_slice(bytes).unwrap();
        assert_eq!(records.len(), 1);
        let record = records.pop().unwrap();
        assert_eq!(record.op, "agent.changes");
        assert_eq!(
            record.request,
            serde_json::json!({"cursor": 7, "incarnation": "0123456789abcdef", "wait": false})
        );
        let page = record.reply.result;
        assert_eq!(page.entries.len(), 3);

        let (_dir, s) = store();
        // Reconstruct the imported rows and active claims before the upstream
        // repair and placement writes, including the claim the pure clear omits.
        let before = page
            .entries
            .iter()
            .zip([Some("served-project"), Some("served-workspace"), None])
            .map(|(entry, workspace)| IdentityAgent {
                workspace_id: workspace.map(str::to_string),
                agent_generation: 3,
                updated_at_ms: 10,
                ..entry.row.clone()
            })
            .collect();
        let unchanged_claim = IdentityClaim {
            namespace_kind: "workspace".into(),
            namespace_key: "served-workspace".into(),
            ..claim(2, "agent_0000000000000003", "Stored workspace", None)
        };
        let old_claim = |index: usize| IdentityClaim {
            released_at_ms: None,
            ..page.entries[index].claims[0].clone()
        };
        let epoch = activate(
            &s,
            &IdentitySnapshot {
                generation: 7,
                ..snapshot(
                    before,
                    vec![old_claim(0), unchanged_claim.clone(), old_claim(2)],
                )
            },
        );
        s.apply_agent_identity_page(&page, epoch, 701).unwrap();
        assert_eq!(
            s.agent_identity_applied_pair().unwrap().unwrap().generation,
            11
        );
        let read = s.read_agent_identity_model().unwrap();
        assert_eq!(read.agents.len(), 3);
        for entry in &page.entries {
            assert_eq!(entry.op, "agent.set_namespace");
            let row = s.get_agent_row(&entry.agent_id).unwrap().unwrap();
            let replica = read
                .agents
                .iter()
                .find(|a| a.agent_id == entry.agent_id)
                .unwrap();
            assert_eq!(replica, &row);
            assert_eq!(row.workspace_id, None);
            assert_eq!(row.generation, 4);
            assert_eq!(row.name, entry.row.name);
            assert_eq!(row.name_version, entry.row.name_version);
            assert_eq!(row.name_normalization_version, 1);
            assert!(!row.tag.is_empty());
            assert_eq!(row.tag, entry.row.tag);
            assert_eq!(row.labels, entry.row.labels);
            assert_eq!(row.role, entry.row.role);
            assert_eq!(row.project_id, entry.row.project_id);
            assert_eq!(row.github_identity, entry.row.github_identity);
            assert_eq!(row.created_at_ms, 10);
            assert_eq!(row.updated_at_ms, 700);
            assert_eq!(row.terminal, None);
        }
        let persisted_claims = read.claims;
        let claims = persisted_claims
            .iter()
            .map(|c| {
                assert_eq!(c.namespace_kind, "workspace");
                assert_eq!(c.name_normalization_version, 1);
                (
                    c.claim_id,
                    c.agent_id.as_str(),
                    c.namespace_key.as_str(),
                    c.released_at_ms,
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(
            claims,
            vec![
                (1, "agent_0000000000000001", "served-project", Some(700)),
                (2, "agent_0000000000000003", "served-workspace", None),
                (3, "agent_0000000000000002", "served-workspace", Some(700)),
                (4, "agent_0000000000000001", "served-workspace", None),
                (5, "agent_0000000000000002", "destination", None),
            ]
        );
        assert_eq!(
            serde_json::to_value(persisted_claims.iter().find(|c| c.claim_id == 2).unwrap())
                .unwrap(),
            serde_json::to_value(unchanged_claim).unwrap()
        );
        for entry in &page.entries {
            for expected in &entry.claims {
                let replica = persisted_claims
                    .iter()
                    .find(|c| c.claim_id == expected.claim_id)
                    .unwrap();
                assert_eq!(
                    serde_json::to_value(replica).unwrap(),
                    serde_json::to_value(expected).unwrap()
                );
            }
        }
    }

    #[test]
    fn page_rejects_obsolete_set_workspace_op_without_advancing() {
        let (_dir, s) = store();
        let epoch = activate(&s, &snapshot(vec![], vec![]));
        let page = IdentityPage {
            incarnation: "0123456789abcdef".into(),
            generation: 61,
            cursor: 61,
            entries: vec![entry(
                61,
                "agent.set_workspace",
                agent("agent_00000001", "Obsolete"),
                vec![],
            )],
        };
        assert!(s.apply_agent_identity_page(&page, epoch, 62).is_err());
        assert_eq!(
            s.agent_identity_applied_pair().unwrap().unwrap().generation,
            60
        );
        assert!(s.read_agent_identity_model().unwrap().agents.is_empty());
    }

    #[test]
    fn page_accepts_head_and_hiree_rows_without_workspace_and_readers_use_placement() {
        let (_dir, s) = store();
        // Entorhinal stores no workspace on heads and hirees: their workspace is
        // always the placement of their project, which core mirrors locally.
        s.replace_agent_placement(&PlacementSnapshot {
            watermark: "projects:1".into(),
            last_success_ms: 11,
            lag_ms: 0,
            projects: vec![Placement {
                rootless: false,
                project_id: "project-a".into(),
                workspace_id: Some("ws-placed".into()),
                roots: vec!["/project-a".into()],
            }],
        })
        .unwrap();
        let epoch = activate(&s, &snapshot(vec![], vec![]));
        let mut head = agent("agent_00000001", "Head");
        head.role = AgentRole::Head;
        head.project_id = Some("project-a".into());
        head.workspace_id = None;
        let mut hiree = agent("agent_00000002", "Hiree");
        hiree.role = AgentRole::Hiree;
        hiree.project_id = Some("project-a".into());
        hiree.workspace_id = None;
        let page = IdentityPage {
            incarnation: "0123456789abcdef".into(),
            generation: 62,
            cursor: 62,
            entries: vec![
                entry(
                    61,
                    "agent.create",
                    head,
                    vec![claim(1, "agent_00000001", "Head", None)],
                ),
                entry(
                    62,
                    "agent.create",
                    hiree,
                    vec![claim(2, "agent_00000002", "Hiree", None)],
                ),
            ],
        };
        s.apply_agent_identity_page(&page, epoch, 63).unwrap();
        for (id, role) in [
            ("agent_00000001", AgentRole::Head),
            ("agent_00000002", AgentRole::Hiree),
        ] {
            let row = s.get_agent_row(id).unwrap().unwrap();
            assert_eq!(row.role, role);
            assert_eq!(row.workspace_id, None);
            assert_eq!(
                s.agent_placement_workspace(&row).unwrap().as_deref(),
                Some("ws-placed")
            );
        }
        let listed = s
            .list_agents(&crate::agent_registry::AgentListFilter {
                role: None,
                project_id: None,
                workspace_id: Some("ws-placed".into()),
                include_gone: false,
                after_agent_id: None,
                limit: 10,
            })
            .unwrap();
        assert_eq!(
            listed
                .rows
                .iter()
                .map(|r| r.agent_id.as_str())
                .collect::<Vec<_>>(),
            vec!["agent_00000001", "agent_00000002"]
        );
        let read = s.read_agent_identity_model().unwrap();
        assert!(read.agents.iter().all(|a| a.workspace_id.is_none()));
    }

    #[test]
    fn page_cursor_before_applied_generation_requires_snapshot_and_preserves_pair() {
        let (_dir, s) = store();
        let snap = snapshot(vec![], vec![]);
        let epoch = activate(&s, &snap);
        let pair = s.agent_identity_applied_pair().unwrap().unwrap();
        assert_eq!(pair.generation, snap.generation);
        let page = IdentityPage {
            incarnation: snap.incarnation,
            generation: snap.generation,
            cursor: snap.generation - 1,
            entries: vec![],
        };

        let refusal = s.apply_agent_identity_page(&page, epoch, 40).unwrap_err();
        assert!(
            refusal.to_string().contains("snapshot_required"),
            "{refusal}"
        );
        assert_eq!(s.agent_identity_applied_pair().unwrap(), Some(pair));
    }

    #[test]
    fn page_incarnation_mismatch_requires_snapshot_and_preserves_pair() {
        let (_dir, s) = store();
        let snap = snapshot(vec![], vec![]);
        let epoch = activate(&s, &snap);
        let pair = s.agent_identity_applied_pair().unwrap().unwrap();
        assert_eq!(pair.incarnation, snap.incarnation);
        let page = IdentityPage {
            incarnation: "fedcba9876543210".into(),
            generation: snap.generation,
            cursor: snap.generation,
            entries: vec![],
        };

        let refusal = s.apply_agent_identity_page(&page, epoch, 40).unwrap_err();
        assert!(
            refusal.to_string().contains("snapshot_required"),
            "{refusal}"
        );
        assert_eq!(s.agent_identity_applied_pair().unwrap(), Some(pair));
    }

    #[test]
    fn page_cursor_after_head_generation_requires_snapshot_and_preserves_pair() {
        let (_dir, s) = store();
        let snap = snapshot(vec![], vec![]);
        let epoch = activate(&s, &snap);
        let pair = s.agent_identity_applied_pair().unwrap().unwrap();
        assert_eq!(pair.generation, snap.generation);
        let page = IdentityPage {
            incarnation: snap.incarnation,
            generation: snap.generation,
            cursor: snap.generation + 1,
            entries: vec![],
        };

        let refusal = s.apply_agent_identity_page(&page, epoch, 40).unwrap_err();
        assert!(
            refusal.to_string().contains("snapshot_required"),
            "{refusal}"
        );
        assert_eq!(s.agent_identity_applied_pair().unwrap(), Some(pair));
    }

    #[test]
    fn malformed_snapshots_pages_and_late_epochs_leave_last_good_revision() {
        let (_dir, s) = store();
        let good = snapshot(
            vec![agent("agent_00000001", "Good")],
            vec![claim(1, "agent_00000001", "Good", None)],
        );
        let epoch = activate(&s, &good);
        let mut bad = good.clone();
        bad.agents.push(bad.agents[0].clone());
        assert!(s.replace_agent_identity_snapshot(&bad, epoch, 40).is_err());
        bad = good.clone();
        bad.claims.push(bad.claims[0].clone());
        assert!(s.replace_agent_identity_snapshot(&bad, epoch, 40).is_err());
        let mut changed = agent("agent_00000001", "Bad");
        changed.agent_generation = 52;
        let e = entry(61, "agent.rename", changed, vec![]);
        let mut page = IdentityPage {
            incarnation: good.incarnation.clone(),
            generation: 62,
            cursor: 62,
            entries: vec![e.clone(), e.clone()],
        };
        assert!(s.apply_agent_identity_page(&page, epoch, 41).is_err());
        page.entries.truncate(1);
        page.entries[0].claims = vec![claim(2, "agent_00000002", "Wrong", None)];
        assert!(s.apply_agent_identity_page(&page, epoch, 41).is_err());
        let next = s.begin_agent_identity_sync("reconnect").unwrap();
        assert!(next > epoch);
        assert!(s.replace_agent_identity_snapshot(&good, epoch, 42).is_err());
        assert_eq!(
            s.get_agent_row("agent_00000001").unwrap().unwrap().name,
            "Good"
        );
        assert_eq!(
            s.agent_identity_applied_pair().unwrap().unwrap().generation,
            60
        );
    }

    #[test]
    fn first_binding_cas_and_runtime_writes_never_change_identity_generation() {
        let (_dir, s) = store();
        let mut head = agent("agent_00000001", "Head");
        head.role = AgentRole::Head;
        head.project_id = Some("project".into());
        activate(
            &s,
            &snapshot(vec![head], vec![claim(1, "agent_00000001", "Head", None)]),
        );
        assert!(s
            .bind_agent_first_residence(
                "agent_00000001",
                &residence("first"),
                Some("persona://local"),
                40
            )
            .unwrap());
        assert!(!s
            .bind_agent_first_residence("agent_00000001", &residence("loser"), None, 41)
            .unwrap());
        let row = s.get_agent_row("agent_00000001").unwrap().unwrap();
        assert_eq!(row.generation, 51);
        assert_eq!(row.persona_ref.as_deref(), Some("persona://local"));
        assert_eq!(
            row.residence.unwrap().address_json,
            residence("first").address_json
        );
        assert_eq!(s.list_live_session_scopes().unwrap().len(), 1);
    }

    fn lifecycle_fixture(s: &AlfonsoCoreStore) {
        s.bind_agent_first_residence("agent_00000001", &residence("head-session"), None, 40)
            .unwrap();
        s.with_conn(|c| {
            c.execute("INSERT INTO agent_delivery(agent_id,delivery_id,canonical_request_hash,canonical_body_bytes,urgency,state,accepted_disposition,committed_order,queued_at_ms,expires_at_ms,attempts) VALUES('agent_00000001','delivery',?1,x'7b7d','normal','accepted_queued','queued',1,40,1000,0)",["a".repeat(64)])?;
            c.execute_batch("INSERT INTO wake_fire(fire_id,agent_id,source_kind,input_key,user_prose,machine_value_json,delivery_action,due_at,created_at) VALUES('wf_0000000000000001','agent_00000001','idleness','input','wake','{}','wake',41,40)")?;
            c.execute_batch("INSERT INTO flow_package(package,version,code_hash,manifest_json,registered_at_ms,approval_state) VALUES('owned-package',1,printf('%064d',0),'{}',1,'approved');
                INSERT INTO flow_instance(flow_id,package,agent_id,updated_at_ms) VALUES('owned','owned-package','agent_00000001',1);
                INSERT INTO flow_scope(flow_id,version,code_hash,install_id,scope_ref,scope_epoch,agent_id,targets_json)
                    SELECT flow_id,version,code_hash,install_id,'legacy-owned-ref',1,agent_id,'[]' FROM flow_scope_authority WHERE flow_id='owned';")?;
            Ok(())
        }).unwrap();
    }

    #[test]
    fn terminal_page_ends_schedules_and_inbox_items_only_for_terminal_targets() {
        use crate::inbox::{InboxContext, InboxTarget};
        use crate::wake_policy::{
            CreateWakeScheduleInput, WakePayloadKind, WakeScheduleCreator, WakeScopeKind,
            WakeWhenKind,
        };
        use cortexkit_role_agent_inbox::post::{Attention, Content, Notice};
        use cortexkit_role_agent_inbox::read::ItemState;

        for status in ["retired", "merged"] {
            let (_dir, s) = store();
            let live = agent("agent_00000001", "Owner");
            let survivor = agent("agent_00000002", "Survivor");
            let epoch = activate(&s, &snapshot(vec![live.clone(), survivor.clone()], vec![]));
            let mut items = Vec::new();
            for a in [&live, &survivor] {
                s.bind_agent_first_residence(&a.agent_id, &residence(&a.agent_id), None, 40)
                    .unwrap();
                let target = InboxTarget::Head(a.agent_id.clone());
                let id = s
                    .inbox_insert(
                        &InboxContext::core("test", Attention::Wake),
                        &target,
                        &Notice::new("message", Content::text("Hi"), Attention::Wake),
                        &[],
                        41,
                    )
                    .unwrap()
                    .unwrap()
                    .item_id
                    .unwrap();
                items.push(id);
            }
            let schedule = |scope_kind, scope_key: &str, author: &str| {
                s.create_wake_schedule(&CreateWakeScheduleInput {
                    tz: None,
                    scope_kind,
                    scope_key: scope_key.into(),
                    when_kind: WakeWhenKind::Interval,
                    when_expr: "60000".into(),
                    condition_ref: None,
                    payload_kind: WakePayloadKind::WakePrompt,
                    payload_json: r#"{"prompt":"check in"}"#.into(),
                    mint_work_allowed: false,
                    created_by_kind: WakeScheduleCreator::Agent,
                    one_shot: true,
                    created_by: format!("agent:{author}"),
                    now: 41,
                })
                .unwrap()
                .schedule_id
            };
            let targeted = schedule(WakeScopeKind::Agent, &live.agent_id, &survivor.agent_id);
            let authored = schedule(WakeScopeKind::Global, "", &live.agent_id);
            let kept = schedule(WakeScopeKind::Agent, &survivor.agent_id, &live.agent_id);
            s.arm_wake_schedule(&targeted, 60_041, 41).unwrap();
            let timer = |id: &str| s.get_wake_schedule(id).unwrap().unwrap();
            assert_eq!(s.diagnostics_stranded_inbox(70, 70).unwrap().len(), 2);
            let mut terminal = live;
            terminal.status = status.into();
            terminal.terminal_at_ms = Some(80);
            terminal.agent_generation = 52;
            if status == "merged" {
                terminal.merged_into = Some(survivor.agent_id.clone());
            }
            let page = IdentityPage {
                incarnation: "0123456789abcdef".into(),
                generation: 61,
                cursor: 61,
                entries: vec![entry(
                    61,
                    if status == "retired" {
                        "agent.dispose"
                    } else {
                        "agent.merge"
                    },
                    terminal,
                    vec![],
                )],
            };
            s.with_conn(|c| c.execute_batch("CREATE TEMP TRIGGER refuse_inbox_retirement BEFORE UPDATE OF state ON inbox_item WHEN NEW.state='retired' BEGIN SELECT RAISE(ABORT,'retirement fault'); END;")).unwrap();
            assert!(s.apply_agent_identity_page(&page, epoch, 81).is_err());
            assert!(s
                .get_agent_row("agent_00000001")
                .unwrap()
                .unwrap()
                .terminal
                .is_none());
            assert_eq!(
                s.inbox_get(&items[0]).unwrap().unwrap().state,
                ItemState::Pending
            );
            assert_eq!(timer(&targeted).next_fire_at, Some(60_041));
            assert_eq!(timer(&authored).failed_at, None);
            s.with_conn(|c| c.execute_batch("DROP TRIGGER refuse_inbox_retirement"))
                .unwrap();
            s.apply_agent_identity_page(&page, epoch, 81).unwrap();
            for id in [&targeted, &authored] {
                let row = timer(id);
                assert!(
                    row.failed_at.is_some(),
                    "terminal schedule was not ended: {status}: {id}"
                );
                assert_eq!(row.next_fire_at, None);
                assert_eq!(row.last_fired_at, None);
            }
            assert_eq!(timer(&kept).failed_at, None);
            let ended = s.inbox_get(&items[0]).unwrap().unwrap();
            assert_eq!(ended.state, ItemState::Retired);
            assert_eq!(ended.retired_reason.as_deref(), Some("target_terminal"));
            assert_eq!(ended.terminal_at_ms, Some(80));
            assert_eq!(
                s.inbox_get(&items[1]).unwrap().unwrap().state,
                ItemState::Pending
            );
            let stranded = s.diagnostics_stranded_inbox(90, 90).unwrap();
            assert_eq!(stranded.len(), 1);
            assert_eq!(stranded[0].item_id, items[1]);
            assert!(s
                .inbox_target_residence(&InboxTarget::Head("agent_00000001".into()))
                .unwrap()
                .is_none());
            s.apply_agent_identity_page(&page, epoch, 82).unwrap();
            assert_eq!(
                s.inbox_get(&items[0]).unwrap().unwrap().terminal_at_ms,
                Some(80)
            );
        }
    }

    #[test]
    fn dispose_and_merge_have_once_only_receipts_and_remove_local_instance_scopes() {
        for status in ["retired", "merged"] {
            let (_dir, s) = store();
            let live = agent("agent_00000001", "Owner");
            let survivor = agent("agent_00000002", "Survivor");
            let epoch = activate(&s, &snapshot(vec![live.clone(), survivor.clone()], vec![]));
            lifecycle_fixture(&s);
            let mut terminal = live;
            terminal.status = status.into();
            terminal.terminal_at_ms = Some(80);
            terminal.agent_generation = 52;
            if status == "merged" {
                terminal.merged_into = Some(survivor.agent_id.clone());
            }
            let page = IdentityPage {
                incarnation: "0123456789abcdef".into(),
                generation: 61,
                cursor: 61,
                entries: vec![entry(
                    61,
                    if status == "retired" {
                        "agent.dispose"
                    } else {
                        "agent.merge"
                    },
                    terminal.clone(),
                    vec![],
                )],
            };
            s.apply_agent_identity_page(&page, epoch, 81).unwrap();
            s.apply_agent_identity_page(&page, epoch, 82).unwrap();
            s.replace_agent_identity_snapshot(
                &IdentitySnapshot {
                    incarnation: page.incarnation.clone(),
                    generation: 61,
                    agents: vec![terminal, survivor],
                    claims: vec![],
                },
                epoch,
                83,
            )
            .unwrap();
            let receipt=s.with_conn(|c|c.query_row("SELECT bounced_deliveries,revoked_flows FROM agent_identity_terminal_receipt",[],|r|Ok((r.get::<_,i64>(0)?,r.get::<_,i64>(1)?)))).unwrap();
            assert_eq!(receipt, (if status == "retired" { 1 } else { 0 }, 0));
            assert!(s.flow_instance_scope("owned").unwrap().is_none());
            assert_eq!(
                s.with_conn(
                    |c| c.query_row("SELECT superseded_at FROM wake_fire", [], |r| r
                        .get::<_, i64>(0))
                )
                .unwrap(),
                80
            );
            assert_eq!(s.with_conn(|c|c.query_row("SELECT count(*) FROM agent_identity_scope_notification WHERE agent_id='agent_00000001'",[],|r|r.get::<_,i64>(0))).unwrap(),2);
            assert!(s.list_live_session_scopes().unwrap().is_empty());
        }
    }

    #[test]
    fn page_failures_after_row_claim_lifecycle_and_checkpoint_are_all_or_none() {
        for boundary in ["row", "claim", "lifecycle", "checkpoint"] {
            let (_dir, s) = store();
            let live = agent("agent_00000001", "Owner");
            let epoch = activate(
                &s,
                &snapshot(
                    vec![live.clone()],
                    vec![claim(1, "agent_00000001", "Owner", None)],
                ),
            );
            lifecycle_fixture(&s);
            let sql=match boundary {
                "row"=>"CREATE TRIGGER fault AFTER UPDATE ON agent_identity_replica_agent BEGIN SELECT RAISE(ABORT,'after row'); END;",
                "claim"=>"CREATE TRIGGER fault AFTER UPDATE ON agent_identity_replica_claim BEGIN SELECT RAISE(ABORT,'after claim'); END;",
                "lifecycle"=>"CREATE TRIGGER fault BEFORE INSERT ON agent_identity_terminal_receipt BEGIN SELECT RAISE(ABORT,'after lifecycle'); END;",
                _=>"CREATE TRIGGER fault AFTER UPDATE ON agent_identity_replica_state BEGIN SELECT RAISE(ABORT,'after checkpoint'); END;",
            };
            s.with_conn(|c| c.execute_batch(sql)).unwrap();
            let mut terminal = live;
            terminal.status = "retired".into();
            terminal.terminal_at_ms = Some(80);
            terminal.agent_generation = 52;
            let page = IdentityPage {
                incarnation: "0123456789abcdef".into(),
                generation: 61,
                cursor: 61,
                entries: vec![entry(
                    61,
                    "agent.dispose",
                    terminal,
                    vec![claim(1, "agent_00000001", "Owner", Some(80))],
                )],
            };
            let err = s.apply_agent_identity_page(&page, epoch, 81).unwrap_err();
            assert!(err.to_string().contains("after"), "{boundary}: {err}");
            assert!(
                s.get_agent_row("agent_00000001")
                    .unwrap()
                    .unwrap()
                    .terminal
                    .is_none(),
                "{boundary}"
            );
            assert_eq!(
                s.agent_identity_applied_pair().unwrap().unwrap().generation,
                60
            );
            assert!(s.flow_instance_scope("owned").unwrap().is_some());
            assert_eq!(s.list_live_session_scopes().unwrap().len(), 1);
            assert_eq!(
                s.with_conn(|c| c.query_row(
                    "SELECT count(*) FROM agent_identity_terminal_receipt",
                    [],
                    |r| r.get::<_, i64>(0)
                ))
                .unwrap(),
                0
            );
            assert_eq!(
                s.with_conn(
                    |c| c.query_row("SELECT bounced_at_ms FROM agent_delivery", [], |r| r
                        .get::<_, Option<i64>>(0))
                )
                .unwrap(),
                None
            );
            s.with_conn(|c| c.execute_batch("DROP TRIGGER fault"))
                .unwrap();
            s.apply_agent_identity_page(&page, epoch, 82).unwrap();
            assert_eq!(
                s.agent_identity_applied_pair().unwrap().unwrap().generation,
                61
            );
        }
    }

    #[test]
    fn snapshot_fault_keeps_payload_and_pair_and_activation_has_its_own_commit() {
        let (dir, s) = store();
        let good = snapshot(vec![agent("agent_00000001", "Before")], vec![]);
        let epoch = activate(&s, &good);
        s.with_conn(|c|c.execute_batch("CREATE TRIGGER fault AFTER UPDATE ON agent_identity_replica_state BEGIN SELECT RAISE(ABORT,'snapshot checkpoint'); END")).unwrap();
        let mut next = good.clone();
        next.incarnation = "fedcba9876543210".into();
        next.generation = 1;
        next.agents[0].name = "After".into();
        assert!(s
            .replace_agent_identity_snapshot(&next, epoch, 100)
            .is_err());
        assert_eq!(
            s.get_agent_row("agent_00000001").unwrap().unwrap().name,
            "Before"
        );
        assert_eq!(
            s.agent_identity_applied_pair().unwrap().unwrap().generation,
            60
        );
        s.with_conn(|c| c.execute_batch("DROP TRIGGER fault"))
            .unwrap();
        s.replace_agent_identity_snapshot(&next, epoch, 101)
            .unwrap();
        drop(s);
        let read = AlfonsoCoreStore::open_read_only(&dev_descriptor(
            "identity-replica",
            dir.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        assert_eq!(
            read.get_agent_row("agent_00000001").unwrap().unwrap().name,
            "After"
        );
        assert_eq!(
            read.agent_identity_applied_pair()
                .unwrap()
                .unwrap()
                .generation,
            1
        );
        drop(read);
        let (_dir, s) = store();
        let epoch = s.begin_agent_identity_sync("init").unwrap();
        s.replace_agent_identity_snapshot(&good, epoch, 2).unwrap();
        s.with_conn(|c|c.execute_batch("CREATE TRIGGER activation_fault BEFORE UPDATE OF state ON agent_identity_cutover WHEN NEW.state='active' BEGIN SELECT RAISE(ABORT,'activation commit'); END")).unwrap();
        assert!(s.activate_agent_identity_replica(3).is_err());
        assert_eq!(
            s.agent_identity_cutover_state().unwrap(),
            Some(CutoverState::ReplicaReady)
        );
        assert_eq!(
            s.agent_identity_applied_pair().unwrap().unwrap().generation,
            60
        );
        s.with_conn(|c| c.execute_batch("DROP TRIGGER activation_fault"))
            .unwrap();
        s.activate_agent_identity_replica(4).unwrap();
        assert_eq!(
            s.agent_identity_cutover_state().unwrap(),
            Some(CutoverState::Active)
        );
    }

    /// The replica copies the identity authority, yet it must stay in backups.
    /// Core serves the last-good replica until a new binding's first snapshot
    /// commits, and that snapshot needs the replica's state row to start. A
    /// store restored without the three replica tables cannot start a resync,
    /// knows no agent, and the periodic scope reconciliation reads that as every
    /// head losing its identity. Open therefore does not rebuild them; this test
    /// records why.
    #[test]
    fn identity_replica_left_empty_by_a_restore_is_not_a_cold_cache() {
        let (_dir, s) = store();
        let snap = snapshot(vec![agent("agent_00000001", "Owner")], vec![]);
        activate(&s, &snap);
        lifecycle_fixture(&s);
        s.reconcile_session_scopes(42, 100).unwrap();
        assert_eq!(s.list_live_session_scopes().unwrap().len(), 1);
        // Test stores cut identity in-process, so they cannot be reopened as a
        // cut store; open does not touch these tables, so emptying them in
        // place leaves the same state a restore would.
        s.with_board_write_for_test(|c| {
            c.execute_batch(
                "DELETE FROM agent_identity_replica_claim;
                 DELETE FROM agent_identity_replica_agent;
                 DELETE FROM agent_identity_replica_state;",
            )
        })
        .unwrap();
        assert!(
            s.begin_agent_identity_sync("process_start").is_err(),
            "without its state row the consumer cannot begin a resync"
        );
        assert!(s.get_agent_row("agent_00000001").unwrap().is_none());
        s.reconcile_session_scopes(43, 100).unwrap();
        assert!(
            s.list_live_session_scopes().unwrap().is_empty(),
            "an empty replica removes every live head scope"
        );
    }

    #[test]
    fn empty_restore_quarantines_and_reappearance_recovers_session_scopes() {
        let (_dir, s) = store();
        let snap = snapshot(vec![agent("agent_00000001", "Owner")], vec![]);
        let epoch = activate(&s, &snap);
        lifecycle_fixture(&s);
        s.replace_agent_identity_snapshot(&snapshot(vec![], vec![]), epoch, 50)
            .unwrap();
        assert!(s.list_live_session_scopes().unwrap().is_empty());
        assert_eq!(
            s.with_conn(|c| c.query_row(
                "SELECT count(*) FROM agent_identity_terminal_receipt",
                [],
                |r| r.get::<_, i64>(0)
            ))
            .unwrap(),
            0
        );
        let error = s
            .with_conn(|c| check_live(c, "agent_00000001"))
            .unwrap_err();
        assert!(error.to_string().contains("agent_quarantined"));
        s.replace_agent_identity_snapshot(&snap, epoch, 51).unwrap();
        s.reconcile_session_scopes(52, 100).unwrap();
        assert_eq!(s.list_live_session_scopes().unwrap().len(), 1);
        assert_eq!(
            s.with_conn(|c| c.query_row(
                "SELECT count(*) FROM agent_identity_quarantine WHERE recovered_at_ms IS NULL",
                [],
                |r| r.get::<_, i64>(0)
            ))
            .unwrap(),
            0
        );
    }

    /// A runner-hosted Pi head has no plugin registration to renew, so the
    /// extension's sweep, even releasing foreign residences, leaves it alone;
    /// a different session still cannot take its residence.
    #[test]
    fn a_runner_attached_pi_residence_survives_the_plugin_sweep() {
        let (_dir, s) = store();
        let mut head = agent("agent_00000001", "Head");
        head.role = AgentRole::Head;
        head.project_id = Some("project".into());
        let epoch = s.begin_agent_identity_sync("init").unwrap();
        s.replace_agent_identity_snapshot(&snapshot(vec![head], vec![]), epoch, 3)
            .unwrap();
        s.activate_agent_identity_replica(4).unwrap();
        let residence = |session: &str| {
            AgentResidence {
            machine_id: "machine-test".into(),
            harness: ResidenceHarness::Pi,
            address_json: json!({"v":1,"route":"runner","session":session,"registration_id":format!("runner:thalamus-pi:{session}"),"project_root":"/project","connection_epoch":1,"generation":1}).to_string(),
            epoch: 1,
            state: ResidenceState::Live,
        }
        };
        assert!(matches!(
            s.claim_pi_plugin_residence("project", &residence("pi-a"), None, 5)
                .unwrap(),
            crate::agent_registry::PiHeadClaim::Attached { .. }
        ));
        assert_eq!(
            s.release_pi_plugin_residences_except(&[], "owned-", true, 6)
                .unwrap(),
            0
        );
        assert!(s
            .get_agent_row("agent_00000001")
            .unwrap()
            .unwrap()
            .residence
            .is_some());
        // The same session attaching again keeps it; another session conflicts.
        assert!(matches!(
            s.claim_pi_plugin_residence("project", &residence("pi-a"), None, 7)
                .unwrap(),
            crate::agent_registry::PiHeadClaim::Attached { .. }
        ));
        assert!(matches!(
            s.claim_pi_plugin_residence("project", &residence("pi-b"), None, 8)
                .unwrap(),
            crate::agent_registry::PiHeadClaim::Conflict { .. }
        ));
    }

    #[test]
    fn pi_claim_is_non_active_safe_and_claim_release_do_not_advance_identity() {
        let (_dir, s) = store();
        let pi=AgentResidence {machine_id:"machine-test".into(),harness:ResidenceHarness::Pi,address_json:json!({"v":1,"route":"pi_plugin","session":"pi-session","registration_id":"owned-1","project_root":"/project","connection_epoch":1,"generation":1}).to_string(),epoch:1,state:ResidenceState::Live};
        assert_eq!(
            s.claim_pi_plugin_residence("project", &pi, None, 2)
                .unwrap(),
            crate::agent_registry::PiHeadClaim::NoRegistryHead
        );
        let mut head = agent("agent_00000001", "Head");
        head.role = AgentRole::Head;
        head.project_id = Some("project".into());
        let epoch = s.begin_agent_identity_sync("init").unwrap();
        let snap = snapshot(vec![head], vec![]);
        s.replace_agent_identity_snapshot(&snap, epoch, 3).unwrap();
        s.activate_agent_identity_replica(4).unwrap();
        assert!(matches!(
            s.claim_pi_plugin_residence("project", &pi, None, 5)
                .unwrap(),
            crate::agent_registry::PiHeadClaim::Attached { .. }
        ));
        assert_eq!(
            s.get_agent_row("agent_00000001")
                .unwrap()
                .unwrap()
                .generation,
            51
        );
        assert_eq!(
            s.release_pi_plugin_residences_except(&[], "owned-", true, 6)
                .unwrap(),
            1
        );
        assert_eq!(
            s.get_agent_row("agent_00000001")
                .unwrap()
                .unwrap()
                .generation,
            51
        );
        assert!(s
            .get_agent_row("agent_00000001")
            .unwrap()
            .unwrap()
            .residence
            .is_none());
    }

    #[test]
    fn never_served_adoption_commits_pair_and_consumes_eligibility_once() {
        let (dir, s) = store();
        let path = dir.join("agent-registry-zero-import.sqlite");
        assert!(!path.exists());
        let intent = s.prepare_agent_identity_zero_import(2).unwrap().unwrap();
        assert!(path.is_file());
        s.record_agent_identity_relay_outcome(
            &intent.request_key,
            "refusal",
            &json!({"code":"import_already_done"}),
            None,
            None,
            3,
        )
        .unwrap();
        let epoch = s.begin_agent_identity_sync("auto-adopt").unwrap();
        let mut snap = snapshot(vec![], vec![]);
        snap.generation = -1;
        assert!(s
            .adopt_never_served_agent_identity_snapshot(&snap, &intent.request_key, epoch, 4)
            .is_err());
        assert!(s.agent_identity_adoption().unwrap().is_none());
        assert!(s.agent_identity_applied_pair().unwrap().is_none());
        assert!(s.agent_identity_import_enrollment().unwrap().is_some());
        snap.generation = 7;
        s.adopt_never_served_agent_identity_snapshot(&snap, &intent.request_key, epoch, 5)
            .unwrap();
        let adopted = s.agent_identity_adoption().unwrap().unwrap();
        assert_eq!(adopted.incarnation, snap.incarnation);
        assert_eq!(adopted.generation, 7);
        assert_eq!(s.agent_identity_applied_pair().unwrap(), Some(adopted));
        assert_eq!(
            s.agent_identity_cutover_state().unwrap(),
            Some(CutoverState::ReplicaReady)
        );
        assert!(s.agent_identity_import_enrollment().unwrap().is_none());
        let completed: bool = s.with_conn(|c| c.query_row("SELECT completed_at_ms IS NOT NULL FROM agent_identity_relay WHERE request_key=?1", [&intent.request_key], |r| r.get(0))).unwrap();
        assert!(completed);
        assert!(s
            .adopt_never_served_agent_identity_snapshot(&snap, &intent.request_key, epoch, 6)
            .is_err());
        assert!(s.prepare_agent_identity_zero_import(7).unwrap().is_none());
        assert!(path.exists());
        s.cleanup_adopted_agent_identity_zero_import().unwrap();
        assert!(!path.exists());
        s.cleanup_adopted_agent_identity_zero_import().unwrap();
        let eligible: bool = s
            .with_conn(|c| {
                c.query_row(
                    "SELECT zero_import_eligible FROM agent_identity_cutover",
                    [],
                    |r| r.get(0),
                )
            })
            .unwrap();
        assert!(!eligible);
    }

    #[test]
    fn never_served_adoption_refuses_prior_identity_even_when_replica_is_empty() {
        let (_dir, s) = store();
        let intent = s.prepare_agent_identity_zero_import(2).unwrap().unwrap();
        s.record_agent_identity_relay_outcome(
            &intent.request_key,
            "refusal",
            &json!({"code":"import_already_done"}),
            None,
            None,
            3,
        )
        .unwrap();
        let epoch = s
            .begin_agent_identity_sync("served-empty-snapshot")
            .unwrap();
        let snap = snapshot(vec![], vec![]);
        s.replace_agent_identity_snapshot(&snap, epoch, 4).unwrap();
        // Ordinary snapshot replacement leaves zero_import_eligible unchanged;
        // read_revision must still prevent adoption of that already-used store.
        s.with_conn(|c| {
            c.execute(
                "UPDATE agent_identity_cutover SET state='awaiting_import'",
                [],
            )
            .map(|_| ())
        })
        .unwrap();
        assert!(s
            .adopt_never_served_agent_identity_snapshot(&snap, &intent.request_key, epoch, 5)
            .unwrap_err()
            .message()
            .contains("zero_import_ineligible"));
        assert!(s.agent_identity_adoption().unwrap().is_none());
        assert!(s.agent_identity_import_enrollment().unwrap().is_some());
    }

    #[test]
    fn late_unknown_import_reply_cannot_erase_the_recorded_success() {
        let (_dir, s) = store();
        let intent = RelayIntent {
            request_key: "receipt-key".into(),
            key_origin: "caller".into(),
            op: "agent.import".into(),
            body: json!({"snapshot_path":"closed-copy","request_key":"receipt-key"}),
            outcome_kind: None,
            outcome: None,
            pair: None,
            agent_id: None,
        };
        assert!(s
            .enroll_agent_identity_import(&intent, "closed-copy", "sha256:pinned", "operator", 2)
            .unwrap());
        let receipt = json!({"agents_imported":0,"claims_imported":0,"incarnation":"0123456789abcdef","generation":1});
        s.record_agent_identity_relay_outcome(
            "receipt-key",
            "success",
            &receipt,
            Some(&AppliedPair {
                incarnation: "0123456789abcdef".into(),
                generation: 1,
            }),
            None,
            3,
        )
        .unwrap();
        s.record_agent_identity_relay_outcome(
            "receipt-key",
            "unknown",
            &Value::Null,
            None,
            None,
            4,
        )
        .unwrap();
        let saved = s
            .agent_identity_relay_intent("receipt-key")
            .unwrap()
            .unwrap();
        assert_eq!(saved.outcome_kind.as_deref(), Some("success"));
        assert_eq!(saved.outcome.unwrap(), receipt);
        let enrolled = s.agent_identity_import_enrollment().unwrap().unwrap();
        assert_eq!(enrolled["outcome_kind"], "success");
        assert_eq!(enrolled["outcome"], receipt);
        assert_eq!(
            s.agent_identity_cutover_state().unwrap(),
            Some(CutoverState::ImportCommitted)
        );
    }

    #[test]
    fn epoch_zero_flip_cas_loser_is_durable_failed_and_winner_has_one_scope() {
        for competing_bind in [false, true] {
            let (_dir, s) = store();
            activate(
                &s,
                &snapshot(vec![agent("agent_00000001", "Dormant")], vec![]),
            );
            let flip = crate::agent_registry::NewResidenceFlip {
                agent_id: "agent_00000001".into(),
                flip_id: "flip-test".into(),
                canonical_input_hash: "a".repeat(64),
                expected_residence_epoch: 0,
                expected_machine_id: None,
                expected_harness: None,
                destination: residence("flip-session"),
                mode: "forced".into(),
                started_at_ms: 40,
            };
            s.begin_residence_flip(&flip).unwrap();
            s.advance_residence_flip(
                &flip.agent_id,
                &flip.flip_id,
                "prepared",
                "source_revoked",
                41,
            )
            .unwrap();
            if competing_bind {
                assert!(s
                    .bind_agent_first_residence(
                        &flip.agent_id,
                        &residence("claim-session"),
                        None,
                        42
                    )
                    .unwrap());
            }
            let result = s.mint_flip_destination(&flip.agent_id, &flip.flip_id, 43);
            if competing_bind {
                assert!(matches!(
                    result,
                    Err(crate::agent_registry::AgentRegistryError::ResidenceChanged)
                ));
                let row = s
                    .get_residence_flip(&flip.agent_id, &flip.flip_id)
                    .unwrap()
                    .unwrap();
                assert_eq!(row.phase, "failed");
                assert_eq!(row.terminal_status.as_deref(), Some("residence_changed"));
                assert_eq!(
                    s.get_agent_row(&flip.agent_id)
                        .unwrap()
                        .unwrap()
                        .residence
                        .unwrap()
                        .address_json,
                    residence("claim-session").address_json
                );
            } else {
                assert_eq!(result.unwrap().residence.unwrap().epoch, 1);
            }
            assert_eq!(s.list_live_session_scopes().unwrap().len(), 1);
            assert_eq!(
                s.get_agent_row(&flip.agent_id).unwrap().unwrap().generation,
                51
            );
        }
    }

    #[test]
    fn wire_agent_records_require_nullable_keys_and_ignore_additive_members() {
        let row = serde_json::to_value(agent("agent_00000001", "Closed")).unwrap();
        for key in [
            "project_id",
            "workspace_id",
            "avatar",
            "github_identity",
            "merged_into",
            "supervisor_agent_id",
            "request_key",
            "terminal_at_ms",
        ] {
            let mut missing = row.clone();
            missing.as_object_mut().unwrap().remove(key);
            assert!(
                serde_json::from_value::<IdentityAgent>(missing).is_err(),
                "missing {key}"
            );
        }
        let expected = EncodedAgent::new(&serde_json::from_value(row.clone()).unwrap()).row;
        let mut extra = row;
        prefrontal_test_support::add_unknown_members(&mut extra);
        let decoded: IdentityAgent = serde_json::from_value(extra).unwrap();
        assert_eq!(EncodedAgent::new(&decoded).row, expected);
        let mut c = serde_json::to_value(claim(1, "agent_00000001", "Closed", None)).unwrap();
        c.as_object_mut().unwrap().remove("released_at_ms");
        assert!(serde_json::from_value::<IdentityClaim>(c).is_err());
    }

    #[test]
    fn activation_resolves_null_worker_parent_without_reconciling_before_active() {
        use prefrontal_core::manager::store::ManagerTaskStore;
        use prefrontal_core::manager::task_record::RecordTaskInput;
        let (_dir, s) = store();
        // The worker starts before any agent lives at its parent session, so
        // its scope records no parent.
        s.record_task(
            &RecordTaskInput {
                background_task_id: "worker".into(),
                parent_session_id: Some("head-session".into()),
                task_state: Some("pending".into()),
                status_snapshot: "pending".into(),
                substrate: Some("opencode".into()),
                ..Default::default()
            },
            2,
        )
        .unwrap();
        let version = s.get_task("worker").unwrap().unwrap().row_version;
        s.set_task_session("worker", "worker-session", version, 3)
            .unwrap();
        assert!(s
            .session_scope_for_task("worker")
            .unwrap()
            .unwrap()
            .parent
            .is_none());

        // The head then appears at that session. Before the replica is active
        // the reconcile pass leaves every scope alone, including the worker's
        // missing parent.
        s.with_board_write_for_test(|c|c.execute("INSERT INTO agent(agent_id,name,tag,role,project_id,residence_machine_id,residence_harness,residence_address_json,residence_epoch,residence_state,created_at_ms,updated_at_ms) VALUES('agent_00000001','Head','tag','head','project','machine-test','opencode',?1,5,'live',1,1)",[residence("head-session").address_json]).map(|_|())).unwrap();
        s.register_head_session_scope("agent_00000001", 4).unwrap();
        let before = s
            .session_scope_for_agent("agent_00000001")
            .unwrap()
            .unwrap();
        assert_eq!(s.reconcile_session_scopes(5, 100).unwrap(), 0);
        assert_eq!(
            s.session_scope_for_agent("agent_00000001")
                .unwrap()
                .unwrap(),
            before
        );
        assert!(s
            .session_scope_for_task("worker")
            .unwrap()
            .unwrap()
            .parent
            .is_none());

        // Activation resolves the parent in its own commit.
        let mut head = agent("agent_00000001", "Head");
        head.role = AgentRole::Head;
        head.project_id = Some("project".into());
        let epoch = s.begin_agent_identity_sync("activate").unwrap();
        s.replace_agent_identity_snapshot(&snapshot(vec![head], vec![]), epoch, 7)
            .unwrap();
        assert_eq!(s.reconcile_session_scopes(8, 100).unwrap(), 0);
        s.activate_agent_identity_replica(9).unwrap();
        assert_eq!(
            s.session_scope_for_task("worker")
                .unwrap()
                .unwrap()
                .parent
                .as_ref()
                .map(|p| p.scope_ref.as_str()),
            Some(before.scope_ref.as_str())
        );
        assert_eq!(
            s.session_scope_for_agent("agent_00000001")
                .unwrap()
                .unwrap()
                .scope_epoch,
            before.scope_epoch
        );
    }

    #[test]
    fn terminal_runtime_and_residence_writers_keep_the_sql_liveness_fence() {
        use crate::agent_registry::AgentRegistryError;
        let (_dir, s) = store();
        s.with_board_write_for_test(|c|c.execute("INSERT INTO agent(agent_id, name, tag, role, persona_ref, created_at_ms, updated_at_ms, residence_machine_id, residence_harness, residence_address_json, residence_epoch, residence_state, terminal_reason, terminal_at_ms) VALUES('agent_00000001','Retired','tag','assistant','persona://keep',1,21,'machine-test','opencode',?1,9,'migrating','deleted',30)",[residence("retired-session").address_json]).map(|_|())).unwrap();

        let mut retired = agent("agent_00000001", "Retired");
        retired.status = "retired".into();
        retired.terminal_at_ms = Some(30);
        activate(&s, &snapshot(vec![retired], vec![]));
        assert!(matches!(
            s.set_agent_persona_ref("agent_00000001", Some("persona://wrong"), 40),
            Err(AgentRegistryError::Gone { .. })
        ));
        // Exercise the SQL liveness fences separately from the API refusals.
        s.with_conn(|c| {
            assert_eq!(write_persona_ref(c, "agent_00000001", None, 41)?, 0);
            assert_eq!(
                write_residence(c, "agent_00000001", &residence("changed"), 43)?,
                0
            );
            assert_eq!(write_residence_state(c, "agent_00000001", "live", 44)?, 0);
            assert_eq!(resume_failed_residence(c, "agent_00000001", 45)?, 0);
            assert_eq!(
                c.query_row(
                    "SELECT persona_ref,updated_at_ms FROM agent_runtime",
                    [],
                    |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?))
                )?,
                ("persona://keep".into(), 21)
            );
            assert_eq!(
                c.query_row(
                    "SELECT residence_epoch,residence_state,updated_at_ms FROM agent_residence",
                    [],
                    |r| Ok((
                        r.get::<_, Option<i64>>(0)?,
                        r.get::<_, Option<String>>(1)?,
                        r.get::<_, i64>(2)?
                    ))
                )?,
                (None, None, 32)
            );
            Ok(())
        })
        .unwrap();
        // Nor may INSERT OR IGNORE create a runtime row for a terminal import.
        s.with_board_write_for_test(|c| {
            c.execute("DELETE FROM agent_runtime", [])?;
            ensure_runtime(c, "agent_00000001", 46)?;
            assert_eq!(write_persona_ref(c, "agent_00000001", None, 47)?, 0);
            assert_eq!(
                c.query_row("SELECT count(*) FROM agent_runtime", [], |r| r
                    .get::<_, i64>(0))?,
                0
            );
            Ok(())
        })
        .unwrap();
        assert_eq!(
            s.get_agent_row("agent_00000001")
                .unwrap()
                .unwrap()
                .generation,
            51
        );
    }

    /// Enumerate the actual static SQL reader literals, not copied approximations.
    /// Only test code reads Rust literals; no production SQL is rewritten. The
    /// generated-query readers below execute their normal builders as well.
    fn reader_literals(source: &str) -> Vec<String> {
        let source = source.split("\n#[cfg(test)]\nmod ").next().unwrap();
        let mut chars = source.char_indices().peekable();
        let mut result = Vec::new();
        while let Some((at, ch)) = chars.next() {
            if ch != '"' {
                continue;
            }
            let prefix = &source[..at];
            let hashes = prefix.chars().rev().take_while(|c| *c == '#').count();
            let raw = prefix[..prefix.len() - hashes].ends_with('r');
            let mut text = String::new();
            while let Some((end, ch)) = chars.next() {
                if ch == '"' && (!raw || source[end + 1..].starts_with(&"#".repeat(hashes))) {
                    break;
                }
                if ch == '\\' && !raw {
                    let Some((_, escaped)) = chars.next() else {
                        panic!("unterminated Rust literal");
                    };
                    match escaped {
                        'n' => text.push('\n'),
                        'r' => text.push('\r'),
                        't' => text.push('\t'),
                        '\n' => {
                            while chars.peek().is_some_and(|(_, c)| c.is_whitespace()) {
                                chars.next();
                            }
                        }
                        other => text.push(other),
                    }
                } else {
                    text.push(ch);
                }
            }
            result.push(text);
        }
        result
    }

    #[test]
    fn workspace_readers_follow_project_placement_not_the_stored_field() {
        use crate::agent_registry::AgentListFilter;
        use crate::persona_ledger::PersonaLedgerScope;
        // Heads store their own project id as workspace_id, as most live heads
        // do. Only the placement copy says which workspace the project is in.
        let head = |id: &str, name: &str, project: &str| {
            let mut row = agent(id, name);
            row.role = AgentRole::Head;
            row.project_id = Some(project.into());
            row.workspace_id = Some(project.into());
            row
        };
        let mut workspace_head = agent("agent_00000004", "Lead");
        workspace_head.role = AgentRole::WorkspaceHead;
        workspace_head.workspace_id = Some("ws-real".into());
        let (_dir, s) = store();
        activate(
            &s,
            &snapshot(
                vec![
                    head("agent_00000001", "Placed", "p-placed"),
                    head("agent_00000002", "Unplaced", "p-unplaced"),
                    head("agent_00000003", "Unlisted", "p-unlisted"),
                    workspace_head,
                ],
                vec![
                    claim(1, "agent_00000001", "Placed", None),
                    claim(2, "agent_00000002", "Unplaced", None),
                    claim(3, "agent_00000003", "Unlisted", None),
                    claim(4, "agent_00000004", "Lead", None),
                ],
            ),
        );
        s.replace_agent_placement(&PlacementSnapshot {
            watermark: "1".into(),
            last_success_ms: 1,
            lag_ms: 0,
            projects: vec![
                Placement {
                    rootless: false,
                    project_id: "p-placed".into(),
                    workspace_id: Some("ws-real".into()),
                    roots: vec!["/placed".into()],
                },
                Placement {
                    rootless: false,
                    project_id: "p-unplaced".into(),
                    workspace_id: None,
                    roots: vec!["/unplaced".into()],
                },
            ],
        })
        .unwrap();

        let placed = |id: &str| {
            let row = s.get_agent_row(id).unwrap().unwrap();
            s.agent_placement_workspace(&row).unwrap()
        };
        assert_eq!(placed("agent_00000001").as_deref(), Some("ws-real"));
        assert_eq!(
            placed("agent_00000002"),
            None,
            "an unplaced project has no workspace"
        );
        assert_eq!(
            placed("agent_00000003"),
            None,
            "a project the copy lacks has no workspace"
        );
        assert_eq!(
            placed("agent_00000004").as_deref(),
            Some("ws-real"),
            "a workspace head keeps the workspace it heads"
        );

        let listed = |workspace: &str| {
            s.list_agents(&AgentListFilter {
                limit: 20,
                role: None,
                project_id: None,
                workspace_id: Some(workspace.into()),
                include_gone: false,
                after_agent_id: None,
            })
            .unwrap()
            .rows
            .into_iter()
            .map(|row| row.agent_id)
            .collect::<Vec<_>>()
        };
        assert_eq!(listed("ws-real"), ["agent_00000001", "agent_00000004"]);
        assert!(
            listed("p-placed").is_empty(),
            "the stored project id is not a workspace"
        );

        let targets = s
            .expand_persona_targets(&PersonaLedgerScope::Workspace("ws-real".into()))
            .unwrap()
            .into_iter()
            .map(|target| (target.agent_id.unwrap(), target.workspace_id))
            .collect::<Vec<_>>();
        assert_eq!(
            targets,
            [
                ("agent_00000001".to_owned(), Some("ws-real".to_owned())),
                ("agent_00000004".to_owned(), Some("ws-real".to_owned())),
            ]
        );
        assert_eq!(
            s.persona_route_scope("agent_00000001").unwrap(),
            Some((Some("p-placed".into()), Some("ws-real".into())))
        );
    }

    #[test]
    fn every_legacy_agent_reader_sql_runs_after_cut_without_name_rewriting() {
        use crate::agent_registry::{AgentListFilter, ResolveSessionAgent};
        use crate::persona_ledger::PersonaLedgerScope;
        use crate::session_scope::ScopeHarness;
        use prefrontal_core::rooms::store::RoomStore;
        use prefrontal_core::rooms::types::RoomIdentity;
        let (_dir, s) = store();
        let mut head = agent("agent_00000001", "Head");
        head.role = AgentRole::Head;
        head.project_id = Some("project".into());
        activate(
            &s,
            &snapshot(vec![head], vec![claim(1, "agent_00000001", "Head", None)]),
        );
        s.bind_agent_first_residence(
            "agent_00000001",
            &residence("reader-session"),
            Some("persona://keep"),
            31,
        )
        .unwrap();
        s.with_board_write_for_test(|c|c.execute("INSERT INTO primary_session_evidence(session_id,directory,last_activity_ms,origin_dir,project_id,project_id_provisional,project_id_provisional_since) VALUES('reader-session','/fixture/project',31,'/fixture/project','project',0,NULL)",[]).map(|_|())).unwrap();

        // These readers build SQL from constants/predicates and formatted legs.
        assert_eq!(
            s.list_agents(&AgentListFilter {
                limit: 20,
                role: None,
                project_id: None,
                workspace_id: None,
                include_gone: false,
                after_agent_id: None,
            })
            .unwrap()
            .rows
            .len(),
            1
        );
        assert_eq!(
            s.resolve_live_agent_id_by_session_id("reader-session")
                .unwrap(),
            ResolveSessionAgent::Live("agent_00000001".into())
        );
        assert_eq!(
            s.find_live_agent_id_by_residence_session("opencode", "reader-session")
                .unwrap()
                .as_deref(),
            Some("agent_00000001")
        );
        assert!(s
            .session_scope_for_host_session(ScopeHarness::OpenCode, "reader-session")
            .unwrap()
            .is_some());
        s.reconcile_session_scopes(32, 100).unwrap();
        for scope in [
            PersonaLedgerScope::Agent("agent_00000001".into()),
            PersonaLedgerScope::Project("project".into()),
            PersonaLedgerScope::Workspace("workspace".into()),
            PersonaLedgerScope::Global,
        ] {
            s.expand_persona_targets(&scope).unwrap();
        }
        // Readers whose workspace comes from the project's placement build
        // their SQL at run time, so run them here against the cut views too.
        s.persona_route_scope("agent_00000001").unwrap();
        s.list_agents(&AgentListFilter {
            limit: 20,
            role: None,
            project_id: None,
            workspace_id: Some("workspace".into()),
            include_gone: false,
            after_agent_id: None,
        })
        .unwrap();
        s.list_rooms_for_member_kind(
            &RoomIdentity {
                harness: "opencode".into(),
                session_id: "reader-session".into(),
            },
            None,
        )
        .unwrap();
        s.list_rooms_for_user(None).unwrap();
        s.peer_directory_for_session("reader-session").unwrap();
        s.latest_project_identity_for_origin("/fixture/project")
            .unwrap();
        assert_eq!(s.bus_health_at(32).unwrap().invalid_live_agents, 0);
        // Includes the formerly out-of-fence bus-peer/action readers. All bind
        // slots are set to NULL and each statement is stepped to completion.
        let sources = [
            ("agent_registry.rs", include_str!("agent_registry.rs")),
            ("agent_claims.rs", include_str!("agent_claims.rs")),
            (
                "agent_identity_replica.rs",
                include_str!("agent_identity_replica.rs"),
            ),
            ("bus_outbox.rs", include_str!("bus_outbox.rs")),
            ("bus_peer.rs", include_str!("bus_peer.rs")),
            ("effects.rs", include_str!("effects.rs")),
            ("flow_install.rs", include_str!("flow_install.rs")),
            ("flow_scope.rs", include_str!("flow_scope.rs")),
            ("peer_messages.rs", include_str!("peer_messages.rs")),
            ("persona_ledger.rs", include_str!("persona_ledger.rs")),
            ("rooms.rs", include_str!("rooms.rs")),
            ("session_scope.rs", include_str!("session_scope.rs")),
            ("wake_delivery.rs", include_str!("wake_delivery.rs")),
        ];
        s.with_conn(|c| {
            let mut count=0;
            for (file,source) in sources {
                // A statement that `concat!` joins isn't whole in any one literal; the joined
                // text of the registry's is checked instead.
                let joined=(file=="agent_registry.rs").then(||crate::agent_registry::EXPIRED_DELIVERIES_SQL.to_owned());
                for sql in reader_literals(source).into_iter().filter(|sql|!sql.trim_end().ends_with(" NOT")).chain(joined) {
                    let words:Vec<_>=sql.split_whitespace().collect();
                    if !sql.trim_start().starts_with("SELECT ") || !words.windows(2).any(|w|matches!(w[0],"FROM"|"JOIN") && matches!(w[1].trim_matches(['(',')',';',',']),"agent"|"agent_name_claim")) { continue; }
                    if sql.contains('{') {
                        assert!(matches!(file,"rooms.rs"|"persona_ledger.rs"|"session_scope.rs"|"peer_messages.rs"|"wake_delivery.rs"),"uncovered generated reader {file}: {sql}");
                        continue;
                    }
                    let mut stmt=c.prepare(&sql).unwrap_or_else(|e|panic!("{file}: {e}: {sql}"));
                    for i in 1..=stmt.parameter_count() { stmt.raw_bind_parameter(i,rusqlite::types::Null)?; }
                    let mut rows=stmt.raw_query();
                    while rows.next().unwrap_or_else(|e|panic!("{file}: {e}: {sql}")).is_some() {}
                    count+=1;
                }
            }
            assert!(count>=30,"reader sweep became vacuous: {count}");
            eprintln!("legacy reader sweep: {count} static SELECTs and all four generated-reader families executed");
            Ok(())
        }).unwrap();
    }
}
