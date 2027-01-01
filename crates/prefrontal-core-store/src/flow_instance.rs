//! Durable remote intent. A generation is consumed when its marker commits,
//! not when basal replies; recovery must resend that exact marker.
use rusqlite::{params, Connection, OptionalExtension, Row};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::flow_package::{refusal, validate_package_id};
use crate::flow_scope::FlowScopeRow;
use crate::{AlfonsoCoreStore, CoreStoreError};

#[cfg(test)]
mod list_tests;

/// Basal rejects a bare ensure for template packages; this refusal is terminal
/// for persona reconciliation rather than a transient instance error.
pub const PACKAGE_HAS_PARAMS: &str = "package_has_params";

/// Framing and vectors are specified in test-vectors/flow-packages-v1/packages.md.
pub fn instance_flow_id(package: &str, agent_id: &str) -> String {
    let mut hash = blake3::Hasher::new();
    hash.update(b"basal-instance-id-v1\0");
    for bytes in [package.as_bytes(), agent_id.as_bytes()] {
        hash.update(&(bytes.len() as u64).to_le_bytes());
        hash.update(bytes);
    }
    format!("{package}_{}", &hash.finalize().to_hex()[..16])
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum InstanceOp {
    Ensure { version: i64 },
    Remove,
}

impl InstanceOp {
    fn fields(self) -> (&'static str, Option<i64>) {
        match self {
            Self::Ensure { version } => ("ensure", Some(version)),
            Self::Remove => ("remove", None),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InstanceMarker {
    pub flow_id: String,
    pub package: String,
    pub agent_id: String,
    pub generation: i64,
    pub operation: InstanceOp,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FlowInstanceRow {
    pub flow_id: String,
    pub package: String,
    pub agent_id: String,
    pub declared_version: Option<i64>,
    pub confirmed_version: Option<i64>,
    pub pin_version: Option<i64>,
    pub disabled: bool,
    pub recorded_conflict: Option<String>,
    /// This computer's call counter for the instance. Automations only orders
    /// calls by it. An agent move does not carry it, so the first call after a
    /// move can meet the number the source computer used: a lower number comes
    /// back `generation_stale` with Automations' current number, and an equal
    /// one with a different op comes back `generation_conflict`. Both recover
    /// with one extra call. That costs less than carrying the counter in the
    /// move archive.
    pub generation: i64,
    pub marker: Option<InstanceMarker>,
    pub admitted_versions: Vec<i64>,
    pub removed_at_ms: Option<i64>,
    pub last_error: Option<String>,
    pub updated_at_ms: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InstanceOverride {
    Clear,
    Disabled,
}

/// Whether turning this per-agent instance off would be accepted right now.
///
/// `set_flow_instance_override` accepts `InstanceOverride::Disabled` exactly
/// when a per-agent instance row exists for the override's flow id. Disabling
/// an already-disabled row is accepted as a no-op rewrite of the same values.
/// `persona.flows.list` reports this as `can_turn_off` so desktop offers
/// "Turn off" only where the override would succeed.
pub fn can_apply_disable(row: Option<&FlowInstanceRow>) -> bool {
    row.is_some()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InstanceReply {
    Applied,
    GenerationStale {
        current: i64,
    },
    DefinitiveRefusal {
        reason: String,
    },
    GenerationConflict,
    /// An uncertain transport outcome does not converge the marker.
    TransportError {
        reason: String,
    },
    /// Basal refused because another computer or an archive holds the agent.
    /// The marker stays for when the agent is held here again, and no error
    /// is recorded: the instance has not failed.
    AgentAway,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplyDisposition {
    Discarded,
    Converged,
    Superseded,
    Refused,
    Parked,
    Outstanding,
    /// Automations answered `generation_conflict`, and the row now holds the
    /// same intent at this higher generation. The caller sends it right away.
    Resend {
        generation: i64,
    },
}

const INSTANCE_COLUMNS: &str = "i.flow_id,i.package,i.agent_id,i.declared_version,i.confirmed_version,i.pin_version,i.disabled,i.recorded_conflict,i.generation,i.marker_op,i.marker_version,i.marker_generation,i.removed_at_ms,i.last_error,i.updated_at_ms";

fn list_instances_sql(by_agent: bool) -> String {
    let filter = if by_agent { "WHERE i.agent_id=?1" } else { "" };
    format!(
        "SELECT {INSTANCE_COLUMNS}, v.version FROM flow_instance i
        LEFT JOIN flow_instance_admitted_version v ON v.flow_id=i.flow_id
        {filter} ORDER BY i.package,i.agent_id,v.version"
    )
}

fn read_row(r: &Row<'_>) -> rusqlite::Result<FlowInstanceRow> {
    let flow_id: String = r.get(0)?;
    let package: String = r.get(1)?;
    let agent_id: String = r.get(2)?;
    let marker = match r.get::<_, Option<String>>(9)?.as_deref() {
        Some("ensure") => Some(InstanceMarker {
            flow_id: flow_id.clone(),
            package: package.clone(),
            agent_id: agent_id.clone(),
            generation: r.get(11)?,
            operation: InstanceOp::Ensure {
                version: r.get(10)?,
            },
        }),
        Some("remove") => Some(InstanceMarker {
            flow_id: flow_id.clone(),
            package: package.clone(),
            agent_id: agent_id.clone(),
            generation: r.get(11)?,
            operation: InstanceOp::Remove,
        }),
        None => None,
        _ => return Err(rusqlite::Error::InvalidQuery),
    };
    Ok(FlowInstanceRow {
        flow_id,
        package,
        agent_id,
        declared_version: r.get(3)?,
        confirmed_version: r.get(4)?,
        pin_version: r.get(5)?,
        disabled: r.get(6)?,
        recorded_conflict: r.get(7)?,
        generation: r.get(8)?,
        marker,
        admitted_versions: Vec::new(),
        removed_at_ms: r.get(12)?,
        last_error: r.get(13)?,
        updated_at_ms: r.get(14)?,
    })
}

pub fn lookup_in_connection(
    conn: &Connection,
    flow_id: &str,
) -> rusqlite::Result<Option<FlowInstanceRow>> {
    let mut row = conn
        .query_row(
            &format!("SELECT {INSTANCE_COLUMNS} FROM flow_instance i WHERE i.flow_id=?1"),
            [flow_id],
            read_row,
        )
        .optional()?;
    if let Some(row) = &mut row {
        let mut stmt = conn.prepare(
            "SELECT version FROM flow_instance_admitted_version WHERE flow_id=?1 ORDER BY version",
        )?;
        row.admitted_versions = stmt
            .query_map([flow_id], |r| r.get(0))?
            .collect::<rusqlite::Result<_>>()?;
    }
    Ok(row)
}

/// None means no persona activation exists yet; Some(None) means the committed
/// persona does not declare this package. Keep those cases distinct so delayed
/// source resolution cannot restore a declaration withdrawn by an activation.
fn committed_declaration_in_connection(
    conn: &Connection,
    agent_id: &str,
    package: &str,
) -> rusqlite::Result<Option<Option<i64>>> {
    if crate::catalog_reconcile::is_replaced_swe_head_builtin_flow(package)
        && crate::catalog_reconcile::was_swe_head_rollout(conn, agent_id)?
    {
        return Ok(Some(None));
    }
    let declaration: Option<Option<i64>> = conn
        .query_row(
            "SELECT (SELECT json_extract(f.value, '$.version')
                   FROM json_each(r.payload_json, '$.manifest.flows') f
                  WHERE json_extract(f.value, '$.package') = ?2)
           FROM persona_active_revision a
           JOIN persona_source_revision r USING(source_revision_hash)
          WHERE a.target = ?1",
            params![format!("agent:{agent_id}"), package],
            |r| r.get(0),
        )
        .optional()?;
    if let Some(Some(version)) = declaration {
        if crate::flow_package::lookup_in_connection(conn, package, version)?
            .is_some_and(|row| row.is_template())
        {
            return Ok(Some(None));
        }
    }
    Ok(declaration)
}

/// Synchronize existing authority rows in the persona pointer transaction. Do
/// not change confirmed state, removal timestamps or outstanding markers: those
/// describe Basal work still owed, not whether the persona authorizes a run.
pub(crate) fn sync_persona_declarations_in_connection(
    conn: &Connection,
    agent_id: &str,
    now: i64,
) -> rusqlite::Result<()> {
    sync_declarations_in_connection(conn, agent_id, now, |_| true)
}

pub(crate) fn sync_swe_head_builtin_declarations_in_connection(
    conn: &Connection,
    agent_id: &str,
    now: i64,
) -> rusqlite::Result<()> {
    sync_declarations_in_connection(
        conn,
        agent_id,
        now,
        crate::catalog_reconcile::is_replaced_swe_head_builtin_flow,
    )
}

fn sync_declarations_in_connection(
    conn: &Connection,
    agent_id: &str,
    now: i64,
    includes: impl Fn(&str) -> bool,
) -> rusqlite::Result<()> {
    let rows = {
        let mut stmt = conn.prepare(
            "SELECT flow_id, package, declared_version FROM flow_instance WHERE agent_id=?1",
        )?;
        let rows = stmt
            .query_map([agent_id], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, Option<i64>>(2)?,
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        rows
    };
    if rows.is_empty() {
        return Ok(());
    }
    let catalog_pairs = crate::catalog_flow::catalog_pairs(conn, Some(agent_id))?;
    for (id, package, old_version) in rows {
        if !includes(&package) || catalog_pairs.contains(&package) {
            continue;
        }
        let version = committed_declaration_in_connection(conn, agent_id, &package)?
            .ok_or(rusqlite::Error::InvalidQuery)?;
        if version == old_version {
            continue;
        }
        conn.execute(
            "UPDATE flow_instance SET declared_version=?2,updated_at_ms=?3 WHERE flow_id=?1",
            params![id, version, now],
        )?;
        if version.is_none() {
            // Full removal ends even admitted runs. Version upgrades, in
            // contrast, retain the admitted set so they require no drain.
            conn.execute(
                "DELETE FROM flow_instance_admitted_version WHERE flow_id=?1",
                [&id],
            )?;
        }
        refresh_scope_in_connection(conn, &id, now)?;
    }
    Ok(())
}

pub(crate) fn approved_targets(
    conn: &Connection,
    flow_id: &str,
    extra_version: Option<i64>,
) -> rusqlite::Result<Vec<String>> {
    let mut targets = Vec::new();
    let mut stmt = conn.prepare("SELECT p.manifest_json FROM flow_package p JOIN flow_instance i ON i.package=p.package WHERE i.flow_id=?1 AND p.approval_state='approved' AND (p.version=?2 OR EXISTS(SELECT 1 FROM flow_instance_admitted_version v WHERE v.flow_id=i.flow_id AND v.package=p.package AND v.version=p.version))")?;
    for manifest in stmt.query_map(params![flow_id, extra_version], |r| r.get::<_, String>(0))? {
        let manifest: Value =
            serde_json::from_str(&manifest?).map_err(|_| rusqlite::Error::InvalidQuery)?;
        targets.extend(
            crate::flow_scope::instance_target_modules(&manifest, &Value::Null)
                .map_err(|e| refusal(e.code))?,
        );
    }
    targets.sort();
    targets.dedup();
    Ok(targets)
}

fn approved_scope_version(
    conn: &Connection,
    row: &FlowInstanceRow,
    version: i64,
) -> rusqlite::Result<bool> {
    use crate::flow_package::{lookup_in_connection, PackageApprovalState};

    let pinned = row
        .pin_version
        .map(|v| lookup_in_connection(conn, &row.package, v))
        .transpose()?
        .flatten()
        .filter(|p| p.approval_state == PackageApprovalState::Approved);
    let effective_version = pinned.as_ref().map(|p| p.version).or(row.declared_version);
    let effective = match pinned {
        Some(p) => Some(p),
        None => effective_version
            .map(|v| lookup_in_connection(conn, &row.package, v))
            .transpose()?
            .flatten(),
    };
    let confirmed = row
        .confirmed_version
        .map(|v| lookup_in_connection(conn, &row.package, v))
        .transpose()?
        .flatten();
    // Keep an approved confirmed version while an upgrade is pending.
    let target_not_removed = effective.as_ref().is_some_and(|p| {
        p.approval_state == PackageApprovalState::Approved && !p.needs_registration
    }) || confirmed
        .as_ref()
        .is_some_and(|p| p.approval_state == PackageApprovalState::Approved)
        || (row.confirmed_version.is_none()
            && effective.as_ref().is_none_or(|p| {
                p.approval_state == PackageApprovalState::Pending || p.needs_registration
            }));
    Ok(target_not_removed
        && (effective_version == Some(version) || row.admitted_versions.contains(&version)))
}

/// Call inside the approval/removal transaction to narrow authority atomically.
pub fn refresh_scope_in_connection(
    conn: &Connection,
    flow_id: &str,
    now: i64,
) -> rusqlite::Result<()> {
    let row =
        lookup_in_connection(conn, flow_id)?.ok_or_else(|| refusal("flow_instance_unknown"))?;
    let live_agent: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM agent WHERE agent_id=?1 AND terminal_reason IS NULL)",
        [&row.agent_id],
        |r| r.get(0),
    )?;
    let targets = approved_targets(conn, flow_id, None)?;
    if row.removed_at_ms.is_some()
        || row.declared_version.is_none()
        || row.disabled
        || row.recorded_conflict.is_some()
        || !live_agent
        || targets.is_empty()
    {
        // A pending install has never run; only prior authority or explicit removal ends its waits.
        let had_scope: bool = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM flow_scope WHERE flow_id=?1)",
            [flow_id],
            |r| r.get(0),
        )?;
        conn.execute("UPDATE flow_scope SET removed_at_ms=COALESCE(removed_at_ms,?2),flow_scope_targets_json=NULL WHERE flow_id=?1",params![flow_id,now])?;
        if had_scope || row.removed_at_ms.is_some() || row.disabled {
            crate::rooms::flow_wait::end_in_connection(conn, flow_id, now)?;
        }
    } else {
        let mut versions = Vec::new();
        let mut stmt = conn.prepare("SELECT version,code_hash,install_id,manifest_json FROM flow_package WHERE package=?1 AND approval_state='approved'")?;
        for source in stmt.query_map([&row.package], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
            ))
        })? {
            let (version, code_hash, install_id, manifest) = source?;
            if !approved_scope_version(conn, &row, version)? {
                continue;
            }
            let manifest: Value =
                serde_json::from_str(&manifest).map_err(|_| rusqlite::Error::InvalidQuery)?;
            crate::flow_scope::upsert_scope(
                conn,
                &FlowScopeRow {
                    flow_id: flow_id.into(),
                    version,
                    code_hash,
                    install_id,
                    scope_ref: String::new(),
                    scope_epoch: 1,
                    agent_id: Some(row.agent_id.clone()),
                    targets: crate::flow_scope::instance_target_modules(&manifest, &Value::Null)
                        .map_err(|e| refusal(e.code))?,
                },
            )?;
            versions.push(version);
        }
        let mut stmt = conn
            .prepare("SELECT version FROM flow_scope WHERE flow_id=?1 AND removed_at_ms IS NULL")?;
        let live = stmt
            .query_map([flow_id], |r| r.get::<_, i64>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        for version in live {
            if !versions.contains(&version) {
                conn.execute("UPDATE flow_scope SET removed_at_ms=?3,flow_scope_targets_json=NULL WHERE flow_id=?1 AND version=?2",params![flow_id,version,now])?;
            }
        }
        conn.execute("DELETE FROM flow_wait_end WHERE flow_id=?1", [flow_id])?;
    }
    Ok(())
}

fn conflict_resend_generation(conn: &Connection, flow_id: &str) -> rusqlite::Result<Option<i64>> {
    conn.query_row(
        "SELECT conflict_resend_generation FROM flow_instance WHERE flow_id=?1",
        [flow_id],
        |r| r.get(0),
    )
}

/// Move the outstanding marker one generation past `conflicted`, keeping its
/// op and version, and record that generation as the row's one resend.
fn resend_past_conflict(
    conn: &Connection,
    flow_id: &str,
    conflicted: i64,
    now: i64,
) -> rusqlite::Result<i64> {
    let next = conflicted
        .checked_add(1)
        .ok_or_else(|| refusal("flow_instance_generation_exhausted"))?;
    conn.execute(
        "UPDATE flow_instance SET generation=?2,marker_generation=?2,conflict_resend_generation=?2,
            last_error=NULL,updated_at_ms=?3 WHERE flow_id=?1 AND marker_op IS NOT NULL",
        params![flow_id, next, now],
    )?;
    Ok(next)
}

impl AlfonsoCoreStore {
    /// Pending references can exist without a registered version. New rows start
    /// absent; only an approved ensure marker admits a version and opens a scope.
    /// A supplied conflict is durable until the caller explicitly clears it after
    /// matching the registered bytes or activating a revision without that tier.
    /// Once a persona is activated, its committed declaration wins over the
    /// caller's snapshot, which may predate a concurrent activation.
    pub fn upsert_flow_instance(
        &self,
        package: &str,
        agent_id: &str,
        declared_version: Option<i64>,
        recorded_conflict: Option<&str>,
        now: i64,
    ) -> Result<FlowInstanceRow, CoreStoreError> {
        self.with_conn(|c| {
            validate_package_id(package)?;
            let declared_version = committed_declaration_in_connection(c,agent_id,package)?.unwrap_or(declared_version);
            let id = instance_flow_id(package,agent_id);
            // Authority changes refresh scopes in their own transactions. An
            // unchanged declaration must not rewrite the row or its scope and
            // advance the recovery watermark on every scan.
            if let Some(row) = lookup_in_connection(c, &id)? {
                if row.declared_version == declared_version
                    && row.recorded_conflict.as_deref() == recorded_conflict
                {
                    return Ok(row);
                }
            }
            let tx = crate::board_generations::transaction(c)?;
            tx.execute("INSERT INTO flow_instance(flow_id,package,agent_id,declared_version,recorded_conflict,removed_at_ms,updated_at_ms) VALUES(?1,?2,?3,?4,?5,?6,?6) ON CONFLICT(package,agent_id) DO UPDATE SET declared_version=excluded.declared_version,recorded_conflict=excluded.recorded_conflict,updated_at_ms=excluded.updated_at_ms",params![id,package,agent_id,declared_version,recorded_conflict,now])?;
            refresh_scope_in_connection(&tx,&id,now)?;
            let row = lookup_in_connection(&tx,&id)?.ok_or(rusqlite::Error::InvalidQuery)?;
            tx.commit_at(now)?;
            Ok(row)
        })
    }

    /// Withdraw a template's bare declaration while retaining its generation
    /// floor. A previously confirmed instance still needs a remote remove;
    /// only a definitive bare-ensure refusal can discard outstanding work.
    pub fn retire_template_instance_declaration(
        &self,
        flow_id: &str,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            let row = lookup_in_connection(conn, flow_id)?.ok_or_else(|| refusal("flow_instance_unknown"))?;
            let clear_refusal = row.confirmed_version.is_none() && row.last_error.as_deref() == Some(PACKAGE_HAS_PARAMS);
            if row.declared_version.is_none() && row.recorded_conflict.is_none() && !clear_refusal {
                return Ok(());
            }
            let tx = crate::board_generations::transaction(conn)?;
            tx.execute(
                "UPDATE flow_instance SET declared_version=NULL,recorded_conflict=NULL,updated_at_ms=?2 WHERE flow_id=?1",
                params![flow_id, now],
            )?;
            tx.execute(
                "UPDATE flow_instance SET marker_op=NULL,marker_version=NULL,marker_generation=NULL,last_error=NULL WHERE flow_id=?1 AND confirmed_version IS NULL AND last_error=?2",
                params![flow_id, PACKAGE_HAS_PARAMS],
            )?;
            refresh_scope_in_connection(&tx, flow_id, now)?;
            tx.commit_at(now)?;
            Ok(())
        })
    }

    pub fn flow_instance(&self, flow_id: &str) -> Result<Option<FlowInstanceRow>, CoreStoreError> {
        self.with_read(|c| lookup_in_connection(c, flow_id))
    }

    /// Includes tombstones and markers so recovery cannot miss unconfirmed removes.
    pub fn flow_instances(
        &self,
        agent_id: Option<&str>,
    ) -> Result<Vec<FlowInstanceRow>, CoreStoreError> {
        self.with_read(|conn| {
            let mut stmt = conn.prepare_cached(&list_instances_sql(agent_id.is_some()))?;
            let mut rows = stmt.query(rusqlite::params_from_iter(agent_id))?;
            let mut instances: Vec<FlowInstanceRow> = Vec::new();
            while let Some(row) = rows.next()? {
                let id = row.get_ref(0)?;
                if instances.last().is_none_or(|instance| {
                    id != rusqlite::types::ValueRef::Text(instance.flow_id.as_bytes())
                }) {
                    instances.push(read_row(row)?);
                }
                if let Some(version) = row.get(15)? {
                    instances
                        .last_mut()
                        .expect("instance row is present")
                        .admitted_versions
                        .push(version);
                }
            }
            Ok(instances)
        })
    }

    /// The id, agent, generation and display name of each parked automation.
    pub fn parked_flow_instances(
        &self,
    ) -> Result<Vec<(String, String, i64, String)>, CoreStoreError> {
        self.with_read(|conn| {
            conn.prepare_cached(
                "SELECT flow_id,agent_id,generation FROM flow_instance
                 WHERE last_error='generation_conflict' ORDER BY package,agent_id",
            )?
            .query_map([], |r| {
                let id: String = r.get(0)?;
                let name = crate::inbox::flow_name::flow_name(conn, &id, None)?;
                Ok((id, r.get(1)?, r.get(2)?, name))
            })?
            .collect()
        })
    }

    pub fn set_flow_instance_override(
        &self,
        flow_id: &str,
        value: InstanceOverride,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|c| {
            let tx = crate::board_generations::transaction(c)?;
            let row = lookup_in_connection(&tx,flow_id)?;
            if !can_apply_disable(row.as_ref()) {
                return Err(refusal("flow_instance_unknown"));
            }
            let disabled = value == InstanceOverride::Disabled;
            tx.execute("UPDATE flow_instance SET pin_version=NULL,disabled=?2,updated_at_ms=?3 WHERE flow_id=?1",params![flow_id,disabled,now])?;
            refresh_scope_in_connection(&tx,flow_id,now)?;
            tx.commit_at(now)
        })
    }

    /// An ensure waits for convergence. A remove may supersede an outstanding
    /// ensure and withdraws authority immediately, before any remote call.
    pub fn commit_flow_instance_marker(
        &self,
        flow_id: &str,
        operation: InstanceOp,
        now: i64,
    ) -> Result<InstanceMarker, CoreStoreError> {
        self.commit_flow_instance_marker_with_owner(flow_id, operation, now, false)
    }

    pub fn commit_flow_instance_marker_with_owner(
        &self,
        flow_id: &str,
        operation: InstanceOp,
        now: i64,
        basal_owns_approvals: bool,
    ) -> Result<InstanceMarker, CoreStoreError> {
        self.with_conn(|c| {
            let tx = crate::board_generations::transaction(c)?;
            let row = lookup_in_connection(&tx,flow_id)?.ok_or_else(|| refusal("flow_instance_unknown"))?;
            if row.last_error.as_deref() == Some("generation_conflict") { return Err(refusal("generation_conflict")); }
            if row.marker.as_ref().is_some_and(|m| !matches!((m.operation,operation),(InstanceOp::Ensure {..},InstanceOp::Remove))) { return Err(refusal("flow_instance_marker_outstanding")); }
            let generation = row.generation.checked_add(1).ok_or_else(|| refusal("flow_instance_generation_exhausted"))?;
            let (op,version) = operation.fields();
            if let Some(version) = version {
                let approved: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM flow_package WHERE package=?1 AND version=?2 AND (?3 OR approval_state='approved') AND needs_registration=0)",params![row.package,version,basal_owns_approvals], |r| r.get(0))?;
                if !approved { return Err(refusal("package_version_not_approved_or_registered")); }
                let live: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM agent WHERE agent_id=?1 AND terminal_reason IS NULL)",[&row.agent_id],|r| r.get(0))?;
                if !live || row.declared_version.is_none() || row.disabled || row.recorded_conflict.is_some() { return Err(refusal("flow_instance_target_removed")); }
                if !basal_owns_approvals {
                if let Err(e) = approved_targets(&tx,flow_id,Some(version)) {
                    if matches!(&e,rusqlite::Error::InvalidParameterName(reason) if reason == "flow_scope_too_many_targets") {
                        tx.execute("UPDATE flow_instance SET last_error='flow_scope_too_many_targets',updated_at_ms=?2 WHERE flow_id=?1",params![flow_id,now])?;
                        tx.commit()?;
                    }
                    return Err(e);
                }
                tx.execute("INSERT OR IGNORE INTO flow_instance_admitted_version(flow_id,package,version) VALUES(?1,?2,?3)",params![flow_id,row.package,version])?;
                }
            } else {
                tx.execute("DELETE FROM flow_instance_admitted_version WHERE flow_id=?1",[flow_id])?;
            }
            tx.execute("UPDATE flow_instance SET generation=?2,marker_op=?3,marker_version=?4,marker_generation=?2,removed_at_ms=CASE WHEN ?3='remove' THEN COALESCE(removed_at_ms,?5) ELSE NULL END,last_error=NULL,updated_at_ms=?5 WHERE flow_id=?1",params![flow_id,generation,op,version,now])?;
            if !basal_owns_approvals { refresh_scope_in_connection(&tx,flow_id,now)?; }
            tx.commit_at(now)?;
            Ok(InstanceMarker {flow_id:flow_id.into(),package:row.package,agent_id:row.agent_id,generation,operation})
        })
    }

    /// Returns precisely the durable calls recovery may resend. Parked conflicts
    /// are intentionally excluded; callers can still report them through rows,
    /// and `resend_parked_flow_instance_conflict` gives each its one resend.
    pub fn outstanding_flow_instance_markers(&self) -> Result<Vec<InstanceMarker>, CoreStoreError> {
        self.with_conn(|c| {
            let mut stmt = c.prepare(&format!("SELECT {INSTANCE_COLUMNS} FROM flow_instance i WHERE marker_op IS NOT NULL AND last_error IS NOT 'generation_conflict' ORDER BY package,agent_id"))?;
            let rows = stmt.query_map([],read_row)?.map(|r| r?.marker.ok_or(rusqlite::Error::InvalidQuery)).collect();
            rows
        })
    }

    /// Stale replies never mutate confirmed state, grants, scopes or markers.
    pub fn record_flow_instance_reply(
        &self,
        flow_id: &str,
        generation: i64,
        reply: InstanceReply,
        now: i64,
    ) -> Result<ReplyDisposition, CoreStoreError> {
        self.with_conn(|c| {
            let tx = crate::board_generations::transaction(c)?;
            let row = lookup_in_connection(&tx,flow_id)?.ok_or_else(|| refusal("flow_instance_unknown"))?;
            if generation < row.generation || row.marker.is_none() { return Ok(ReplyDisposition::Discarded); }
            if generation != row.generation { return Err(refusal("flow_instance_reply_generation_mismatch")); }
            if row.last_error.as_deref() == Some("generation_conflict") { return Ok(ReplyDisposition::Parked); }
            let marker = row.marker.ok_or(rusqlite::Error::InvalidQuery)?;
            let disposition = match reply {
                InstanceReply::TransportError {reason} => {
                    // A repeated failure with the same reason leaves the row as it is.
                    // Rewriting only `updated_at_ms` would still count as a
                    // flow_instance change in flow recovery's change checks.
                    tx.execute("UPDATE flow_instance SET last_error=?2,updated_at_ms=?3 WHERE flow_id=?1 AND last_error IS NOT ?2",params![flow_id,reason,now])?;
                    ReplyDisposition::Outstanding
                }
                InstanceReply::AgentAway => {
                    // Basal answered, so an earlier transport error no longer describes the row.
                    tx.execute("UPDATE flow_instance SET last_error=NULL,updated_at_ms=?2 WHERE flow_id=?1 AND last_error IS NOT NULL",params![flow_id,now])?;
                    ReplyDisposition::Outstanding
                }
                InstanceReply::GenerationConflict => {
                    // Automations already holds this generation number with a
                    // different op or version, and accepts any higher number.
                    // Resend the same intent once, one number past the
                    // conflict. A second conflict at the resent number parks
                    // the row, so a fault on either side cannot become a loop.
                    if conflict_resend_generation(&tx,flow_id)? == Some(generation) {
                        tx.execute("UPDATE flow_instance SET last_error='generation_conflict',updated_at_ms=?2 WHERE flow_id=?1",params![flow_id,now])?;
                        ReplyDisposition::Parked
                    } else {
                        ReplyDisposition::Resend { generation: resend_past_conflict(&tx,flow_id,generation,now)? }
                    }
                }
                InstanceReply::DefinitiveRefusal {reason} => {
                    if matches!(reason.as_str(),"generation_stale"|"generation_conflict") { return Err(refusal("flow_instance_refusal_requires_detail")); }
                    if reason == "package_unknown" {
                        if let InstanceOp::Ensure {version} = marker.operation {
                            tx.execute("UPDATE flow_package SET needs_registration=1 WHERE package=?1 AND version=?2",params![row.package,version])?;
                        }
                    }
                    tx.execute("UPDATE flow_instance SET marker_op=NULL,marker_version=NULL,marker_generation=NULL,last_error=?2,updated_at_ms=?3 WHERE flow_id=?1",params![flow_id,reason,now])?;
                    ReplyDisposition::Refused
                }
                InstanceReply::GenerationStale {current} if current < generation => {
                    return Err(refusal("flow_instance_generation_stale_invalid"));
                }
                InstanceReply::GenerationStale {current} if current > generation => {
                    // Basal has already applied a later call. Advancing the local
                    // floor prevents a corrective call from reusing its counter.
                    tx.execute("UPDATE flow_instance SET generation=?2,marker_op=NULL,marker_version=NULL,marker_generation=NULL,last_error=NULL,updated_at_ms=?3 WHERE flow_id=?1",params![flow_id,current,now])?;
                    ReplyDisposition::Superseded
                }
                InstanceReply::Applied | InstanceReply::GenerationStale {..} => {
                    let (_,confirmed) = marker.operation.fields();
                    tx.execute("UPDATE flow_instance SET confirmed_version=?2,marker_op=NULL,marker_version=NULL,marker_generation=NULL,last_error=NULL,updated_at_ms=?3 WHERE flow_id=?1",params![flow_id,confirmed,now])?;
                    ReplyDisposition::Converged
                }
            };
            tx.commit_at(now)?;
            Ok(disposition)
        })
    }

    /// A row parked after `generation_conflict` gets the same single resend a
    /// fresh conflict gets, one generation past the parked marker. That
    /// recovers rows parked by builds that never resent. Returns the marker to
    /// send, or None when the row is not parked or has used its resend.
    pub fn resend_parked_flow_instance_conflict(
        &self,
        flow_id: &str,
        now: i64,
    ) -> Result<Option<InstanceMarker>, CoreStoreError> {
        self.with_conn(|c| {
            let tx = crate::board_generations::transaction(c)?;
            let Some(row) = lookup_in_connection(&tx, flow_id)? else {
                return Ok(None);
            };
            let Some(marker) = row.marker else {
                return Ok(None);
            };
            if row.last_error.as_deref() != Some("generation_conflict")
                || conflict_resend_generation(&tx, flow_id)? == Some(marker.generation)
            {
                return Ok(None);
            }
            let generation = resend_past_conflict(&tx, flow_id, marker.generation, now)?;
            tx.commit_at(now)?;
            Ok(Some(InstanceMarker {
                generation,
                ..marker
            }))
        })
    }

    pub fn flow_instance_scope(
        &self,
        flow_id: &str,
    ) -> Result<Option<FlowScopeRow>, CoreStoreError> {
        self.with_conn(|c| c.query_row("SELECT flow_id,scope_ref,scope_epoch,agent_id,targets_json,version,code_hash,install_id FROM flow_scope WHERE flow_id=?1 AND removed_at_ms IS NULL ORDER BY version DESC LIMIT 1",[flow_id], |r| {
            let targets: String = r.get(4)?;
            Ok(FlowScopeRow { flow_id:r.get(0)?,scope_ref:r.get(1)?,scope_epoch:crate::sql_int::get(r, 2)?,agent_id:r.get(3)?,version:r.get(5)?,code_hash:r.get(6)?,install_id:r.get(7)?,targets:serde_json::from_str(&targets).map_err(|_| rusqlite::Error::InvalidQuery)? })
        }).optional())
    }

    #[cfg(any(test, feature = "test-support"))]
    #[doc(hidden)]
    pub fn approved_instance_identity_for_test(
        &self,
        id: &str,
        version: i64,
    ) -> Result<Option<(String, String)>, CoreStoreError> {
        self.with_read(|conn| {
            let Some(row) = lookup_in_connection(conn, id)? else {
                return Ok(None);
            };
            if row.removed_at_ms.is_some()
                || row.declared_version.is_none()
                || row.disabled
                || row.recorded_conflict.is_some()
                || !approved_scope_version(conn, &row, version)?
            {
                return Ok(None);
            }
            Ok(
                crate::flow_package::lookup_in_connection(conn, &row.package, version)?
                    .filter(|package| {
                        package.approval_state
                            == crate::flow_package::PackageApprovalState::Approved
                    })
                    .map(|package| (row.agent_id, package.code_hash)),
            )
        })
    }

    #[cfg(any(test, feature = "test-support"))]
    #[doc(hidden)]
    pub fn flow_instance_scopes_for_test(
        &self,
        flow_id: &str,
    ) -> Result<Vec<FlowScopeRow>, CoreStoreError> {
        self.with_read(|conn| {
            let mut query = conn.prepare("SELECT version,code_hash,install_id,scope_ref,scope_epoch,agent_id,targets_json FROM flow_scope WHERE flow_id=?1 AND removed_at_ms IS NULL ORDER BY version")?;
            let rows = query.query_map([flow_id], |r| {
                let targets: String = r.get(6)?;
                Ok(FlowScopeRow {
                    flow_id: flow_id.into(), version: r.get(0)?, code_hash: r.get(1)?, install_id: r.get(2)?,
                    scope_ref: r.get(3)?, scope_epoch: crate::sql_int::get(r, 4)?, agent_id: r.get(5)?,
                    targets: serde_json::from_str(&targets).map_err(|_| rusqlite::Error::InvalidQuery)?,
                })
            })?;
            rows.collect()
        })
    }

    /// Instances the flow reconciler can still act on: an in-flight marker, a
    /// retryable error, or an approved target the remote instance has not
    /// confirmed yet. Parked refusals and versions still waiting for approval
    /// (or declined) are left out, so they do not force a full recovery on
    /// every pass; a later approval changes the recovery watermark instead.
    pub fn flow_recovery_unconverged_count(&self) -> Result<u64, CoreStoreError> {
        #[cfg(feature = "test-support")]
        RECOVERY_AGGREGATE_READS.with(|count| count.set(count.get() + 1));
        self.with_read(|c| {
            c.query_row(
                "SELECT count(*) FROM flow_instance i
                 WHERE i.marker_op IS NOT NULL
                    OR (i.last_error IS NOT NULL
                        AND i.last_error NOT IN ('generation_conflict', ?1))
                    OR (i.declared_version IS NOT NULL
                        AND i.disabled = 0 AND i.recorded_conflict IS NULL
                        AND EXISTS (SELECT 1 FROM flow_package p
                            WHERE p.package = i.package
                              AND p.approval_state = 'approved'
                              AND p.needs_registration = 0
                              AND p.version = coalesce(
                                  (SELECT q.version FROM flow_package q
                                   WHERE q.package = i.package AND q.version = i.pin_version
                                     AND q.approval_state = 'approved'),
                                  i.declared_version)
                              AND p.version != coalesce(i.confirmed_version, 0)))",
                [PACKAGE_HAS_PARAMS],
                |r| crate::sql_int::get(r, 0),
            )
        })
    }

    pub fn flow_recovery_revision(&self) -> Result<Option<FlowRecoveryRevision>, CoreStoreError> {
        self.with_read(crate::read_input_revisions::flow_recovery)
            .map(|revision| revision.map(FlowRecoveryRevision))
    }

    pub fn flow_instance_ensure_waits(&self, agent: &str) -> Result<bool, CoreStoreError> {
        self.with_read(|conn| Self::flow_instance_ensure_waits_in(conn, agent))
    }

    pub(crate) fn flow_instance_ensure_waits_in(
        conn: &Connection,
        agent: &str,
    ) -> rusqlite::Result<bool> {
        if crate::replaced_computer::active(conn)? {
            return Ok(true);
        }
        if !crate::restored::read_marker(conn)?.is_some_and(|m| m.fonsos.contains(agent)) {
            return Ok(false);
        }
        conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM inbox_move_hold_claim WHERE agent_id=?1 AND claim='person')",
            [agent], |row| row.get(0),
        )
    }

    /// Cheap high-water mark across flow instances, packages, persona revisions and agents.
    /// Used by flow recovery to skip unchanged ledgers without full scans.
    pub fn flow_recovery_high_water_mark(
        &self,
    ) -> Result<FlowRecoveryHighWaterMark, CoreStoreError> {
        #[cfg(feature = "test-support")]
        RECOVERY_AGGREGATE_READS.with(|count| count.set(count.get() + 1));
        self.with_read(|c| {
            let mut stmt = c.prepare_cached(
                "SELECT
                    (SELECT count(*) FROM flow_instance),
                    (SELECT coalesce(sum(generation), 0) FROM flow_instance),
                    (SELECT coalesce(max(updated_at_ms), 0) FROM flow_instance),
                    (SELECT count(*) FROM flow_instance WHERE marker_op IS NOT NULL),
                    (SELECT count(*) FROM flow_package),
                    (SELECT coalesce(max(approved_at_ms), 0) FROM flow_package),
                    (SELECT coalesce(sum(CASE approval_state WHEN 'pending' THEN 1
                        WHEN 'approved' THEN 2 WHEN 'declined' THEN 3 ELSE 4 END * 2
                        + needs_registration), 0) FROM flow_package),
                    (SELECT count(*) FROM persona_active_revision),
                    (SELECT coalesce(max(updated_at), 0) FROM persona_active_revision),
                    (SELECT count(*) FROM agent WHERE terminal_reason IS NULL),
                    (SELECT coalesce(group_concat(agent_id, ','), '') FROM (
                        SELECT agent_id FROM entorhinal_residence
                            WHERE status IN ('held_elsewhere','archived')
                        UNION SELECT agent_id FROM agent_move_incoming WHERE phase<>'done'
                        UNION SELECT agent_id FROM agent_move_tombstone
                        ORDER BY agent_id))",
            )?;
            stmt.query_row([], |r| {
                Ok(FlowRecoveryHighWaterMark {
                    instance_count: crate::sql_int::get(r, 0)?,
                    instance_generation_sum: crate::sql_int::get(r, 1)?,
                    instance_updated_at_max: r.get(2)?,
                    instance_marker_count: crate::sql_int::get(r, 3)?,
                    package_count: crate::sql_int::get(r, 4)?,
                    package_approved_at_max: r.get(5)?,
                    package_state_sum: r.get(6)?,
                    persona_active_revision_count: crate::sql_int::get(r, 7)?,
                    persona_active_updated_at_max: r.get(8)?,
                    live_agent_count: crate::sql_int::get(r, 9)?,
                    away_agents: r.get(10)?,
                })
            })
        })
    }
}

/// Changes only when an input to flow recovery is committed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FlowRecoveryRevision(crate::read_input_revisions::Revisions);

#[cfg(feature = "test-support")]
thread_local! {
    static RECOVERY_AGGREGATE_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(feature = "test-support")]
pub fn flow_recovery_aggregate_reads_on_this_thread() -> usize {
    RECOVERY_AGGREGATE_READS.with(std::cell::Cell::get)
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct FlowRecoveryHighWaterMark {
    pub instance_count: u64,
    pub instance_generation_sum: u64,
    pub instance_updated_at_max: i64,
    pub instance_marker_count: u64,
    pub package_count: u64,
    pub package_approved_at_max: i64,
    /// Changes when any package's approval state or registration need
    /// changes, which is how approvals, declines and revocations reach flow
    /// recovery when no instance counts as unconverged.
    pub package_state_sum: i64,
    pub persona_active_revision_count: u64,
    pub persona_active_updated_at_max: i64,
    pub live_agent_count: u64,
    /// The agents this computer does not hold, comma-joined in order. Flow
    /// recovery skips them, so their return must count as a change.
    pub away_agents: String,
}
