//! Immutable package-version identities and their operator-approved grants.
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::flow_install::{FlowInstallCard, FlowInstallGrant};
use crate::{AlfonsoCoreStore, CoreStoreError};

#[cfg(test)]
#[path = "flow_package/approval_discovery_tests.rs"]
mod approval_discovery_tests;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PackageApprovalState {
    Pending,
    Approved,
    Declined,
    Revoked,
}

impl PackageApprovalState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Approved => "approved",
            Self::Declined => "declined",
            Self::Revoked => "revoked",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FlowPackageRow {
    pub package: String,
    pub version: i64,
    pub code_hash: String,
    pub manifest_json: String,
    pub registered_at_ms: i64,
    pub approval_state: PackageApprovalState,
    pub elicitation_id: Option<String>,
    pub last_card_outcome: Option<String>,
    pub last_error: Option<String>,
    pub needs_registration: bool,
    pub approved_at_ms: Option<i64>,
}

impl FlowPackageRow {
    /// Parameterized packages are templates instantiated by Basal, not bare
    /// persona-owned flows. Registration and approval still apply to the package.
    pub fn is_template(&self) -> bool {
        Self::manifest_is_template(&self.manifest_json)
    }

    pub fn manifest_is_template(manifest_json: &str) -> bool {
        let Ok(manifest) = serde_json::from_str::<Value>(manifest_json) else {
            return false;
        };
        match manifest.get("params") {
            Some(Value::Array(params)) => !params.is_empty(),
            Some(Value::Object(params)) => !params.is_empty(),
            Some(Value::String(params)) => !params.is_empty(),
            Some(Value::Null) | None => false,
            Some(_) => true,
        }
    }
}

pub(crate) fn refusal(reason: impl Into<String>) -> rusqlite::Error {
    rusqlite::Error::InvalidParameterName(reason.into())
}

/// Also usable inside the transaction that settles a consent card.
pub fn lookup_in_connection(
    conn: &Connection,
    package: &str,
    version: i64,
) -> rusqlite::Result<Option<FlowPackageRow>> {
    conn.query_row("SELECT package,version,code_hash,manifest_json,registered_at_ms,approval_state,elicitation_id,last_card_outcome,last_error,needs_registration,approved_at_ms FROM flow_package WHERE package=?1 AND version=?2", params![package,version], |r| {
        let state: String = r.get(5)?;
        let approval_state = match state.as_str() { "pending" => PackageApprovalState::Pending, "approved" => PackageApprovalState::Approved, "declined" => PackageApprovalState::Declined, "revoked" => PackageApprovalState::Revoked, _ => return Err(rusqlite::Error::InvalidQuery) };
        Ok(FlowPackageRow { package:r.get(0)?, version:r.get(1)?, code_hash:r.get(2)?, manifest_json:r.get(3)?, registered_at_ms:r.get(4)?, approval_state, elicitation_id:r.get(6)?, last_card_outcome:r.get(7)?, last_error:r.get(8)?, needs_registration:r.get(9)?, approved_at_ms:r.get(10)? })
    }).optional()
}

pub(crate) fn validate_package_id(package: &str) -> rusqlite::Result<()> {
    if package.is_empty()
        || package.len() > 46
        || !package
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        return Err(refusal("package_id_invalid"));
    }
    Ok(())
}

impl AlfonsoCoreStore {
    /// Read approval states for every version referenced by retained instances.
    pub fn flow_referenced_approval_states(
        &self,
    ) -> Result<std::collections::BTreeMap<(String, i64), String>, CoreStoreError> {
        self.with_read(|conn| {
            let mut statement = conn.prepare(
                "WITH identities(package,version) AS (
                    SELECT package,declared_version FROM flow_instance WHERE declared_version IS NOT NULL
                    UNION SELECT package,pin_version FROM flow_instance WHERE pin_version IS NOT NULL
                    UNION SELECT package,confirmed_version FROM flow_instance WHERE confirmed_version IS NOT NULL
                    UNION SELECT i.package,v.version FROM flow_instance i
                        JOIN flow_instance_admitted_version v ON v.flow_id=i.flow_id
                )
                SELECT p.package,p.version,p.approval_state FROM identities i
                JOIN flow_package p ON p.package=i.package AND p.version=i.version",
            )?;
            let rows = statement.query_map([], |row| {
                let state: String = row.get(2)?;
                if !matches!(state.as_str(), "pending" | "approved" | "declined" | "revoked") {
                    return Err(rusqlite::Error::InvalidQuery);
                }
                Ok(((row.get(0)?, row.get(1)?), state))
            })?;
            rows.collect()
        })
    }

    /// The caller has checked basal's registration reply against the exact bytes.
    /// Re-registration is idempotent and never resets approval or card metadata.
    pub fn register_flow_package(
        &self,
        package: &str,
        version: i64,
        code_hash: &str,
        manifest_json: &str,
        now: i64,
    ) -> Result<FlowPackageRow, CoreStoreError> {
        self.register_flow_package_with_identity(
            package,
            version,
            code_hash,
            manifest_json,
            None,
            now,
        )
    }

    fn register_flow_package_with_identity(
        &self,
        package: &str,
        version: i64,
        code_hash: &str,
        manifest_json: &str,
        install_id: Option<&str>,
        now: i64,
    ) -> Result<FlowPackageRow, CoreStoreError> {
        let (row, published) = self.with_conn(|conn| {
            validate_package_id(package)?;
            let manifest: Value = serde_json::from_str(manifest_json).map_err(|_| refusal("package_manifest_invalid"))?;
            if !(1..=9_007_199_254_740_991).contains(&version) || manifest["id"].as_str() != Some(package) || manifest["version"].as_i64() != Some(version) {
                return Err(refusal("package_manifest_mismatch"));
            }
            let card = FlowInstallCard { flow_id: package.into(), version, code_hash: code_hash.into(), install_id: None, script: String::new(), manifest_json: manifest_json.into(), author: json!({"operator":true}), placement: None, warnings: Value::Null, dry_run_summary: Value::Null, token_usage: Value::Null, dry_run_text: None, flow_identity: None, secrets: None };
            let mut grants = card.grants(&manifest).map_err(|e| refusal(e.code))?;
            let self_audience = manifest["audience"] == json!({"kind": "agent", "id": "$self"});
            for grant in &mut grants {
                // Instance authorization looks up package grants as $self. Normalize
                // only the derived grant; approval still binds the exact manifest bytes.
                if self_audience && grant.agent_id == "$audience"
                    && matches!(grant.grant_kind.as_str(), "digest" | "board_read")
                {
                    grant.agent_id = "$self".into();
                }
                if grant.agent_id != "$self" {
                    return Err(refusal("package_names_agent"));
                }
            }
            crate::flow_scope::target_modules(&manifest).map_err(|e| refusal(e.code))?;
            let tx = crate::board_generations::transaction(conn)?;
            if let Some(row) = lookup_in_connection(&tx, package, version)? {
                if row.code_hash != code_hash { return Err(refusal("package_version_conflict")); }
                if let Some(install_id) = install_id {
                    let stored: Option<String> = tx.query_row(
                        "SELECT install_id FROM flow_package WHERE package=?1 AND version=?2",
                        params![package,version],
                        |r| r.get(0),
                    )?;
                    if stored.as_deref() != Some(install_id) {
                        return Err(refusal("catalog_install_id_conflict"));
                    }
                }
                tx.commit()?;
                return Ok((row, false));
            }
            tx.execute("INSERT INTO flow_package(package,version,code_hash,manifest_json,registered_at_ms,install_id) VALUES(?1,?2,?3,?4,?5,?6)", params![package,version,code_hash,manifest_json,now,install_id])?;
            for g in grants {
                tx.execute("INSERT INTO flow_package_grant(package,version,grant_kind,agent_id,digest_max,break_through_requested,facts_text,claim_source_kind) VALUES(?1,?2,?3,?4,?5,?6,?7,?8)", params![package,version,g.grant_kind,g.agent_id,g.digest_max,g.break_through_requested,g.facts_text,g.claim_source_kind])?;
            }
            let row = lookup_in_connection(&tx, package, version)?.ok_or(rusqlite::Error::InvalidQuery)?;
            tx.commit_at(now)?;
            Ok((row, true))
        })?;
        if published {
            self.observe_approval(
                crate::approval_activity::ApprovalActivity::PackagePublished {
                    package: package.to_owned(),
                    version,
                },
            );
        }
        Ok(row)
    }

    pub fn flow_package(
        &self,
        package: &str,
        version: i64,
    ) -> Result<Option<FlowPackageRow>, CoreStoreError> {
        self.with_conn(|c| lookup_in_connection(c, package, version))
    }

    /// A delayed package lookup must not change diagnostics for a version that
    /// has since settled, been revoked, or no longer has the expected identity.
    pub fn set_pending_flow_package_error(
        &self,
        package: &str,
        version: i64,
        code_hash: &str,
        error: Option<&str>,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|c| {
            c.execute(
                "UPDATE flow_package SET last_error=?4 WHERE package=?1 AND version=?2 AND code_hash=?3 AND approval_state='pending'",
                params![package, version, code_hash, error],
            )
            .map(|changed| changed == 1)
        })
    }

    /// Raw grants deliberately keep $self; only an instance lookup may resolve it.
    pub fn flow_package_grants(
        &self,
        package: &str,
        version: i64,
    ) -> Result<Vec<FlowInstallGrant>, CoreStoreError> {
        self.with_conn(|c| {
            let mut stmt = c.prepare("SELECT grant_kind,agent_id,digest_max,break_through_requested,facts_text,claim_source_kind FROM flow_package_grant WHERE package=?1 AND version=?2 ORDER BY grant_kind,agent_id,claim_source_kind")?;
            let rows = stmt.query_map(params![package,version], |r| Ok(FlowInstallGrant { flow_id:package.into(), version, grant_kind:r.get(0)?, agent_id:r.get(1)?, digest_max:r.get(2)?, break_through_requested:r.get(3)?, facts_text:r.get(4)?, claim_source_kind:r.get(5)? }))?.collect();
            rows
        })
    }

    pub fn set_flow_package_registration_needed(
        &self,
        package: &str,
        version: i64,
        needed: bool,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|c| {
            let tx = crate::board_generations::transaction(c)?;
            if tx.execute(
                "UPDATE flow_package SET needs_registration=?3 WHERE package=?1 AND version=?2",
                params![package, version, needed],
            )? != 1
            {
                return Err(refusal("package_unknown"));
            }
            tx.commit_at(crate::now_ms())
        })
    }

    /// Changes scope authority immediately, without waiting for remote replies.
    pub fn set_flow_package_approval(
        &self,
        package: &str,
        version: i64,
        state: PackageApprovalState,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        let previous = self.with_conn(|c| {
            let tx = crate::board_generations::transaction(c)?;
            let previous = lookup_in_connection(&tx, package, version)?;
            set_approval_in_connection(&tx, package, version, state, now)?;
            tx.commit_at(now)?;
            Ok(previous)
        })?;
        if let Some(previous) = previous {
            if previous.approval_state != state {
                self.observe_package_authority(&previous, state);
            }
        }
        Ok(())
    }

    pub(crate) fn observe_package_authority(
        &self,
        previous: &FlowPackageRow,
        state: PackageApprovalState,
    ) {
        use crate::approval_activity::ApprovalActivity;
        if state == PackageApprovalState::Approved {
            self.observe_approval(ApprovalActivity::PackageApproved {
                package: previous.package.clone(),
                version: previous.version,
                manifest_json: previous.manifest_json.clone(),
            });
        } else if state == PackageApprovalState::Declined
            && previous.approval_state == PackageApprovalState::Pending
        {
            self.observe_approval(ApprovalActivity::PackageDenied {
                package: previous.package.clone(),
                version: previous.version,
            });
        } else if previous.approval_state == PackageApprovalState::Approved {
            self.observe_approval(ApprovalActivity::PackageRevoked {
                package: previous.package.clone(),
                version: previous.version,
                manifest_json: previous.manifest_json.clone(),
            });
        }
    }
}

pub fn set_approval_in_connection(
    conn: &Connection,
    package: &str,
    version: i64,
    state: PackageApprovalState,
    now: i64,
) -> rusqlite::Result<()> {
    if conn.execute("UPDATE flow_package SET approval_state=?3,approved_at_ms=CASE WHEN ?3='approved' THEN COALESCE(approved_at_ms,?4) ELSE approved_at_ms END WHERE package=?1 AND version=?2", params![package,version,state.as_str(),now])? != 1 { return Err(refusal("package_unknown")); }
    let ids = {
        let mut stmt = conn.prepare("SELECT DISTINCT flow_id FROM flow_instance_admitted_version WHERE package=?1 AND version=?2")?;
        let ids = stmt
            .query_map(params![package, version], |r| r.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        ids
    };
    for id in ids {
        crate::flow_instance::refresh_scope_in_connection(conn, &id, now)?;
    }
    Ok(())
}
