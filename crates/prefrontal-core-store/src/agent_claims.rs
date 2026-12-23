//! Local identity mutations for test fixtures only.
//!
//! In the store schema `agent` and `agent_name_claim` are read-only views over
//! the identity replica, so these mutations write the replica tables
//! (`agent_identity_replica_agent`, `agent_identity_replica_claim`) directly.
//! Writing the views through the test triggers would hide the changed-row
//! counts the mutations check: SQLite reports zero changes for a statement on
//! a view. Each content change bumps the agent's `generation`, as a registry
//! mutation does.
#![cfg(any(test, feature = "fault-seams"))]

use std::fmt;

use rusqlite::{params, Connection, Transaction};

#[cfg(any(test, feature = "fault-seams"))]
use crate::agent_registry::insert_prepared_agent;
use crate::agent_registry::{
    bounce_queued_agent_deliveries_for_target, load_agent, prepare_agent_create,
    validate_agent_row, validate_workspace_id, AgentNameNamespace, AgentNameNamespaceKind,
    AgentRegistryError, AgentRole, AgentRow, AgentTerminal, CreateAgentRow, DisposeAgentResult,
    GoneReason, InvalidAgentShapeReason, NormalizedAgentName, PreparedAgentCreate,
};
use crate::AlfonsoCoreStore;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LifecycleFault {
    None,
    #[cfg(test)]
    AfterAgentWrite,
    #[cfg(test)]
    AfterClaimWrite,
    #[cfg(test)]
    AfterDeliveryWrite,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ActiveClaim {
    namespace: AgentNameNamespace,
}

fn storage_error(error: impl fmt::Display) -> AgentRegistryError {
    AgentRegistryError::Storage(error.to_string())
}

fn validate_lifecycle_timestamp(at_ms: i64) -> Result<(), AgentRegistryError> {
    if at_ms < 0 {
        Err(AgentRegistryError::InvalidAgentShape {
            reason: InvalidAgentShapeReason::InvalidTimestamp,
        })
    } else {
        Ok(())
    }
}

fn namespace_for_create(
    prepared: &PreparedAgentCreate,
    resolved_workspace_id: Option<&str>,
) -> Result<AgentNameNamespace, AgentRegistryError> {
    match prepared.role {
        AgentRole::Assistant => Ok(AgentNameNamespace {
            kind: AgentNameNamespaceKind::Assistant,
            key: "global".to_owned(),
        }),
        AgentRole::WorkspaceHead => Ok(AgentNameNamespace {
            kind: AgentNameNamespaceKind::Workspace,
            key: prepared
                .workspace_id
                .clone()
                .ok_or(AgentRegistryError::InvalidWorkspaceId)?,
        }),
        AgentRole::Head | AgentRole::Hiree => Ok(AgentNameNamespace {
            kind: AgentNameNamespaceKind::Workspace,
            key: validate_workspace_id(
                resolved_workspace_id.ok_or(AgentRegistryError::InvalidWorkspaceId)?,
            )?,
        }),
    }
}

fn gone_reason(terminal: &AgentTerminal) -> GoneReason {
    match terminal {
        AgentTerminal::Deleted { .. } => GoneReason::Deleted,
        AgentTerminal::Merged { into_agent_id, .. } => GoneReason::Merged {
            into_agent_id: into_agent_id.clone(),
        },
    }
}

fn source_agent(
    transaction: &Transaction<'_>,
    agent_id: &str,
) -> rusqlite::Result<Result<AgentRow, AgentRegistryError>> {
    let Some(agent) = load_agent(transaction, agent_id)? else {
        return Ok(Err(AgentRegistryError::UnknownAgent {
            agent_id: agent_id.to_owned(),
        }));
    };
    if let Err(error) = validate_agent_row(&agent) {
        return Ok(Err(error));
    }
    if let Some(terminal) = &agent.terminal {
        return Ok(Err(AgentRegistryError::Gone {
            reason: gone_reason(terminal),
        }));
    }
    Ok(Ok(agent))
}

fn active_claim(transaction: &Transaction<'_>, agent_id: &str) -> rusqlite::Result<ActiveClaim> {
    transaction.query_row(
        "SELECT namespace_kind,namespace_key
           FROM agent_name_claim
          WHERE agent_id=?1 AND released_at_ms IS NULL",
        params![agent_id],
        |row| {
            let kind: String = row.get(0)?;
            let kind = match kind.as_str() {
                "assistant" => AgentNameNamespaceKind::Assistant,
                "workspace" => AgentNameNamespaceKind::Workspace,
                _ => return Err(rusqlite::Error::InvalidQuery),
            };
            Ok(ActiveClaim {
                namespace: AgentNameNamespace {
                    kind,
                    key: row.get(1)?,
                },
            })
        },
    )
}

#[cfg(any(test, feature = "fault-seams"))]
fn insert_claim(
    transaction: &Transaction<'_>,
    agent_id: &str,
    namespace: &AgentNameNamespace,
    name: &NormalizedAgentName,
    claimed_at_ms: i64,
) -> rusqlite::Result<()> {
    transaction.execute(
        "INSERT INTO agent_identity_replica_claim(
            agent_id,namespace_kind,namespace_key,name_normalization_version,
            normalized_name,display_name,claimed_at_ms
         ) VALUES (?1,?2,?3,?4,?5,?6,?7)",
        params![
            agent_id,
            namespace.kind.as_str(),
            namespace.key,
            name.normalization_version,
            name.normalized_name,
            name.stored_name,
            claimed_at_ms,
        ],
    )?;
    Ok(())
}

fn is_active_name_collision(error: &rusqlite::Error) -> bool {
    let message = error.to_string();
    message.contains("agent_identity_replica_claim.namespace_kind")
        && message.contains("agent_identity_replica_claim.namespace_key")
        && message.contains("agent_identity_replica_claim.name_normalization_version")
        && message.contains("agent_identity_replica_claim.normalized_name")
}

fn name_conflict(namespace: &AgentNameNamespace, name: &NormalizedAgentName) -> AgentRegistryError {
    AgentRegistryError::NameConflict {
        namespace: namespace.clone(),
        name: name.stored_name.clone(),
    }
}

#[cfg(any(test, feature = "fault-seams"))]
fn insert_claim_or_conflict(
    transaction: &Transaction<'_>,
    agent_id: &str,
    namespace: &AgentNameNamespace,
    name: &NormalizedAgentName,
    claimed_at_ms: i64,
) -> rusqlite::Result<Result<(), AgentRegistryError>> {
    match insert_claim(transaction, agent_id, namespace, name, claimed_at_ms) {
        Ok(()) => Ok(Ok(())),
        Err(error) if is_active_name_collision(&error) => Ok(Err(name_conflict(namespace, name))),
        Err(error) => Err(error),
    }
}

#[cfg(any(test, feature = "fault-seams"))]
fn release_active_claim(
    transaction: &Transaction<'_>,
    agent_id: &str,
    released_at_ms: i64,
) -> rusqlite::Result<()> {
    let changed = transaction.execute(
        "UPDATE agent_identity_replica_claim
            SET released_at_ms=?2
          WHERE agent_id=?1 AND released_at_ms IS NULL",
        params![agent_id, released_at_ms],
    )?;
    if changed != 1 {
        return Err(rusqlite::Error::QueryReturnedNoRows);
    }
    Ok(())
}

#[cfg(test)]
fn inject_fault(fault: LifecycleFault, point: LifecycleFault) -> rusqlite::Result<()> {
    if fault == point && fault != LifecycleFault::None {
        Err(rusqlite::Error::InvalidParameterName(
            "injected agent lifecycle failure".to_owned(),
        ))
    } else {
        Ok(())
    }
}

#[cfg(any(test, feature = "fault-seams"))]
fn create_in_connection(
    connection: &Connection,
    prepared: &PreparedAgentCreate,
    namespace: &AgentNameNamespace,
    _fault: LifecycleFault,
) -> rusqlite::Result<Result<AgentRow, AgentRegistryError>> {
    let transaction = crate::board_generations::transaction(connection)?;
    if let Some(error) = crate::agent_registry::agent_project_conflict(&transaction, prepared)? {
        return Ok(Err(error));
    }
    let agent = insert_prepared_agent(&transaction, prepared)?;
    #[cfg(test)]
    inject_fault(_fault, LifecycleFault::AfterAgentWrite)?;

    if let Err(error) = insert_claim_or_conflict(
        &transaction,
        &agent.agent_id,
        namespace,
        &prepared.name,
        prepared.created_at_ms,
    )? {
        return Ok(Err(error));
    }
    #[cfg(test)]
    inject_fault(_fault, LifecycleFault::AfterClaimWrite)?;

    if let Err(error) = validate_agent_row(&agent) {
        return Ok(Err(error));
    }
    transaction.commit()?;
    Ok(Ok(agent))
}

#[cfg(any(test, feature = "fault-seams"))]
fn rename_in_connection(
    connection: &Connection,
    agent_id: &str,
    name: &NormalizedAgentName,
    renamed_at_ms: i64,
    _fault: LifecycleFault,
) -> rusqlite::Result<Result<AgentRow, AgentRegistryError>> {
    let transaction = crate::board_generations::transaction(connection)?;
    let agent = match source_agent(&transaction, agent_id)? {
        Ok(agent) => agent,
        Err(error) => return Ok(Err(error)),
    };
    let claim = active_claim(&transaction, &agent.agent_id)?;
    release_active_claim(&transaction, &agent.agent_id, renamed_at_ms)?;
    if let Err(error) = insert_claim_or_conflict(
        &transaction,
        &agent.agent_id,
        &claim.namespace,
        name,
        renamed_at_ms,
    )? {
        return Ok(Err(error));
    }
    #[cfg(test)]
    inject_fault(_fault, LifecycleFault::AfterClaimWrite)?;

    let changed = transaction.execute(
        "UPDATE agent_identity_replica_agent
            SET name=?2,name_normalization_version=?3,
                name_version=name_version+1,updated_at_ms=?4,generation=generation+1
          WHERE agent_id=?1 AND terminal_reason IS NULL",
        params![
            agent.agent_id,
            name.stored_name,
            name.normalization_version,
            renamed_at_ms
        ],
    )?;
    if changed != 1 {
        return Err(rusqlite::Error::QueryReturnedNoRows);
    }
    #[cfg(test)]
    inject_fault(_fault, LifecycleFault::AfterAgentWrite)?;

    let renamed =
        load_agent(&transaction, agent_id)?.ok_or(rusqlite::Error::QueryReturnedNoRows)?;
    if let Err(error) = validate_agent_row(&renamed) {
        return Ok(Err(error));
    }
    transaction.commit()?;
    Ok(Ok(renamed))
}

#[cfg(any(test, feature = "fault-seams"))]
fn terminalize_in_connection(
    connection: &Connection,
    agent_id: &str,
    terminal_at_ms: i64,
    merge_target_id: Option<&str>,
    _fault: LifecycleFault,
) -> rusqlite::Result<Result<DisposeAgentResult, AgentRegistryError>> {
    let transaction = crate::board_generations::transaction(connection)?;
    let source = match source_agent(&transaction, agent_id)? {
        Ok(agent) => agent,
        Err(error) => return Ok(Err(error)),
    };

    if let Some(target_id) = merge_target_id {
        if target_id == source.agent_id {
            return Ok(Err(AgentRegistryError::MergeTargetNotLive {
                agent_id: target_id.to_owned(),
            }));
        }
        let Some(target) = load_agent(&transaction, target_id)? else {
            return Ok(Err(AgentRegistryError::MergeTargetNotLive {
                agent_id: target_id.to_owned(),
            }));
        };
        if let Err(error) = validate_agent_row(&target) {
            return Ok(Err(error));
        }
        if target.terminal.is_some() {
            return Ok(Err(AgentRegistryError::MergeTargetNotLive {
                agent_id: target_id.to_owned(),
            }));
        }
    }

    let (reason, target_id) = match merge_target_id {
        Some(target_id) => ("merged", Some(target_id)),
        None => ("deleted", None),
    };
    let changed = transaction.execute(
        "UPDATE agent_identity_replica_agent
            SET terminal_reason=?2,terminal_at_ms=?3,merged_into_agent_id=?4,updated_at_ms=?3,
                generation=generation+1
          WHERE agent_id=?1 AND terminal_reason IS NULL",
        params![source.agent_id, reason, terminal_at_ms, target_id],
    )?;
    if changed != 1 {
        return Err(rusqlite::Error::QueryReturnedNoRows);
    }
    #[cfg(test)]
    inject_fault(_fault, LifecycleFault::AfterAgentWrite)?;

    release_active_claim(&transaction, agent_id, terminal_at_ms)?;
    #[cfg(test)]
    inject_fault(_fault, LifecycleFault::AfterClaimWrite)?;

    let bounced_deliveries = if merge_target_id.is_none() {
        bounce_queued_agent_deliveries_for_target(
            &transaction,
            agent_id,
            &source.name,
            "agent_disposed",
            terminal_at_ms,
        )?
    } else {
        0
    };
    #[cfg(test)]
    inject_fault(_fault, LifecycleFault::AfterDeliveryWrite)?;

    // Delivery excludes terminal agents. Close their pending fires now so the
    // history sweep can eventually prune them instead of keeping them pending.
    transaction.execute(
        "UPDATE wake_fire SET superseded_at=?2
          WHERE agent_id=?1 AND delivered_at IS NULL AND acked_at IS NULL
            AND superseded_at IS NULL",
        params![agent_id, terminal_at_ms],
    )?;
    crate::inbox::retire_agent_tx(&transaction, agent_id, terminal_at_ms, terminal_at_ms)?;
    crate::agent_configuration::delete(&transaction, agent_id)?;

    let terminal =
        load_agent(&transaction, agent_id)?.ok_or(rusqlite::Error::QueryReturnedNoRows)?;
    if let Err(error) = validate_agent_row(&terminal) {
        return Ok(Err(error));
    }
    transaction.commit()?;
    Ok(Ok(DisposeAgentResult {
        agent: terminal,
        bounced_deliveries,
    }))
}

impl AlfonsoCoreStore {
    /// Create an agent and acquire its active display-name claim in one transaction.
    /// Project-bound roles receive the workspace resolved by the authority layer;
    /// assistants and workspace heads derive their namespace entirely from the row.
    #[cfg(any(test, feature = "fault-seams"))]
    pub fn claim_for_create(
        &self,
        input: &CreateAgentRow,
        resolved_workspace_id: Option<&str>,
    ) -> Result<AgentRow, AgentRegistryError> {
        let mut prepared = prepare_agent_create(input)?;
        let namespace = namespace_for_create(&prepared, resolved_workspace_id)?;
        if matches!(prepared.role, AgentRole::Head | AgentRole::Hiree) {
            // The authority-resolved namespace is also the durable placement used by
            // wake-policy resolution. Keep NULL only on historical rows for which no
            // placement stamp was derivable during migration.
            prepared.workspace_id = Some(namespace.key.clone());
        }
        self.with_conn(|connection| {
            create_in_connection(connection, &prepared, &namespace, LifecycleFault::None)
        })
        .map_err(storage_error)?
    }

    #[cfg(any(test, feature = "fault-seams"))]
    pub fn rename_agent(
        &self,
        agent_id: &str,
        name: &str,
        renamed_at_ms: i64,
    ) -> Result<AgentRow, AgentRegistryError> {
        validate_lifecycle_timestamp(renamed_at_ms)?;
        let name = crate::agent_registry::normalize_agent_name(name)?;
        self.with_conn(|connection| {
            rename_in_connection(
                connection,
                agent_id,
                &name,
                renamed_at_ms,
                LifecycleFault::None,
            )
        })
        .map_err(storage_error)?
    }

    #[cfg(any(test, feature = "fault-seams"))]
    pub fn dispose_agent(
        &self,
        agent_id: &str,
        disposed_at_ms: i64,
    ) -> Result<DisposeAgentResult, AgentRegistryError> {
        validate_lifecycle_timestamp(disposed_at_ms)?;
        self.with_conn(|connection| {
            terminalize_in_connection(
                connection,
                agent_id,
                disposed_at_ms,
                None,
                LifecycleFault::None,
            )
        })
        .map_err(storage_error)?
    }

    #[cfg(any(test, feature = "fault-seams"))]
    pub fn merge_agent(
        &self,
        agent_id: &str,
        into_agent_id: &str,
        merged_at_ms: i64,
    ) -> Result<AgentRow, AgentRegistryError> {
        validate_lifecycle_timestamp(merged_at_ms)?;
        self.with_conn(|connection| {
            terminalize_in_connection(
                connection,
                agent_id,
                merged_at_ms,
                Some(into_agent_id),
                LifecycleFault::None,
            )
        })
        .map_err(storage_error)?
        .map(|result| result.agent)
    }
}

#[cfg(test)]
mod tests {
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::{Arc, Barrier};
    use std::time::Duration;

    use rusqlite::Connection;

    use super::*;
    use crate::agent_registry::{AgentResidence, ResidenceHarness, ResidenceState, ResolveAgent};
    use crate::dev_descriptor;

    static NEXT_DATABASE: AtomicU64 = AtomicU64::new(0);

    fn database_path(label: &str) -> PathBuf {
        let serial = NEXT_DATABASE.fetch_add(1, Ordering::Relaxed);
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        crate::scratch_root().join(format!(
            "prefrontal-agent-claims-{label}-{}-{serial}-{nonce}.sqlite",
            std::process::id()
        ))
    }

    fn fresh_store(label: &str) -> AlfonsoCoreStore {
        let path = database_path(label);
        let store = crate::open_migrated_for_tests(&dev_descriptor(
            &format!(
                "agent-claims-{label}-{}",
                NEXT_DATABASE.load(Ordering::Relaxed)
            ),
            path.to_string_lossy().to_string(),
        ))
        .unwrap();
        insert_local_binding_store(&store);
        store
    }

    fn insert_local_binding_store(store: &AlfonsoCoreStore) {
        store.with_conn(insert_local_binding).unwrap();
    }

    fn insert_local_binding(connection: &Connection) -> rusqlite::Result<()> {
        connection.execute(
            "INSERT INTO machine_binding(machine_id,binding_kind,pairing_state)
             VALUES ('machine-local','local','local')",
            [],
        )?;
        Ok(())
    }

    fn migrate_file_database(path: &Path) {
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "claims-raw-connections",
            path.to_string_lossy(),
        ))
        .unwrap();
        store
            .with_board_write_for_test(insert_local_binding)
            .unwrap();
    }

    fn residence() -> AgentResidence {
        AgentResidence {
            machine_id: "machine-local".to_owned(),
            harness: ResidenceHarness::OpenCode,
            address_json: r#"{"server":"server-1","session":"session-1","version":1}"#.to_owned(),
            epoch: 0,
            state: ResidenceState::Live,
        }
    }

    fn create_input(name: &str, role: AgentRole, at_ms: i64) -> CreateAgentRow {
        let (project_id, workspace_id) = match role {
            AgentRole::Assistant => (None, None),
            AgentRole::WorkspaceHead => (None, Some(" workspace-head ".to_owned())),
            AgentRole::Head => (Some("project-head".to_owned()), None),
            AgentRole::Hiree => (Some("project-hiree".to_owned()), None),
        };
        CreateAgentRow {
            name: name.to_owned(),
            tag: "agent".to_owned(),
            role,
            project_id,
            workspace_id,
            persona_ref: None,
            residence: residence(),
            created_at_ms: at_ms,
        }
    }

    fn create(store: &AlfonsoCoreStore, name: &str, role: AgentRole, at_ms: i64) -> AgentRow {
        let resolved_workspace = match role {
            AgentRole::Head | AgentRole::Hiree => Some(" workspace-project "),
            AgentRole::Assistant | AgentRole::WorkspaceHead => None,
        };
        store
            .claim_for_create(&create_input(name, role, at_ms), resolved_workspace)
            .unwrap()
    }

    fn claim_rows(
        store: &AlfonsoCoreStore,
        agent_id: &str,
    ) -> Vec<(String, String, String, String, i64, Option<i64>)> {
        store
            .with_conn(|connection| {
                let mut statement = connection.prepare(
                    "SELECT namespace_kind,namespace_key,normalized_name,display_name,
                            claimed_at_ms,released_at_ms
                       FROM agent_name_claim WHERE agent_id=?1 ORDER BY claim_id",
                )?;
                let rows = statement
                    .query_map(params![agent_id], |row| {
                        Ok((
                            row.get(0)?,
                            row.get(1)?,
                            row.get(2)?,
                            row.get(3)?,
                            row.get(4)?,
                            row.get(5)?,
                        ))
                    })?
                    .collect();
                rows
            })
            .unwrap()
    }

    #[test]
    fn agent_project_taken_preserves_row_and_claim() {
        let store = fresh_store("project-taken");
        let first = create(&store, "First Head", AgentRole::Head, 1);
        let claims = claim_rows(&store, &first.agent_id);
        let error = store
            .claim_for_create(
                &create_input("Second Head", AgentRole::Head, 2),
                Some("workspace-project"),
            )
            .unwrap_err();
        assert_eq!(
            error,
            AgentRegistryError::ProjectTaken {
                project_id: "project-head".into(),
                agent_id: first.agent_id.clone(),
                name: "First Head".into(),
            }
        );
        assert_eq!(
            store.get_agent_row(&first.agent_id).unwrap().unwrap(),
            first
        );
        assert_eq!(claim_rows(&store, &first.agent_id), claims);
        let count: i64 = store
            .with_conn(|c| c.query_row("SELECT count(*) FROM agent", [], |r| r.get(0)))
            .unwrap();
        assert_eq!(count, 1);
    }

    #[test]
    fn namespace_derivation_is_pinned_for_every_role() {
        let store = fresh_store("namespaces");
        let assistant = create(&store, "Assistant", AgentRole::Assistant, 1);
        let workspace_head = create(&store, "Workspace Head", AgentRole::WorkspaceHead, 2);
        let head = create(&store, "Head", AgentRole::Head, 3);
        let hiree = create(&store, "Hiree", AgentRole::Hiree, 4);

        assert_eq!(claim_rows(&store, &assistant.agent_id)[0].0, "assistant");
        assert_eq!(claim_rows(&store, &assistant.agent_id)[0].1, "global");
        assert_eq!(
            claim_rows(&store, &workspace_head.agent_id)[0].0,
            "workspace"
        );
        assert_eq!(
            claim_rows(&store, &workspace_head.agent_id)[0].1,
            "workspace-head"
        );
        for agent in [&head, &hiree] {
            assert_eq!(claim_rows(&store, &agent.agent_id)[0].0, "workspace");
            assert_eq!(
                claim_rows(&store, &agent.agent_id)[0].1,
                "workspace-project"
            );
            assert_eq!(agent.workspace_id.as_deref(), Some("workspace-project"));
        }
    }

    #[test]
    fn rename_releases_history_bumps_version_and_collision_changes_nothing() {
        let store = fresh_store("rename");
        let first = create(&store, "First", AgentRole::Assistant, 1);
        let second = create(&store, "Second", AgentRole::Assistant, 2);

        let renamed = store.rename_agent(&first.agent_id, " Renamed ", 3).unwrap();
        assert_eq!(renamed.name, "Renamed");
        assert_eq!(renamed.name_version, 2);
        assert_eq!(
            claim_rows(&store, &first.agent_id),
            vec![
                (
                    "assistant".to_owned(),
                    "global".to_owned(),
                    "first".to_owned(),
                    "First".to_owned(),
                    1,
                    Some(3),
                ),
                (
                    "assistant".to_owned(),
                    "global".to_owned(),
                    "renamed".to_owned(),
                    "Renamed".to_owned(),
                    3,
                    None,
                ),
            ]
        );

        let agent_before = store.get_agent_row(&first.agent_id).unwrap().unwrap();
        let first_claims_before = claim_rows(&store, &first.agent_id);
        let second_claims_before = claim_rows(&store, &second.agent_id);
        assert_eq!(
            store.rename_agent(&first.agent_id, " SECOND ", 4),
            Err(AgentRegistryError::NameConflict {
                namespace: AgentNameNamespace {
                    kind: AgentNameNamespaceKind::Assistant,
                    key: "global".to_owned(),
                },
                name: "SECOND".to_owned(),
            })
        );
        assert_eq!(
            store.get_agent_row(&first.agent_id).unwrap().unwrap(),
            agent_before
        );
        assert_eq!(claim_rows(&store, &first.agent_id), first_claims_before);
        assert_eq!(claim_rows(&store, &second.agent_id), second_claims_before);
    }

    #[test]
    fn concurrent_contenders_have_one_committed_winner_and_one_typed_loser() {
        let path = database_path("race");
        migrate_file_database(&path);
        let barrier = Arc::new(Barrier::new(2));
        let mut threads = Vec::new();
        for contender in ["Café", "Cafe\u{301}"] {
            let path = path.clone();
            let barrier = Arc::clone(&barrier);
            threads.push(std::thread::spawn(move || {
                let connection = Connection::open(path).unwrap();
                connection
                    .pragma_update(None, "foreign_keys", "ON")
                    .unwrap();
                connection.busy_timeout(Duration::from_secs(5)).unwrap();
                let prepared =
                    prepare_agent_create(&create_input(contender, AgentRole::Assistant, 1))
                        .unwrap();
                let namespace = namespace_for_create(&prepared, None).unwrap();
                barrier.wait();
                create_in_connection(&connection, &prepared, &namespace, LifecycleFault::None)
                    .unwrap()
            }));
        }

        let outcomes: Vec<_> = threads
            .into_iter()
            .map(|thread| thread.join().unwrap())
            .collect();
        assert_eq!(outcomes.iter().filter(|outcome| outcome.is_ok()).count(), 1);
        let loser = outcomes
            .into_iter()
            .find_map(Result::err)
            .expect("one contender must lose");
        assert!(matches!(
            loser,
            AgentRegistryError::NameConflict {
                namespace: AgentNameNamespace {
                    kind: AgentNameNamespaceKind::Assistant,
                    ref key,
                },
                ..
            } if key == "global"
        ));

        let connection = Connection::open(path).unwrap();
        let agents: i64 = connection
            .query_row("SELECT COUNT(*) FROM agent", [], |row| row.get(0))
            .unwrap();
        let active_claims: i64 = connection
            .query_row(
                "SELECT COUNT(*) FROM agent_name_claim WHERE released_at_ms IS NULL",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!((agents, active_claims), (1, 1));
    }

    #[test]
    fn create_crash_windows_roll_back_agent_and_claim_together() {
        for fault in [
            LifecycleFault::AfterAgentWrite,
            LifecycleFault::AfterClaimWrite,
        ] {
            let path = database_path("create-rollback");
            migrate_file_database(&path);
            let connection = Connection::open(path).unwrap();
            connection
                .pragma_update(None, "foreign_keys", "ON")
                .unwrap();
            let prepared =
                prepare_agent_create(&create_input("Rollback", AgentRole::Assistant, 1)).unwrap();
            let namespace = namespace_for_create(&prepared, None).unwrap();
            assert!(create_in_connection(&connection, &prepared, &namespace, fault).is_err());

            let agents: i64 = connection
                .query_row("SELECT COUNT(*) FROM agent", [], |row| row.get(0))
                .unwrap();
            let claims: i64 = connection
                .query_row("SELECT COUNT(*) FROM agent_name_claim", [], |row| {
                    row.get(0)
                })
                .unwrap();
            assert_eq!((agents, claims), (0, 0));
        }
    }

    #[test]
    fn rename_crash_after_claim_write_restores_both_sides() {
        let path = database_path("rename-rollback");
        migrate_file_database(&path);
        let connection = Connection::open(path).unwrap();
        connection
            .pragma_update(None, "foreign_keys", "ON")
            .unwrap();
        let prepared =
            prepare_agent_create(&create_input("Before", AgentRole::Assistant, 1)).unwrap();
        let namespace = namespace_for_create(&prepared, None).unwrap();
        let agent = create_in_connection(&connection, &prepared, &namespace, LifecycleFault::None)
            .unwrap()
            .unwrap();
        let before = load_agent(&connection, &agent.agent_id).unwrap().unwrap();
        let renamed = crate::agent_registry::normalize_agent_name("After").unwrap();
        assert!(rename_in_connection(
            &connection,
            &agent.agent_id,
            &renamed,
            2,
            LifecycleFault::AfterClaimWrite,
        )
        .is_err());
        assert_eq!(
            load_agent(&connection, &agent.agent_id).unwrap(),
            Some(before)
        );
        let active: i64 = connection
            .query_row(
                "SELECT COUNT(*) FROM agent_name_claim
                  WHERE agent_id=?1 AND released_at_ms IS NULL AND display_name='Before'",
                params![agent.agent_id],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(active, 1);
    }

    #[test]
    fn dispose_and_merge_crash_windows_restore_live_agent_and_active_claim() {
        for merge in [false, true] {
            for fault in [
                LifecycleFault::AfterAgentWrite,
                LifecycleFault::AfterClaimWrite,
                LifecycleFault::AfterDeliveryWrite,
            ] {
                let path = database_path("terminal-rollback");
                migrate_file_database(&path);
                let connection = Connection::open(path).unwrap();
                connection
                    .pragma_update(None, "foreign_keys", "ON")
                    .unwrap();
                let namespace = AgentNameNamespace {
                    kind: AgentNameNamespaceKind::Assistant,
                    key: "global".to_owned(),
                };
                let source_prepared =
                    prepare_agent_create(&create_input("Source", AgentRole::Assistant, 1)).unwrap();
                let source = create_in_connection(
                    &connection,
                    &source_prepared,
                    &namespace,
                    LifecycleFault::None,
                )
                .unwrap()
                .unwrap();
                let target = if merge {
                    let target_prepared =
                        prepare_agent_create(&create_input("Target", AgentRole::Assistant, 1))
                            .unwrap();
                    Some(
                        create_in_connection(
                            &connection,
                            &target_prepared,
                            &namespace,
                            LifecycleFault::None,
                        )
                        .unwrap()
                        .unwrap(),
                    )
                } else {
                    None
                };
                let before = load_agent(&connection, &source.agent_id).unwrap().unwrap();

                assert!(terminalize_in_connection(
                    &connection,
                    &source.agent_id,
                    2,
                    target.as_ref().map(|target| target.agent_id.as_str()),
                    fault,
                )
                .is_err());
                assert_eq!(
                    load_agent(&connection, &source.agent_id).unwrap(),
                    Some(before)
                );
                let active: i64 = connection
                    .query_row(
                        "SELECT COUNT(*) FROM agent_name_claim
                          WHERE agent_id=?1 AND released_at_ms IS NULL",
                        params![source.agent_id],
                        |row| row.get(0),
                    )
                    .unwrap();
                assert_eq!(active, 1);
            }
        }
    }

    #[test]
    fn dispose_delivery_bounces_rollback_with_terminalization_mutation_proof() {
        let store = fresh_store("dispose-delivery-rollback");
        let sender = create(&store, "Delivery Sender", AgentRole::Assistant, 1);
        let recipient = create(&store, "Delivery Recipient", AgentRole::Assistant, 1);
        let body = br#"{"kind":"peer_message","from_agent":"Delivery Sender","content":"queued"}"#;
        store
            .queue_agent_delivery(
                &recipient.agent_id,
                Some("dispose-rollback-delivery"),
                &"a".repeat(64),
                body,
                "normal",
                None,
                Some(&sender.agent_id),
                None,
                false,
            )
            .unwrap();

        assert!(store
            .with_conn(|connection| {
                terminalize_in_connection(
                    connection,
                    &recipient.agent_id,
                    2,
                    None,
                    LifecycleFault::AfterDeliveryWrite,
                )
            })
            .is_err());
        assert!(store
            .get_agent_row(&recipient.agent_id)
            .unwrap()
            .unwrap()
            .terminal
            .is_none());
        let queued = store
            .get_agent_delivery(&recipient.agent_id, "dispose-rollback-delivery")
            .unwrap()
            .unwrap();
        assert_eq!(queued.bounced_at_ms, None);
        assert!(store
            .list_agent_deliveries_by_state(Some(&sender.agent_id), "accepted_queued")
            .unwrap()
            .is_empty());

        let disposed = store.dispose_agent(&recipient.agent_id, 2).unwrap();
        assert_eq!(disposed.bounced_deliveries, 1);
    }

    #[test]
    fn dispose_and_merge_release_names_and_validate_live_distinct_target() {
        let store = fresh_store("terminal");
        let disposed = create(&store, "Reusable Dispose", AgentRole::Assistant, 1);
        let disposed_row = store.dispose_agent(&disposed.agent_id, 2).unwrap();
        assert_eq!(
            disposed_row.agent.terminal,
            Some(AgentTerminal::Deleted { at: 2 })
        );
        assert_eq!(disposed_row.bounced_deliveries, 0);
        assert!(claim_rows(&store, &disposed.agent_id)[0].5.is_some());
        create(&store, "reusable dispose", AgentRole::Assistant, 3);

        let source = create(&store, "Reusable Merge", AgentRole::Assistant, 4);
        let target = create(&store, "Target", AgentRole::Assistant, 5);
        assert_eq!(
            store.merge_agent(&source.agent_id, &source.agent_id, 6),
            Err(AgentRegistryError::MergeTargetNotLive {
                agent_id: source.agent_id.clone(),
            })
        );
        store.dispose_agent(&target.agent_id, 6).unwrap();
        assert_eq!(
            store.merge_agent(&source.agent_id, &target.agent_id, 7),
            Err(AgentRegistryError::MergeTargetNotLive {
                agent_id: target.agent_id.clone(),
            })
        );

        let live_target = create(&store, "Live Target", AgentRole::Assistant, 8);
        let merged = store
            .merge_agent(&source.agent_id, &live_target.agent_id, 9)
            .unwrap();
        assert_eq!(
            merged.terminal,
            Some(AgentTerminal::Merged {
                at: 9,
                into_agent_id: live_target.agent_id.clone(),
            })
        );
        assert!(claim_rows(&store, &source.agent_id)[0].5.is_some());
        create(&store, "reusable merge", AgentRole::Assistant, 10);
        assert!(matches!(
            store.resolve_agent(&source.agent_id).unwrap(),
            ResolveAgent::Gone(_)
        ));
    }

    #[test]
    fn lifecycle_returns_typed_unknown_gone_and_invalid_name_errors() {
        let store = fresh_store("typed-errors");
        assert_eq!(
            store.dispose_agent("missing", 1),
            Err(AgentRegistryError::UnknownAgent {
                agent_id: "missing".to_owned(),
            })
        );
        let agent = create(&store, "Typed", AgentRole::Assistant, 1);
        store.dispose_agent(&agent.agent_id, 2).unwrap();
        assert_eq!(
            store.rename_agent(&agent.agent_id, "Other", 3),
            Err(AgentRegistryError::Gone {
                reason: GoneReason::Deleted,
            })
        );
        assert_eq!(
            store.rename_agent(&agent.agent_id, "", 3),
            Err(AgentRegistryError::InvalidName {
                reason: crate::agent_registry::InvalidNameReason::Empty,
            })
        );
        assert_eq!(
            AgentRegistryError::MergeTargetNotLive {
                agent_id: "target".to_owned(),
            }
            .code(),
            "merge_target_not_live"
        );
    }
}
