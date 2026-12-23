//! SQLite implementation of the prefrontal-owned harness lifecycle contract.
//!
//! The store records intent before the executor can act and retains every
//! incomplete intent for boot reconciliation. In particular, a port intent is
//! not an identity: a new spawn is refused until recovery has proved absence or
//! recorded a typed refusal, so retrying an operation cannot duplicate a process.

use prefrontal_core::harness::{
    AdoptionIdentityLeg, AdoptionRefusalEvidence, CreateHarnessInstanceInput, DesiredHarnessState,
    HarnessAdapterClass, HarnessFailureEvidence, HarnessFailureOutcome, HarnessFailurePhase,
    HarnessInstanceRecord, HarnessInstanceWriteOutcome, HarnessLifecycleStore,
    HarnessLifecycleStoreError, HarnessLifecycleStoreResult, HarnessOwnership,
    HarnessRecoveryOutcome, HarnessRestartLedger, HarnessSessionScope, LifecycleHarness,
    LifecycleOperation, LifecycleOperationKind, MarkHarnessHealthyInput, ObservedHarnessState,
    PortIntent, ProcessIdentity, ReconcileDisposition, RecordHarnessFailureInput,
    RecordHarnessProbeMissInput, RecordPortIntentInput, RecordProcessIdentityInput,
    RecordRecoveryObservationInput, RecordStdioSpawnIntentInput, RecordStopIntentInput,
    RecordStoppedInput, RecoveryObservation, BIND_CONFLICT_RETRY_LIMIT,
    HEALTH_PROBE_MISS_THRESHOLD,
};
use rusqlite::{params, OptionalExtension, Row, Transaction};

use crate::AlfonsoCoreStore;

// Core's harness-restart policy, independent of routing's provider backoff.
const FAILURE_BACKOFF_INITIAL_MS: i64 = 10 * 60 * 1_000;
const FAILURE_BACKOFF_MAX_MS: i64 = 6 * 60 * 60 * 1_000;

const INSTANCE_COLUMNS: &str =
    "instance_id, harness, adapter_class, ownership, machine_id, work_directory, \
    session_id, session_directory_ref, desired_state, observed_state, generation, operation_id, \
    operation_kind, operation_recorded_at_ms, port_intent_port, port_intent_at_ms, endpoint_host, \
     endpoint_port, pid, spawn_time_ms, cmdline_digest, identity_persisted_at_ms, restart_count, \
      bind_conflict_count, consecutive_probe_misses, last_probe_at_ms, same_signature_failures, \
      last_signature_phase, last_signature_prefix, last_failure_phase, last_failure_prefix, \
      last_failure_detail, last_failure_at_ms, cooldown_key, cooldown_level, cooldown_until_ms, \
      adoption_policy_source, adoption_failed_identity_leg, adoption_disposition, created_at_ms, \
      updated_at_ms, row_version";

fn storage(error: impl std::fmt::Display) -> HarnessLifecycleStoreError {
    let message = error.to_string();
    // `AlfonsoCoreStore::with_conn` correctly hides rusqlite, but its shared
    // error boundary converts backend errors to text. Decode the deliberately
    // stable domain messages here so an executor receives a typed refusal rather
    // than treating uncertainty as a retryable storage outage.
    if let Some(value) = message
        .split("harness lifecycle is cooling down until ")
        .nth(1)
        .and_then(|tail| tail.split_whitespace().next())
        .and_then(|value| value.parse::<i64>().ok())
    {
        return HarnessLifecycleStoreError::CoolingDown { until_ms: value };
    }
    if let Some(tail) = message.split("cannot ").nth(1) {
        if let Some((action, state)) = tail.split_once(" from harness state ") {
            if let Some(from) = ObservedHarnessState::parse(state) {
                return HarnessLifecycleStoreError::InvalidTransition {
                    from,
                    action: match action {
                        "record a new port intent" => "record a new port intent",
                        "persist process identity" => "persist process identity",
                        "mark harness healthy" => "mark harness healthy",
                        "record a health probe miss" => "record a health probe miss",
                        "record a lifecycle failure" => "record a lifecycle failure",
                        "record stop intent" => "record stop intent",
                        "record stopped" => "record stopped",
                        "reconcile a non-running instance" => "reconcile a non-running instance",
                        "adopt a recovered process" => "adopt a recovered process",
                        "record recovery absence" => "record recovery absence",
                        "record recovery refusal" => "record recovery refusal",
                        _ => "perform a harness lifecycle transition",
                    },
                };
            }
        }
    }
    if let Some(reason) = message.split("harness identity mismatch: ").nth(1) {
        return HarnessLifecycleStoreError::IdentityMismatch {
            reason: reason.to_string(),
        };
    }
    if let Some(operation_id) = message
        .split("harness lifecycle operation conflict: ")
        .nth(1)
    {
        return HarnessLifecycleStoreError::OperationConflict {
            operation_id: operation_id.to_string(),
        };
    }
    if let Some(instance_id) = message.split("harness instance not found: ").nth(1) {
        return HarnessLifecycleStoreError::NotFound {
            instance_id: instance_id.to_string(),
        };
    }
    if let Some(reason) = message.split("invalid harness lifecycle input: ").nth(1) {
        return HarnessLifecycleStoreError::InvalidInput {
            reason: reason.to_string(),
        };
    }
    HarnessLifecycleStoreError::Storage(message)
}

fn corrupt(field: &str, value: impl std::fmt::Display) -> rusqlite::Error {
    rusqlite::Error::InvalidParameterName(format!("invalid harness_instance {field}: {value}"))
}

fn parse_harness(value: String) -> rusqlite::Result<LifecycleHarness> {
    LifecycleHarness::parse(&value).ok_or_else(|| corrupt("harness", value))
}

fn parse_ownership(value: String) -> rusqlite::Result<HarnessOwnership> {
    HarnessOwnership::parse(&value).ok_or_else(|| corrupt("ownership", value))
}

fn parse_adapter_class(value: String) -> rusqlite::Result<HarnessAdapterClass> {
    HarnessAdapterClass::parse(&value).ok_or_else(|| corrupt("adapter_class", value))
}

fn parse_desired(value: String) -> rusqlite::Result<DesiredHarnessState> {
    DesiredHarnessState::parse(&value).ok_or_else(|| corrupt("desired_state", value))
}

fn parse_observed(value: String) -> rusqlite::Result<ObservedHarnessState> {
    ObservedHarnessState::parse(&value).ok_or_else(|| corrupt("observed_state", value))
}

fn parse_operation_kind(value: String) -> rusqlite::Result<LifecycleOperationKind> {
    LifecycleOperationKind::parse(&value).ok_or_else(|| corrupt("operation_kind", value))
}

fn parse_failure_phase(value: String) -> rusqlite::Result<HarnessFailurePhase> {
    HarnessFailurePhase::parse(&value).ok_or_else(|| corrupt("failure_phase", value))
}

fn parse_reconcile_disposition(value: String) -> rusqlite::Result<ReconcileDisposition> {
    ReconcileDisposition::parse(&value).ok_or_else(|| corrupt("adoption_disposition", value))
}

fn parse_adoption_identity_leg(value: String) -> rusqlite::Result<AdoptionIdentityLeg> {
    AdoptionIdentityLeg::parse(&value).ok_or_else(|| corrupt("adoption_failed_identity_leg", value))
}

fn u64_from_sql(value: i64, field: &str) -> rusqlite::Result<u64> {
    u64::try_from(value).map_err(|_| corrupt(field, value))
}

fn u32_from_sql(value: i64, field: &str) -> rusqlite::Result<u32> {
    u32::try_from(value).map_err(|_| corrupt(field, value))
}

fn u16_from_sql(value: i64, field: &str) -> rusqlite::Result<u16> {
    u16::try_from(value).map_err(|_| corrupt(field, value))
}

fn paired<T>(left: Option<T>, right: Option<T>, field: &str) -> rusqlite::Result<Option<(T, T)>> {
    match (left, right) {
        (Some(left), Some(right)) => Ok(Some((left, right))),
        (None, None) => Ok(None),
        _ => Err(corrupt(field, "partial nullable pair")),
    }
}

fn row_to_instance(row: &Row<'_>) -> rusqlite::Result<HarnessInstanceRecord> {
    let operation = match (
        row.get::<_, Option<String>>("operation_id")?,
        row.get::<_, Option<String>>("operation_kind")?,
        row.get::<_, Option<i64>>("operation_recorded_at_ms")?,
    ) {
        (Some(operation_id), Some(kind), Some(recorded_at_ms)) => Some(LifecycleOperation {
            operation_id,
            kind: parse_operation_kind(kind)?,
            generation: u64_from_sql(row.get("generation")?, "generation")?,
            recorded_at_ms,
        }),
        (None, None, None) => None,
        _ => return Err(corrupt("operation", "partial operation identity")),
    };

    let port_intent = match paired(
        row.get::<_, Option<i64>>("port_intent_port")?,
        row.get::<_, Option<i64>>("port_intent_at_ms")?,
        "port_intent",
    )? {
        Some((port, recorded_at_ms)) => Some(PortIntent {
            port: u16_from_sql(port, "port_intent_port")?,
            recorded_at_ms,
        }),
        None => None,
    };

    let endpoint = match (
        row.get::<_, Option<String>>("endpoint_host")?,
        row.get::<_, Option<i64>>("endpoint_port")?,
    ) {
        (Some(host), Some(port)) => Some((host, u16_from_sql(port, "endpoint_port")?)),
        (None, None) => None,
        _ => {
            return Err(corrupt(
                "process_identity.endpoint",
                "partial nullable pair",
            ))
        }
    };
    let process_identity = match (
        row.get::<_, Option<i64>>("pid")?,
        row.get::<_, Option<i64>>("spawn_time_ms")?,
        row.get::<_, Option<Vec<u8>>>("cmdline_digest")?,
        row.get::<_, Option<i64>>("identity_persisted_at_ms")?,
    ) {
        (Some(pid), Some(spawn_time_ms), Some(cmdline_digest), Some(persisted_at_ms)) => {
            Some(ProcessIdentity {
                endpoint_host: endpoint.as_ref().map(|(host, _)| host.clone()),
                endpoint_port: endpoint.map(|(_, port)| port),
                pid: u32_from_sql(pid, "pid")?,
                spawn_time_ms,
                cmdline_digest,
                persisted_at_ms,
            })
        }
        (None, None, None, None) if endpoint.is_none() => None,
        _ => return Err(corrupt("process_identity", "partial identity")),
    };

    let session_scope = paired(
        row.get::<_, Option<String>>("session_id")?,
        row.get::<_, Option<String>>("session_directory_ref")?,
        "session_scope",
    )?
    .map(|(session_id, directory_ref)| HarnessSessionScope {
        session_id,
        directory_ref,
    });

    let last_signature = match (
        row.get::<_, Option<String>>("last_signature_phase")?,
        row.get::<_, Option<Vec<u8>>>("last_signature_prefix")?,
    ) {
        (Some(phase), Some(prefix)) => Some((parse_failure_phase(phase)?, prefix)),
        (None, None) => None,
        _ => return Err(corrupt("last_signature", "partial nullable pair")),
    };

    let last_failure = match (
        row.get::<_, Option<String>>("last_failure_phase")?,
        row.get::<_, Option<Vec<u8>>>("last_failure_prefix")?,
        row.get::<_, Option<String>>("last_failure_detail")?,
        row.get::<_, Option<i64>>("last_failure_at_ms")?,
    ) {
        (Some(phase), Some(error_prefix), Some(detail), Some(observed_at_ms)) => {
            Some(HarnessFailureEvidence {
                phase: parse_failure_phase(phase)?,
                error_prefix,
                detail,
                observed_at_ms,
            })
        }
        (None, None, None, None) => None,
        _ => return Err(corrupt("last_failure", "partial failure evidence")),
    };

    let last_adoption_refusal = match (
        row.get::<_, Option<String>>("adoption_policy_source")?,
        row.get::<_, Option<String>>("adoption_failed_identity_leg")?,
        row.get::<_, Option<String>>("adoption_disposition")?,
    ) {
        (Some(policy_source), Some(failed_leg), Some(applied_disposition)) => {
            Some(AdoptionRefusalEvidence {
                policy_source,
                failed_leg: parse_adoption_identity_leg(failed_leg)?,
                applied_disposition: parse_reconcile_disposition(applied_disposition)?,
            })
        }
        (None, None, None) => None,
        _ => {
            return Err(corrupt(
                "last_adoption_refusal",
                "partial adoption refusal evidence",
            ))
        }
    };

    Ok(HarnessInstanceRecord {
        instance_id: row.get("instance_id")?,
        harness: parse_harness(row.get("harness")?)?,
        adapter_class: parse_adapter_class(row.get("adapter_class")?)?,
        ownership: parse_ownership(row.get("ownership")?)?,
        machine_id: row.get("machine_id")?,
        work_directory: row.get("work_directory")?,
        session_scope,
        desired_state: parse_desired(row.get("desired_state")?)?,
        observed_state: parse_observed(row.get("observed_state")?)?,
        generation: u64_from_sql(row.get("generation")?, "generation")?,
        operation,
        port_intent,
        process_identity,
        restart_ledger: HarnessRestartLedger {
            restart_count: u64_from_sql(row.get("restart_count")?, "restart_count")?,
            bind_conflict_count: u32_from_sql(
                row.get("bind_conflict_count")?,
                "bind_conflict_count",
            )?,
            consecutive_probe_misses: u32_from_sql(
                row.get("consecutive_probe_misses")?,
                "consecutive_probe_misses",
            )?,
            last_probe_at_ms: row.get("last_probe_at_ms")?,
            same_signature_failures: u32_from_sql(
                row.get("same_signature_failures")?,
                "same_signature_failures",
            )?,
            last_signature,
            cooldown_key: row.get("cooldown_key")?,
            cooldown_level: u32_from_sql(row.get("cooldown_level")?, "cooldown_level")?,
            cooldown_until_ms: row.get("cooldown_until_ms")?,
        },
        last_failure,
        last_adoption_refusal,
        created_at_ms: row.get("created_at_ms")?,
        updated_at_ms: row.get("updated_at_ms")?,
        row_version: u64_from_sql(row.get("row_version")?, "row_version")?,
    })
}

fn instance_tx(
    tx: &Transaction<'_>,
    instance_id: &str,
) -> rusqlite::Result<Option<HarnessInstanceRecord>> {
    tx.query_row(
        &format!("SELECT {INSTANCE_COLUMNS} FROM harness_instance WHERE instance_id = ?1"),
        params![instance_id],
        row_to_instance,
    )
    .optional()
}

fn required_instance_tx(
    tx: &Transaction<'_>,
    instance_id: &str,
) -> HarnessLifecycleStoreResult<HarnessInstanceRecord> {
    instance_tx(tx, instance_id)
        .map_err(storage)?
        .ok_or_else(|| HarnessLifecycleStoreError::NotFound {
            instance_id: instance_id.to_string(),
        })
}

fn check_nonempty(value: &str, field: &str) -> HarnessLifecycleStoreResult<()> {
    (!value.is_empty())
        .then_some(())
        .ok_or_else(|| HarnessLifecycleStoreError::InvalidInput {
            reason: format!("{field} must be non-empty"),
        })
}

fn check_timestamp(value: i64, field: &str) -> HarnessLifecycleStoreResult<()> {
    (value >= 0)
        .then_some(())
        .ok_or_else(|| HarnessLifecycleStoreError::InvalidInput {
            reason: format!("{field} must be non-negative"),
        })
}

fn validate_scope(scope: &Option<HarnessSessionScope>) -> HarnessLifecycleStoreResult<()> {
    if let Some(scope) = scope {
        check_nonempty(&scope.session_id, "session_scope.session_id")?;
        check_nonempty(&scope.directory_ref, "session_scope.directory_ref")?;
    }
    Ok(())
}

fn validate_create(input: &CreateHarnessInstanceInput) -> HarnessLifecycleStoreResult<()> {
    check_nonempty(&input.instance_id, "instance_id")?;
    check_nonempty(&input.machine_id, "machine_id")?;
    check_nonempty(&input.work_directory, "work_directory")?;
    check_timestamp(input.created_at_ms, "created_at_ms")?;
    validate_scope(&input.session_scope)?;
    if input.ownership == HarnessOwnership::Owned && input.harness == LifecycleHarness::Broca {
        return Err(HarnessLifecycleStoreError::InvalidInput {
            reason: "broca is subc-supervised and cannot be prefrontal-owned".to_string(),
        });
    }
    if input.ownership == HarnessOwnership::Owned
        && input.harness == LifecycleHarness::Opencode
        && input.adapter_class != HarnessAdapterClass::TcpServer
    {
        return Err(HarnessLifecycleStoreError::InvalidInput {
            reason: "owned opencode uses the TCP server adapter class".to_string(),
        });
    }
    if input.ownership == HarnessOwnership::Owned
        && input.harness == LifecycleHarness::Pi
        && input.adapter_class != HarnessAdapterClass::Stdio
    {
        return Err(HarnessLifecycleStoreError::InvalidInput {
            reason: "owned pi uses the stdio adapter class".to_string(),
        });
    }
    if input.ownership == HarnessOwnership::Owned
        && input.harness == LifecycleHarness::Pi
        && input.session_scope.is_none()
    {
        return Err(HarnessLifecycleStoreError::InvalidInput {
            reason: "owned pi instances require a session scope".to_string(),
        });
    }
    if input
        .cooldown_key
        .as_deref()
        .is_some_and(|key| key.is_empty())
    {
        return Err(HarnessLifecycleStoreError::InvalidInput {
            reason: "cooldown_key must be non-empty when supplied".to_string(),
        });
    }
    Ok(())
}

fn validate_identity(
    adapter_class: HarnessAdapterClass,
    identity: &ProcessIdentity,
) -> HarnessLifecycleStoreResult<()> {
    match (
        adapter_class,
        &identity.endpoint_host,
        identity.endpoint_port,
    ) {
        (HarnessAdapterClass::TcpServer, Some(host), Some(port))
            if !host.is_empty() && port != 0 => {}
        (HarnessAdapterClass::TcpServer, _, _) => {
            return Err(HarnessLifecycleStoreError::InvalidInput {
                reason: "TCP adapter identity requires a non-empty endpoint host and non-zero port"
                    .to_string(),
            });
        }
        (HarnessAdapterClass::Stdio, None, None) => {}
        (HarnessAdapterClass::Stdio, _, _) => {
            return Err(HarnessLifecycleStoreError::InvalidInput {
                reason: "stdio adapter identity must keep endpoint host and port absent"
                    .to_string(),
            });
        }
    }
    (identity.pid != 0)
        .then_some(())
        .ok_or_else(|| HarnessLifecycleStoreError::InvalidInput {
            reason: "identity.pid must be non-zero".to_string(),
        })?;
    check_timestamp(identity.spawn_time_ms, "identity.spawn_time_ms")?;
    check_timestamp(identity.persisted_at_ms, "identity.persisted_at_ms")?;
    (!identity.cmdline_digest.is_empty())
        .then_some(())
        .ok_or_else(|| HarnessLifecycleStoreError::InvalidInput {
            reason: "identity.cmdline_digest must be non-empty".to_string(),
        })
}

fn ensure_owned(record: &HarnessInstanceRecord) -> HarnessLifecycleStoreResult<()> {
    (record.ownership == HarnessOwnership::Owned)
        .then_some(())
        .ok_or_else(|| HarnessLifecycleStoreError::InvalidInput {
            reason: "attached harness records do not accept lifecycle effects".to_string(),
        })
}

fn require_generation(
    record: &HarnessInstanceRecord,
    expected_generation: u64,
) -> HarnessLifecycleStoreResult<()> {
    (record.generation == expected_generation)
        .then_some(())
        .ok_or(HarnessLifecycleStoreError::GenerationMismatch {
            expected: expected_generation,
            current: record.generation,
        })
}

fn require_operation(
    record: &HarnessInstanceRecord,
    operation_id: &str,
    expected_generation: u64,
) -> HarnessLifecycleStoreResult<LifecycleOperation> {
    check_nonempty(operation_id, "operation_id")?;
    require_generation(record, expected_generation)?;
    let operation =
        record
            .operation
            .clone()
            .ok_or_else(|| HarnessLifecycleStoreError::OperationConflict {
                operation_id: operation_id.to_string(),
            })?;
    (operation.operation_id == operation_id)
        .then_some(operation)
        .ok_or_else(|| HarnessLifecycleStoreError::OperationConflict {
            operation_id: operation_id.to_string(),
        })
}

/// Writes the instance row and appends one transition to the audit history.
fn write_instance_tx(
    tx: &Transaction<'_>,
    record: &mut HarnessInstanceRecord,
    previous_state: Option<ObservedHarnessState>,
    detail: Option<&str>,
) -> HarnessLifecycleStoreResult<()> {
    update_instance_row_tx(tx, record)?;
    let operation = record.operation.as_ref();
    tx.execute(
        "INSERT INTO harness_instance_transition
             (instance_id, generation, operation_id, operation_kind, from_state, to_state,
              detail, observed_at_ms)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
        params![
            record.instance_id,
            i64::try_from(record.generation)
                .map_err(|_| storage("generation exceeds SQLite integer range"))?,
            operation.map(|operation| &operation.operation_id),
            operation.map(|operation| operation.kind.as_str()),
            previous_state.map(ObservedHarnessState::as_str),
            record.observed_state.as_str(),
            detail,
            record.updated_at_ms,
        ],
    )
    .map_err(storage)?;
    Ok(())
}

/// Writes the instance row alone. The transition history records lifecycle
/// changes; a successful probe of an instance that was already ready with no
/// misses changes nothing but the probe timestamp, and appending it grew the
/// history by one permanent row per probe interval for as long as an
/// instance stayed healthy.
fn update_instance_row_tx(
    tx: &Transaction<'_>,
    record: &mut HarnessInstanceRecord,
) -> HarnessLifecycleStoreResult<()> {
    let operation = record.operation.as_ref();
    let port_intent = record.port_intent.as_ref();
    let identity = record.process_identity.as_ref();
    let signature = record.restart_ledger.last_signature.as_ref();
    let failure = record.last_failure.as_ref();
    let adoption_refusal = record.last_adoption_refusal.as_ref();
    let row_version = i64::try_from(record.row_version).map_err(|_| {
        HarnessLifecycleStoreError::InvalidInput {
            reason: "row_version exceeds SQLite integer range".to_string(),
        }
    })?;
    let changed = tx
        .execute(
            "UPDATE harness_instance SET
                harness = ?1, ownership = ?2, machine_id = ?3, work_directory = ?4,
                session_id = ?5, session_directory_ref = ?6, desired_state = ?7,
                observed_state = ?8, generation = ?9, operation_id = ?10,
                operation_kind = ?11, operation_recorded_at_ms = ?12,
                port_intent_port = ?13, port_intent_at_ms = ?14, endpoint_host = ?15,
                endpoint_port = ?16, pid = ?17, spawn_time_ms = ?18, cmdline_digest = ?19,
                identity_persisted_at_ms = ?20, restart_count = ?21,
                bind_conflict_count = ?22, consecutive_probe_misses = ?23,
                last_probe_at_ms = ?24, same_signature_failures = ?25,
                last_signature_phase = ?26, last_signature_prefix = ?27,
                last_failure_phase = ?28, last_failure_prefix = ?29,
                last_failure_detail = ?30, last_failure_at_ms = ?31,
                cooldown_key = ?32, cooldown_level = ?33, cooldown_until_ms = ?34,
                adoption_policy_source = ?35, adoption_failed_identity_leg = ?36,
                adoption_disposition = ?37, updated_at_ms = ?38, row_version = row_version + 1
              WHERE instance_id = ?39 AND row_version = ?40",
            params![
                record.harness.as_str(),
                record.ownership.as_str(),
                record.machine_id,
                record.work_directory,
                record.session_scope.as_ref().map(|scope| &scope.session_id),
                record
                    .session_scope
                    .as_ref()
                    .map(|scope| &scope.directory_ref),
                record.desired_state.as_str(),
                record.observed_state.as_str(),
                i64::try_from(record.generation)
                    .map_err(|_| storage("generation exceeds SQLite integer range"))?,
                operation.map(|operation| &operation.operation_id),
                operation.map(|operation| operation.kind.as_str()),
                operation.map(|operation| operation.recorded_at_ms),
                port_intent.map(|intent| i64::from(intent.port)),
                port_intent.map(|intent| intent.recorded_at_ms),
                identity.and_then(|identity| identity.endpoint_host.as_deref()),
                identity.and_then(|identity| identity.endpoint_port.map(i64::from)),
                identity.map(|identity| i64::from(identity.pid)),
                identity.map(|identity| identity.spawn_time_ms),
                identity.map(|identity| &identity.cmdline_digest),
                identity.map(|identity| identity.persisted_at_ms),
                i64::try_from(record.restart_ledger.restart_count)
                    .map_err(|_| storage("restart_count exceeds SQLite integer range"))?,
                i64::from(record.restart_ledger.bind_conflict_count),
                i64::from(record.restart_ledger.consecutive_probe_misses),
                record.restart_ledger.last_probe_at_ms,
                i64::from(record.restart_ledger.same_signature_failures),
                signature.map(|(phase, _)| phase.as_str()),
                signature.map(|(_, prefix)| prefix),
                failure.map(|failure| failure.phase.as_str()),
                failure.map(|failure| &failure.error_prefix),
                failure.map(|failure| &failure.detail),
                failure.map(|failure| failure.observed_at_ms),
                record.restart_ledger.cooldown_key,
                i64::from(record.restart_ledger.cooldown_level),
                record.restart_ledger.cooldown_until_ms,
                adoption_refusal.map(|evidence| &evidence.policy_source),
                adoption_refusal.map(|evidence| evidence.failed_leg.as_str()),
                adoption_refusal.map(|evidence| evidence.applied_disposition.as_str()),
                record.updated_at_ms,
                record.instance_id,
                row_version,
            ],
        )
        .map_err(storage)?;
    if changed != 1 {
        return Err(HarnessLifecycleStoreError::Storage(
            "harness lifecycle concurrent write lost".to_string(),
        ));
    }
    record.row_version = record.row_version.saturating_add(1);
    Ok(())
}

fn instance_outcome(existing: bool, record: HarnessInstanceRecord) -> HarnessInstanceWriteOutcome {
    if existing {
        HarnessInstanceWriteOutcome::Existing(record)
    } else {
        HarnessInstanceWriteOutcome::Applied(record)
    }
}

fn same_identity(left: &ProcessIdentity, right: &ProcessIdentity) -> bool {
    left.endpoint_host == right.endpoint_host
        && left.endpoint_port == right.endpoint_port
        && left.pid == right.pid
        && left.spawn_time_ms == right.spawn_time_ms
        && left.cmdline_digest == right.cmdline_digest
}

fn set_identity(
    record: &mut HarnessInstanceRecord,
    identity: ProcessIdentity,
) -> HarnessLifecycleStoreResult<()> {
    validate_identity(record.adapter_class, &identity)?;
    if record.adapter_class == HarnessAdapterClass::TcpServer {
        let intent = record.port_intent.as_ref().ok_or_else(|| {
            HarnessLifecycleStoreError::IdentityMismatch {
                reason: "no durable port intent exists".to_string(),
            }
        })?;
        if Some(intent.port) != identity.endpoint_port {
            return Err(HarnessLifecycleStoreError::IdentityMismatch {
                reason: format!(
                    "identity port {:?} differs from durable port intent {}",
                    identity.endpoint_port, intent.port
                ),
            });
        }
    } else if record.port_intent.is_some() {
        return Err(HarnessLifecycleStoreError::IdentityMismatch {
            reason: "stdio process identity must not carry a port intent".to_string(),
        });
    }
    record.process_identity = Some(identity);
    record.observed_state = ObservedHarnessState::IdentityPersisted;
    Ok(())
}

fn cooldown_deadline(now_ms: i64, level: u32) -> i64 {
    let multiplier = 1_i64 << level.min(31);
    now_ms.saturating_add(
        FAILURE_BACKOFF_INITIAL_MS
            .saturating_mul(multiplier)
            .min(FAILURE_BACKOFF_MAX_MS),
    )
}

impl HarnessLifecycleStore for AlfonsoCoreStore {
    fn create_harness_instance(
        &self,
        input: &CreateHarnessInstanceInput,
    ) -> HarnessLifecycleStoreResult<HarnessInstanceWriteOutcome> {
        validate_create(input)?;
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            if let Some(existing) = instance_tx(&tx, &input.instance_id)? {
                let same = existing.harness == input.harness
                    && existing.adapter_class == input.adapter_class
                    && existing.ownership == input.ownership
                    && existing.machine_id == input.machine_id
                    && existing.work_directory == input.work_directory
                    && existing.session_scope == input.session_scope
                    && existing.restart_ledger.cooldown_key == input.cooldown_key;
                if same {
                    tx.commit_input()?;
                    return Ok(instance_outcome(true, existing));
                }
                return Err(rusqlite::Error::InvalidParameterName(format!(
                    "harness lifecycle create conflict for {}",
                    input.instance_id
                )));
            }
            tx.execute(
                "INSERT INTO harness_instance
                   (instance_id, harness, adapter_class, ownership, machine_id, work_directory, session_id,
                    session_directory_ref, desired_state, observed_state, generation, cooldown_key,
                    created_at_ms, updated_at_ms, row_version)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, 'stopped', 'stopped', 0, ?9, ?10, ?10, 0)",
                params![
                    input.instance_id,
                    input.harness.as_str(),
                    input.adapter_class.as_str(),
                    input.ownership.as_str(),
                    input.machine_id,
                    input.work_directory,
                    input.session_scope.as_ref().map(|scope| &scope.session_id),
                    input
                        .session_scope
                        .as_ref()
                        .map(|scope| &scope.directory_ref),
                    input.cooldown_key,
                    input.created_at_ms,
                ],
            )?;
            let mut created = instance_tx(&tx, &input.instance_id)?
                .ok_or_else(|| rusqlite::Error::QueryReturnedNoRows)?;
            tx.execute(
                "INSERT INTO harness_instance_transition
                   (instance_id, generation, to_state, detail, observed_at_ms)
                 VALUES (?1, 0, 'stopped', 'created', ?2)",
                params![input.instance_id, input.created_at_ms],
            )?;
            created.row_version = 0;
            tx.commit_input()?;
            Ok(instance_outcome(false, created))
        })
        .map_err(storage)
    }

    fn harness_instance(
        &self,
        instance_id: &str,
    ) -> HarnessLifecycleStoreResult<Option<HarnessInstanceRecord>> {
        self.with_conn(|conn| {
            conn.query_row(
                &format!("SELECT {INSTANCE_COLUMNS} FROM harness_instance WHERE instance_id = ?1"),
                params![instance_id],
                row_to_instance,
            )
            .optional()
        })
        .map_err(storage)
    }

    fn list_owned_harness_instances_for_recovery(
        &self,
    ) -> HarnessLifecycleStoreResult<Vec<HarnessInstanceRecord>> {
        self.with_conn(|conn| {
            let mut statement = conn.prepare(&format!(
                "SELECT {INSTANCE_COLUMNS} FROM harness_instance
                   WHERE ownership = 'owned' AND observed_state != 'stopped'
                   ORDER BY machine_id, harness, instance_id"
            ))?;
            let rows = statement
                .query_map([], row_to_instance)?
                .collect::<rusqlite::Result<Vec<_>>>();
            rows
        })
        .map_err(storage)
    }

    fn list_ready_owned_harness_instances(
        &self,
        machine_id: &str,
        harness: LifecycleHarness,
    ) -> HarnessLifecycleStoreResult<Vec<HarnessInstanceRecord>> {
        self.with_conn(|conn| {
            let mut statement = conn.prepare(&format!(
                "SELECT {INSTANCE_COLUMNS} FROM harness_instance
                   WHERE ownership = 'owned' AND desired_state = 'running'
                      AND observed_state = 'ready' AND identity_persisted_at_ms IS NOT NULL
                      AND pid IS NOT NULL AND spawn_time_ms IS NOT NULL AND cmdline_digest IS NOT NULL
                      AND (
                        (adapter_class = 'tcp_server' AND endpoint_host IS NOT NULL
                         AND endpoint_port IS NOT NULL AND port_intent_port IS NOT NULL)
                        OR
                        (adapter_class = 'stdio' AND endpoint_host IS NULL
                         AND endpoint_port IS NULL AND port_intent_port IS NULL)
                      )
                      AND machine_id = ?1 AND harness = ?2
                   ORDER BY instance_id"
            ))?;
            let rows = statement
                .query_map(params![machine_id, harness.as_str()], row_to_instance)?
                .collect::<rusqlite::Result<Vec<_>>>();
            rows
        })
        .map_err(storage)
    }

    fn record_port_intent(
        &self,
        input: &RecordPortIntentInput,
    ) -> HarnessLifecycleStoreResult<HarnessInstanceWriteOutcome> {
        check_nonempty(&input.operation_id, "operation_id")?;
        check_timestamp(input.recorded_at_ms, "recorded_at_ms")?;
        if input.port == 0 {
            return Err(HarnessLifecycleStoreError::InvalidInput {
                reason: "port intent must use a concrete non-zero port".to_string(),
            });
        }
        if !matches!(
            input.operation_kind,
            LifecycleOperationKind::Spawn | LifecycleOperationKind::Restart
        ) {
            return Err(HarnessLifecycleStoreError::InvalidInput {
                reason: "port intent requires a spawn or restart operation".to_string(),
            });
        }
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let mut record = required_instance_tx(&tx, &input.instance_id)
                .map_err(|error| rusqlite::Error::InvalidParameterName(error.to_string()))?;
            ensure_owned(&record)
                .map_err(|error| rusqlite::Error::InvalidParameterName(error.to_string()))?;
            if record.adapter_class != HarnessAdapterClass::TcpServer {
                return Err(rusqlite::Error::InvalidParameterName(
                    HarnessLifecycleStoreError::InvalidInput {
                        reason: "port intent is only valid for TCP server adapters".to_string(),
                    }
                    .to_string(),
                ));
            }
            if let Some(operation) = &record.operation {
                if operation.operation_id == input.operation_id {
                    let expected_next = input.expected_generation.checked_add(1);
                    let same = expected_next == Some(record.generation)
                        && operation.kind == input.operation_kind
                        && record.port_intent.as_ref().map(|intent| intent.port)
                            == Some(input.port);
                    if same {
                        tx.commit_input()?;
                        return Ok(instance_outcome(true, record));
                    }
                    return Err(rusqlite::Error::InvalidParameterName(format!(
                        "harness lifecycle operation conflict: {}",
                        input.operation_id
                    )));
                }
            }
            require_generation(&record, input.expected_generation)
                .map_err(|error| rusqlite::Error::InvalidParameterName(error.to_string()))?;
            match record.observed_state {
                ObservedHarnessState::Stopped => {}
                ObservedHarnessState::Dead if record.process_identity.is_none() => {}
                ObservedHarnessState::GiveUp if record.process_identity.is_none() => {
                    let Some(until_ms) = record.restart_ledger.cooldown_until_ms else {
                        return Err(rusqlite::Error::InvalidParameterName(
                            HarnessLifecycleStoreError::InvalidTransition {
                                from: ObservedHarnessState::GiveUp,
                                action: "record a new port intent",
                            }
                            .to_string(),
                        ));
                    };
                    if input.recorded_at_ms < until_ms {
                        return Err(rusqlite::Error::InvalidParameterName(
                            HarnessLifecycleStoreError::CoolingDown { until_ms }.to_string(),
                        ));
                    }
                }
                state => {
                    return Err(rusqlite::Error::InvalidParameterName(
                        HarnessLifecycleStoreError::InvalidTransition {
                            from: state,
                            action: "record a new port intent",
                        }
                        .to_string(),
                    ));
                }
            }
            let next_generation = input.expected_generation.checked_add(1).ok_or_else(|| {
                rusqlite::Error::InvalidParameterName("harness generation exhausted".to_string())
            })?;
            let previous_state = record.observed_state;
            record.desired_state = DesiredHarnessState::Running;
            record.observed_state = ObservedHarnessState::PortIntent;
            record.generation = next_generation;
            record.operation = Some(LifecycleOperation {
                operation_id: input.operation_id.clone(),
                kind: input.operation_kind,
                generation: next_generation,
                recorded_at_ms: input.recorded_at_ms,
            });
            record.port_intent = Some(PortIntent {
                port: input.port,
                recorded_at_ms: input.recorded_at_ms,
            });
            record.process_identity = None;
            record.last_adoption_refusal = None;
            record.restart_ledger.consecutive_probe_misses = 0;
            record.restart_ledger.last_probe_at_ms = None;
            record.restart_ledger.cooldown_until_ms = None;
            record.updated_at_ms = input.recorded_at_ms;
            write_instance_tx(&tx, &mut record, Some(previous_state), Some("port_intent"))
                .map_err(|error| rusqlite::Error::InvalidParameterName(error.to_string()))?;
            tx.commit_input()?;
            Ok(instance_outcome(false, record))
        })
        .map_err(storage)
    }

    fn record_stdio_spawn_intent(
        &self,
        input: &RecordStdioSpawnIntentInput,
    ) -> HarnessLifecycleStoreResult<HarnessInstanceWriteOutcome> {
        check_nonempty(&input.operation_id, "operation_id")?;
        check_timestamp(input.recorded_at_ms, "recorded_at_ms")?;
        if !matches!(
            input.operation_kind,
            LifecycleOperationKind::Spawn | LifecycleOperationKind::Restart
        ) {
            return Err(HarnessLifecycleStoreError::InvalidInput {
                reason: "stdio spawn intent requires a spawn or restart operation".to_string(),
            });
        }
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let mut record = required_instance_tx(&tx, &input.instance_id)
                .map_err(|error| rusqlite::Error::InvalidParameterName(error.to_string()))?;
            ensure_owned(&record)
                .map_err(|error| rusqlite::Error::InvalidParameterName(error.to_string()))?;
            if record.adapter_class != HarnessAdapterClass::Stdio {
                return Err(rusqlite::Error::InvalidParameterName(
                    HarnessLifecycleStoreError::InvalidInput {
                        reason: "stdio spawn intent is only valid for stdio adapters".to_string(),
                    }
                    .to_string(),
                ));
            }
            if let Some(operation) = &record.operation {
                if operation.operation_id == input.operation_id {
                    let expected_next = input.expected_generation.checked_add(1);
                    let same = expected_next == Some(record.generation)
                        && operation.kind == input.operation_kind
                        && record.port_intent.is_none();
                    if same {
                        tx.commit_input()?;
                        return Ok(instance_outcome(true, record));
                    }
                    return Err(rusqlite::Error::InvalidParameterName(format!(
                        "harness lifecycle operation conflict: {}",
                        input.operation_id
                    )));
                }
            }
            require_generation(&record, input.expected_generation)
                .map_err(|error| rusqlite::Error::InvalidParameterName(error.to_string()))?;
            match record.observed_state {
                ObservedHarnessState::Stopped => {}
                ObservedHarnessState::Dead if record.process_identity.is_none() => {}
                ObservedHarnessState::GiveUp if record.process_identity.is_none() => {
                    let Some(until_ms) = record.restart_ledger.cooldown_until_ms else {
                        return Err(rusqlite::Error::InvalidParameterName(
                            HarnessLifecycleStoreError::InvalidTransition {
                                from: ObservedHarnessState::GiveUp,
                                action: "record a new stdio spawn intent",
                            }
                            .to_string(),
                        ));
                    };
                    if input.recorded_at_ms < until_ms {
                        return Err(rusqlite::Error::InvalidParameterName(
                            HarnessLifecycleStoreError::CoolingDown { until_ms }.to_string(),
                        ));
                    }
                }
                state => {
                    return Err(rusqlite::Error::InvalidParameterName(
                        HarnessLifecycleStoreError::InvalidTransition {
                            from: state,
                            action: "record a new stdio spawn intent",
                        }
                        .to_string(),
                    ));
                }
            }
            let next_generation = input.expected_generation.checked_add(1).ok_or_else(|| {
                rusqlite::Error::InvalidParameterName("harness generation exhausted".to_string())
            })?;
            let previous_state = record.observed_state;
            record.desired_state = DesiredHarnessState::Running;
            record.observed_state = ObservedHarnessState::StdioSpawnIntent;
            record.generation = next_generation;
            record.operation = Some(LifecycleOperation {
                operation_id: input.operation_id.clone(),
                kind: input.operation_kind,
                generation: next_generation,
                recorded_at_ms: input.recorded_at_ms,
            });
            record.port_intent = None;
            record.process_identity = None;
            record.last_adoption_refusal = None;
            record.restart_ledger.consecutive_probe_misses = 0;
            record.restart_ledger.last_probe_at_ms = None;
            record.restart_ledger.cooldown_until_ms = None;
            record.updated_at_ms = input.recorded_at_ms;
            write_instance_tx(
                &tx,
                &mut record,
                Some(previous_state),
                Some("stdio_spawn_intent"),
            )
            .map_err(|error| rusqlite::Error::InvalidParameterName(error.to_string()))?;
            tx.commit_input()?;
            Ok(instance_outcome(false, record))
        })
        .map_err(storage)
    }

    fn record_process_identity(
        &self,
        input: &RecordProcessIdentityInput,
    ) -> HarnessLifecycleStoreResult<HarnessInstanceWriteOutcome> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let mut record = required_instance_tx(&tx, &input.instance_id)
                .map_err(|error| rusqlite::Error::InvalidParameterName(error.to_string()))?;
            ensure_owned(&record)
                .map_err(|error| rusqlite::Error::InvalidParameterName(error.to_string()))?;
            require_operation(&record, &input.operation_id, input.expected_generation)
                .map_err(|error| rusqlite::Error::InvalidParameterName(error.to_string()))?;
            validate_identity(record.adapter_class, &input.identity)
                .map_err(|error| rusqlite::Error::InvalidParameterName(error.to_string()))?;
            if let Some(existing) = &record.process_identity {
                if same_identity(existing, &input.identity)
                    && matches!(
                        record.observed_state,
                        ObservedHarnessState::IdentityPersisted | ObservedHarnessState::Ready
                    )
                {
                    tx.commit_input()?;
                    return Ok(instance_outcome(true, record));
                }
                return Err(rusqlite::Error::InvalidParameterName(
                    HarnessLifecycleStoreError::IdentityMismatch {
                        reason: "a different complete identity is already durable".to_string(),
                    }
                    .to_string(),
                ));
            }
            if !matches!(
                (record.adapter_class, record.observed_state),
                (
                    HarnessAdapterClass::TcpServer,
                    ObservedHarnessState::PortIntent
                ) | (
                    HarnessAdapterClass::Stdio,
                    ObservedHarnessState::StdioSpawnIntent
                )
            ) {
                return Err(rusqlite::Error::InvalidParameterName(
                    HarnessLifecycleStoreError::InvalidTransition {
                        from: record.observed_state,
                        action: "persist process identity",
                    }
                    .to_string(),
                ));
            }
            let previous_state = record.observed_state;
            set_identity(&mut record, input.identity.clone())
                .map_err(|error| rusqlite::Error::InvalidParameterName(error.to_string()))?;
            record.updated_at_ms = input.identity.persisted_at_ms;
            write_instance_tx(
                &tx,
                &mut record,
                Some(previous_state),
                Some("identity_persisted"),
            )
            .map_err(|error| rusqlite::Error::InvalidParameterName(error.to_string()))?;
            tx.commit_input()?;
            Ok(instance_outcome(false, record))
        })
        .map_err(storage)
    }

    fn mark_harness_healthy(
        &self,
        input: &MarkHarnessHealthyInput,
    ) -> HarnessLifecycleStoreResult<HarnessInstanceWriteOutcome> {
        check_timestamp(input.observed_at_ms, "observed_at_ms")?;
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let mut record = required_instance_tx(&tx, &input.instance_id)
                .map_err(|error| rusqlite::Error::InvalidParameterName(error.to_string()))?;
            ensure_owned(&record)
                .map_err(|error| rusqlite::Error::InvalidParameterName(error.to_string()))?;
            require_operation(&record, &input.operation_id, input.expected_generation)
                .map_err(|error| rusqlite::Error::InvalidParameterName(error.to_string()))?;
            let first_healthy_probe = record.observed_state != ObservedHarnessState::Ready;
            if first_healthy_probe
                && (record.observed_state != ObservedHarnessState::IdentityPersisted
                    || record.process_identity.is_none())
            {
                return Err(rusqlite::Error::InvalidParameterName(
                    HarnessLifecycleStoreError::InvalidTransition {
                        from: record.observed_state,
                        action: "mark harness healthy",
                    }
                    .to_string(),
                ));
            }
            if !first_healthy_probe
                && record.restart_ledger.last_probe_at_ms == Some(input.observed_at_ms)
            {
                tx.commit_input()?;
                return Ok(instance_outcome(true, record));
            }
            let previous_state = record.observed_state;
            let unchanged_observation = !first_healthy_probe
                && previous_state == ObservedHarnessState::Ready
                && record.restart_ledger.consecutive_probe_misses == 0;
            record.observed_state = ObservedHarnessState::Ready;
            record.restart_ledger.consecutive_probe_misses = 0;
            record.restart_ledger.last_probe_at_ms = Some(input.observed_at_ms);
            if first_healthy_probe {
                // A newly spawned generation has passed its first healthy probe.
                // This is the only point that clears both lifecycle signatures and
                // the linked route-failure cooldown progression.
                record.restart_ledger.same_signature_failures = 0;
                record.restart_ledger.last_signature = None;
                record.restart_ledger.bind_conflict_count = 0;
                record.restart_ledger.cooldown_level = 0;
                record.restart_ledger.cooldown_until_ms = None;
            }
            record.updated_at_ms = input.observed_at_ms;
            if unchanged_observation {
                update_instance_row_tx(&tx, &mut record)
            } else {
                write_instance_tx(
                    &tx,
                    &mut record,
                    Some(previous_state),
                    Some(if first_healthy_probe {
                        "first_healthy_probe"
                    } else {
                        "healthy_probe"
                    }),
                )
            }
            .map_err(|error| rusqlite::Error::InvalidParameterName(error.to_string()))?;
            tx.commit_input()?;
            Ok(instance_outcome(false, record))
        })
        .map_err(storage)
    }

    fn record_harness_probe_miss(
        &self,
        input: &RecordHarnessProbeMissInput,
    ) -> HarnessLifecycleStoreResult<HarnessInstanceWriteOutcome> {
        check_nonempty(&input.operation_id, "operation_id")?;
        check_nonempty(&input.detail, "probe miss detail")?;
        check_timestamp(input.observed_at_ms, "observed_at_ms")?;
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let mut record = required_instance_tx(&tx, &input.instance_id)
                .map_err(|error| rusqlite::Error::InvalidParameterName(error.to_string()))?;
            ensure_owned(&record)
                .map_err(|error| rusqlite::Error::InvalidParameterName(error.to_string()))?;
            require_operation(&record, &input.operation_id, input.expected_generation)
                .map_err(|error| rusqlite::Error::InvalidParameterName(error.to_string()))?;
            if record.observed_state != ObservedHarnessState::Ready {
                return Err(rusqlite::Error::InvalidParameterName(
                    HarnessLifecycleStoreError::InvalidTransition {
                        from: record.observed_state,
                        action: "record a health probe miss",
                    }
                    .to_string(),
                ));
            }
            let previous_state = record.observed_state;
            record.restart_ledger.consecutive_probe_misses = record
                .restart_ledger
                .consecutive_probe_misses
                .saturating_add(1);
            record.restart_ledger.last_probe_at_ms = Some(input.observed_at_ms);
            if record.restart_ledger.consecutive_probe_misses >= HEALTH_PROBE_MISS_THRESHOLD {
                record.observed_state = ObservedHarnessState::Dead;
            }
            record.updated_at_ms = input.observed_at_ms;
            let transition_detail = if record.observed_state == ObservedHarnessState::Dead {
                "health_probe_dead"
            } else {
                "health_probe_missed"
            };
            write_instance_tx(
                &tx,
                &mut record,
                Some(previous_state),
                Some(transition_detail),
            )
            .map_err(|error| rusqlite::Error::InvalidParameterName(error.to_string()))?;
            tx.commit_input()?;
            Ok(instance_outcome(false, record))
        })
        .map_err(storage)
    }

    fn record_harness_failure(
        &self,
        input: &RecordHarnessFailureInput,
    ) -> HarnessLifecycleStoreResult<HarnessFailureOutcome> {
        check_nonempty(&input.operation_id, "operation_id")?;
        check_nonempty(&input.detail, "failure detail")?;
        check_timestamp(input.observed_at_ms, "observed_at_ms")?;
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let mut record = required_instance_tx(&tx, &input.instance_id)
                .map_err(|error| rusqlite::Error::InvalidParameterName(error.to_string()))?;
            ensure_owned(&record)
                .map_err(|error| rusqlite::Error::InvalidParameterName(error.to_string()))?;
            require_operation(&record, &input.operation_id, input.expected_generation)
                .map_err(|error| rusqlite::Error::InvalidParameterName(error.to_string()))?;
            if matches!(
                record.observed_state,
                ObservedHarnessState::Stopped
                    | ObservedHarnessState::Stopping
                    | ObservedHarnessState::Orphaned
            ) {
                return Err(rusqlite::Error::InvalidParameterName(
                    HarnessLifecycleStoreError::InvalidTransition {
                        from: record.observed_state,
                        action: "record a lifecycle failure",
                    }
                    .to_string(),
                ));
            }
            if input.phase == HarnessFailurePhase::HealthProbe
                && record.restart_ledger.consecutive_probe_misses < HEALTH_PROBE_MISS_THRESHOLD
            {
                return Err(rusqlite::Error::InvalidParameterName(
                    HarnessLifecycleStoreError::InvalidInput {
                        reason: format!(
                            "health probe failure requires {HEALTH_PROBE_MISS_THRESHOLD} consecutive misses"
                        ),
                    }
                    .to_string(),
                ));
            }
            let evidence = HarnessFailureEvidence::from_detail(
                input.phase,
                input.detail.clone(),
                input.observed_at_ms,
            );
            if input.phase == HarnessFailurePhase::BindConflict {
                let previous_state = record.observed_state;
                record.restart_ledger.bind_conflict_count =
                    record.restart_ledger.bind_conflict_count.saturating_add(1);
                let exhausted =
                    record.restart_ledger.bind_conflict_count >= BIND_CONFLICT_RETRY_LIMIT;
                record.observed_state = if exhausted {
                    ObservedHarnessState::GiveUp
                } else {
                    ObservedHarnessState::Dead
                };
                // A raced port is not a process crash: preserve the signature
                // ledger and route cooldown unchanged, but retain the observed
                // bind-conflict evidence for the bounded retry decision.
                record.last_failure = Some(evidence);
                record.updated_at_ms = input.observed_at_ms;
                write_instance_tx(
                    &tx,
                    &mut record,
                    Some(previous_state),
                    Some(if exhausted {
                        "bind_conflict_exhausted"
                    } else {
                        "bind_conflict_retry_scheduled"
                    }),
                )
                .map_err(|error| rusqlite::Error::InvalidParameterName(error.to_string()))?;
                tx.commit_input()?;
                let write = instance_outcome(false, record);
                return Ok(if exhausted {
                    HarnessFailureOutcome::GaveUp(write)
                } else {
                    HarnessFailureOutcome::RetryScheduled(write)
                });
            }
            let same_signature =
                record
                    .restart_ledger
                    .last_signature
                    .as_ref()
                    .is_some_and(|(phase, prefix)| {
                        *phase == evidence.phase && *prefix == evidence.error_prefix
                    });
            let same_signature_failures = if same_signature {
                record
                    .restart_ledger
                    .same_signature_failures
                    .saturating_add(1)
            } else {
                1
            };
            let gave_up = input.terminal || same_signature_failures >= 2;
            let previous_state = record.observed_state;
            record.restart_ledger.restart_count =
                record.restart_ledger.restart_count.saturating_add(1);
            record.restart_ledger.same_signature_failures = same_signature_failures;
            record.restart_ledger.last_signature =
                Some((evidence.phase, evidence.error_prefix.clone()));
            record.last_failure = Some(evidence);
            if gave_up {
                record.observed_state = ObservedHarnessState::GiveUp;
                record.restart_ledger.cooldown_until_ms = Some(cooldown_deadline(
                    input.observed_at_ms,
                    record.restart_ledger.cooldown_level,
                ));
                record.restart_ledger.cooldown_level =
                    record.restart_ledger.cooldown_level.saturating_add(1);
            } else {
                record.observed_state = ObservedHarnessState::Dead;
            }
            record.updated_at_ms = input.observed_at_ms;
            write_instance_tx(
                &tx,
                &mut record,
                Some(previous_state),
                Some(if gave_up {
                    "give_up"
                } else {
                    "retry_scheduled"
                }),
            )
            .map_err(|error| rusqlite::Error::InvalidParameterName(error.to_string()))?;
            tx.commit_input()?;
            let write = instance_outcome(false, record);
            Ok(if gave_up {
                HarnessFailureOutcome::GaveUp(write)
            } else {
                HarnessFailureOutcome::RetryScheduled(write)
            })
        })
        .map_err(storage)
    }

    fn record_stop_intent(
        &self,
        input: &RecordStopIntentInput,
    ) -> HarnessLifecycleStoreResult<HarnessInstanceWriteOutcome> {
        check_nonempty(&input.operation_id, "operation_id")?;
        check_timestamp(input.recorded_at_ms, "recorded_at_ms")?;
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let mut record = required_instance_tx(&tx, &input.instance_id)
                .map_err(|error| rusqlite::Error::InvalidParameterName(error.to_string()))?;
            ensure_owned(&record)
                .map_err(|error| rusqlite::Error::InvalidParameterName(error.to_string()))?;
            if let Some(operation) = &record.operation {
                if operation.operation_id == input.operation_id {
                    if operation.kind == LifecycleOperationKind::Stop
                        && operation.generation == input.expected_generation
                    {
                        tx.commit_input()?;
                        return Ok(instance_outcome(true, record));
                    }
                    return Err(rusqlite::Error::InvalidParameterName(format!(
                        "harness lifecycle operation conflict: {}",
                        input.operation_id
                    )));
                }
            }
            require_generation(&record, input.expected_generation)
                .map_err(|error| rusqlite::Error::InvalidParameterName(error.to_string()))?;
            if record.observed_state == ObservedHarnessState::Stopped {
                return Err(rusqlite::Error::InvalidParameterName(
                    HarnessLifecycleStoreError::InvalidTransition {
                        from: record.observed_state,
                        action: "record stop intent",
                    }
                    .to_string(),
                ));
            }
            let previous_state = record.observed_state;
            record.desired_state = DesiredHarnessState::Stopped;
            record.observed_state = ObservedHarnessState::Stopping;
            record.operation = Some(LifecycleOperation {
                operation_id: input.operation_id.clone(),
                kind: LifecycleOperationKind::Stop,
                generation: record.generation,
                recorded_at_ms: input.recorded_at_ms,
            });
            record.updated_at_ms = input.recorded_at_ms;
            write_instance_tx(&tx, &mut record, Some(previous_state), Some("stop_intent"))
                .map_err(|error| rusqlite::Error::InvalidParameterName(error.to_string()))?;
            tx.commit_input()?;
            Ok(instance_outcome(false, record))
        })
        .map_err(storage)
    }

    fn record_stopped(
        &self,
        input: &RecordStoppedInput,
    ) -> HarnessLifecycleStoreResult<HarnessInstanceWriteOutcome> {
        check_timestamp(input.observed_at_ms, "observed_at_ms")?;
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let mut record = required_instance_tx(&tx, &input.instance_id)
                .map_err(|error| rusqlite::Error::InvalidParameterName(error.to_string()))?;
            ensure_owned(&record)
                .map_err(|error| rusqlite::Error::InvalidParameterName(error.to_string()))?;
            let operation =
                require_operation(&record, &input.operation_id, input.expected_generation)
                    .map_err(|error| rusqlite::Error::InvalidParameterName(error.to_string()))?;
            if operation.kind != LifecycleOperationKind::Stop {
                return Err(rusqlite::Error::InvalidParameterName(
                    HarnessLifecycleStoreError::OperationConflict {
                        operation_id: input.operation_id.clone(),
                    }
                    .to_string(),
                ));
            }
            if record.observed_state == ObservedHarnessState::Stopped {
                tx.commit_input()?;
                return Ok(instance_outcome(true, record));
            }
            if record.observed_state != ObservedHarnessState::Stopping {
                return Err(rusqlite::Error::InvalidParameterName(
                    HarnessLifecycleStoreError::InvalidTransition {
                        from: record.observed_state,
                        action: "record stopped",
                    }
                    .to_string(),
                ));
            }
            let previous_state = record.observed_state;
            record.desired_state = DesiredHarnessState::Stopped;
            record.observed_state = ObservedHarnessState::Stopped;
            record.port_intent = None;
            record.process_identity = None;
            record.updated_at_ms = input.observed_at_ms;
            write_instance_tx(&tx, &mut record, Some(previous_state), Some("stopped"))
                .map_err(|error| rusqlite::Error::InvalidParameterName(error.to_string()))?;
            tx.commit_input()?;
            Ok(instance_outcome(false, record))
        })
        .map_err(storage)
    }

    fn record_recovery_observation(
        &self,
        input: &RecordRecoveryObservationInput,
    ) -> HarnessLifecycleStoreResult<HarnessRecoveryOutcome> {
        check_timestamp(input.observed_at_ms, "observed_at_ms")?;
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let mut record = required_instance_tx(&tx, &input.instance_id)
                .map_err(|error| rusqlite::Error::InvalidParameterName(error.to_string()))?;
            ensure_owned(&record)
                .map_err(|error| rusqlite::Error::InvalidParameterName(error.to_string()))?;
            require_operation(&record, &input.operation_id, input.expected_generation)
                .map_err(|error| rusqlite::Error::InvalidParameterName(error.to_string()))?;
            if record.desired_state != DesiredHarnessState::Running {
                return Err(rusqlite::Error::InvalidParameterName(
                    HarnessLifecycleStoreError::InvalidTransition {
                        from: record.observed_state,
                        action: "reconcile a non-running instance",
                    }
                    .to_string(),
                ));
            }
            match &input.observation {
                RecoveryObservation::Adopted { identity } => {
                    validate_identity(record.adapter_class, identity).map_err(|error| {
                        rusqlite::Error::InvalidParameterName(error.to_string())
                    })?;
                    if let Some(existing) = &record.process_identity {
                        if same_identity(existing, identity)
                            && matches!(
                                record.observed_state,
                                ObservedHarnessState::IdentityPersisted
                                    | ObservedHarnessState::Ready
                            )
                        {
                            tx.commit_input()?;
                            return Ok(HarnessRecoveryOutcome::Adopted(instance_outcome(
                                true, record,
                            )));
                        }
                        let previous_state = record.observed_state;
                        record.observed_state = ObservedHarnessState::Orphaned;
                        record.process_identity = None;
                        record.last_failure = Some(HarnessFailureEvidence::from_detail(
                            HarnessFailurePhase::Recovery,
                            "recovery identity mismatch; terminate_or_orphan required".to_string(),
                            input.observed_at_ms,
                        ));
                        record.updated_at_ms = input.observed_at_ms;
                        write_instance_tx(
                            &tx,
                            &mut record,
                            Some(previous_state),
                            Some("recovery_identity_mismatch"),
                        )
                        .map_err(|error| {
                            rusqlite::Error::InvalidParameterName(error.to_string())
                        })?;
                        tx.commit_input()?;
                        return Ok(HarnessRecoveryOutcome::Refused(instance_outcome(
                            false, record,
                        )));
                    }
                    if !matches!(
                        record.observed_state,
                        ObservedHarnessState::PortIntent
                            | ObservedHarnessState::StdioSpawnIntent
                            | ObservedHarnessState::Dead
                    ) {
                        return Err(rusqlite::Error::InvalidParameterName(
                            HarnessLifecycleStoreError::InvalidTransition {
                                from: record.observed_state,
                                action: "adopt a recovered process",
                            }
                            .to_string(),
                        ));
                    }
                    let previous_state = record.observed_state;
                    set_identity(&mut record, identity.clone()).map_err(|error| {
                        rusqlite::Error::InvalidParameterName(error.to_string())
                    })?;
                    record.updated_at_ms = input.observed_at_ms;
                    write_instance_tx(&tx, &mut record, Some(previous_state), Some("adopted"))
                        .map_err(|error| {
                            rusqlite::Error::InvalidParameterName(error.to_string())
                        })?;
                    tx.commit_input()?;
                    Ok(HarnessRecoveryOutcome::Adopted(instance_outcome(
                        false, record,
                    )))
                }
                RecoveryObservation::Absent => {
                    if matches!(
                        record.observed_state,
                        ObservedHarnessState::Dead | ObservedHarnessState::GiveUp
                    ) && record.process_identity.is_none()
                    {
                        tx.commit_input()?;
                        return Ok(HarnessRecoveryOutcome::Absent(instance_outcome(
                            true, record,
                        )));
                    }
                    if matches!(
                        record.observed_state,
                        ObservedHarnessState::Stopping
                            | ObservedHarnessState::Stopped
                            | ObservedHarnessState::Orphaned
                    ) {
                        return Err(rusqlite::Error::InvalidParameterName(
                            HarnessLifecycleStoreError::InvalidTransition {
                                from: record.observed_state,
                                action: "record recovery absence",
                            }
                            .to_string(),
                        ));
                    }
                    let previous_state = record.observed_state;
                    if record.observed_state != ObservedHarnessState::GiveUp {
                        record.observed_state = ObservedHarnessState::Dead;
                    }
                    record.process_identity = None;
                    record.last_failure = Some(HarnessFailureEvidence::from_detail(
                        HarnessFailurePhase::Recovery,
                        "recovery observed recorded process absent".to_string(),
                        input.observed_at_ms,
                    ));
                    record.updated_at_ms = input.observed_at_ms;
                    write_instance_tx(
                        &tx,
                        &mut record,
                        Some(previous_state),
                        Some("recovery_absent"),
                    )
                    .map_err(|error| rusqlite::Error::InvalidParameterName(error.to_string()))?;
                    tx.commit_input()?;
                    Ok(HarnessRecoveryOutcome::Absent(instance_outcome(
                        false, record,
                    )))
                }
                RecoveryObservation::Refused { reason } => {
                    check_nonempty(reason, "recovery refusal reason").map_err(|error| {
                        rusqlite::Error::InvalidParameterName(error.to_string())
                    })?;
                    if record.observed_state == ObservedHarnessState::Orphaned
                        && record.last_failure.as_ref().is_some_and(|failure| {
                            failure.phase == HarnessFailurePhase::Recovery
                                && failure.detail == *reason
                        })
                    {
                        tx.commit_input()?;
                        return Ok(HarnessRecoveryOutcome::Refused(instance_outcome(
                            true, record,
                        )));
                    }
                    if matches!(
                        record.observed_state,
                        ObservedHarnessState::Stopped | ObservedHarnessState::Stopping
                    ) {
                        return Err(rusqlite::Error::InvalidParameterName(
                            HarnessLifecycleStoreError::InvalidTransition {
                                from: record.observed_state,
                                action: "record recovery refusal",
                            }
                            .to_string(),
                        ));
                    }
                    let previous_state = record.observed_state;
                    record.observed_state = ObservedHarnessState::Orphaned;
                    record.process_identity = None;
                    record.last_failure = Some(HarnessFailureEvidence::from_detail(
                        HarnessFailurePhase::Recovery,
                        reason.clone(),
                        input.observed_at_ms,
                    ));
                    record.updated_at_ms = input.observed_at_ms;
                    write_instance_tx(
                        &tx,
                        &mut record,
                        Some(previous_state),
                        Some("recovery_refused"),
                    )
                    .map_err(|error| rusqlite::Error::InvalidParameterName(error.to_string()))?;
                    tx.commit_input()?;
                    Ok(HarnessRecoveryOutcome::Refused(instance_outcome(
                        false, record,
                    )))
                }
                RecoveryObservation::AdoptionRefused { reason, evidence } => {
                    check_nonempty(reason, "adoption refusal reason").map_err(|error| {
                        rusqlite::Error::InvalidParameterName(error.to_string())
                    })?;
                    check_nonempty(&evidence.policy_source, "adoption policy source").map_err(
                        |error| rusqlite::Error::InvalidParameterName(error.to_string()),
                    )?;
                    if record.observed_state == ObservedHarnessState::Orphaned
                        && record.last_failure.as_ref().is_some_and(|failure| {
                            failure.phase == HarnessFailurePhase::Recovery
                                && failure.detail == *reason
                        })
                        && record.last_adoption_refusal.as_ref() == Some(evidence)
                    {
                        tx.commit_input()?;
                        return Ok(HarnessRecoveryOutcome::Refused(instance_outcome(
                            true, record,
                        )));
                    }
                    if matches!(
                        record.observed_state,
                        ObservedHarnessState::Stopped | ObservedHarnessState::Stopping
                    ) {
                        return Err(rusqlite::Error::InvalidParameterName(
                            HarnessLifecycleStoreError::InvalidTransition {
                                from: record.observed_state,
                                action: "record recovery refusal",
                            }
                            .to_string(),
                        ));
                    }
                    let previous_state = record.observed_state;
                    record.observed_state = ObservedHarnessState::Orphaned;
                    record.process_identity = None;
                    record.last_failure = Some(HarnessFailureEvidence::from_detail(
                        HarnessFailurePhase::Recovery,
                        reason.clone(),
                        input.observed_at_ms,
                    ));
                    record.last_adoption_refusal = Some(evidence.clone());
                    record.updated_at_ms = input.observed_at_ms;
                    write_instance_tx(
                        &tx,
                        &mut record,
                        Some(previous_state),
                        Some("adoption_refused"),
                    )
                    .map_err(|error| rusqlite::Error::InvalidParameterName(error.to_string()))?;
                    tx.commit_input()?;
                    Ok(HarnessRecoveryOutcome::Refused(instance_outcome(
                        false, record,
                    )))
                }
            }
        })
        .map_err(storage)
    }
}

#[cfg(test)]
mod tests {
    use super::cooldown_deadline;

    #[test]
    fn harness_restart_backoff_keeps_ten_minute_initial_and_six_hour_cap() {
        assert_eq!(cooldown_deadline(1_000, 0), 601_000);
        assert_eq!(cooldown_deadline(1_000, 1), 1_201_000);
        assert_eq!(cooldown_deadline(1_000, 6), 21_601_000);
        assert_eq!(cooldown_deadline(1_000, u32::MAX), 21_601_000);
        assert_eq!(cooldown_deadline(i64::MAX, 0), i64::MAX);
    }
}
