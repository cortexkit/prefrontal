//! The first import of the identities on a new computer.

use super::*;

/// Import the identities on a new computer, however long Entorhinal needs to
/// open. Returns once that is done, or once a failure can't pass by itself.
pub async fn finish_agent_identity_zero_import(
    store: &AlfonsoCoreStore,
    relay: &dyn crate::agent_identity_relay::IdentityRelay,
) {
    let mut backoff = std::time::Duration::from_millis(100);
    let mut said = String::new();
    while let Err(error) = run_agent_identity_zero_import(store, relay).await {
        let code = error.upstream_code.as_deref().unwrap_or(error.code);
        let reason = format!("{} ({code})", error.message);
        if reason != said {
            eprintln!("[{PREFRONTAL_MODULE_ID}] identity startup refused: {reason}");
        }
        // Every attempt uses the same saved source path, digest and key.
        let passes = match error.upstream_code.as_deref() {
            Some(code) => crate::agent_identity_relay::import_refusal_passes(code),
            None => matches!(
                error.code,
                "relay_not_sent" | "relay_outcome_unknown" | "transient_storage_failure"
            ),
        };
        if !passes {
            return;
        }
        said = reason;
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(std::time::Duration::from_secs(5));
    }
}

/// Internal startup only: eligibility and the frozen import key are committed
/// before using the same checked-source transport as an operator import.
pub async fn run_agent_identity_zero_import(
    store: &AlfonsoCoreStore,
    relay: &dyn crate::agent_identity_relay::IdentityRelay,
) -> Result<(), crate::agent_registry_ops::RegistryOpError> {
    #[cfg(any(test, feature = "fault-seams"))]
    if !store.is_agent_identity_cut() {
        return Ok(());
    }
    store
        .cleanup_adopted_agent_identity_zero_import()
        .map_err(|e| crate::agent_registry_ops::RegistryOpError::storage(e.to_string()))?;
    let Some(intent) = store
        .prepare_agent_identity_zero_import(now_ms())
        .map_err(|e| {
            // The refusals the store words itself stand; a failing database or
            // disk doesn't.
            let code = if e.kind() == prefrontal_core_store::CoreStoreErrorKind::Other
                && e.open_obstacle().is_none()
            {
                "zero_import_refused"
            } else {
                "transient_storage_failure"
            };
            crate::agent_registry_ops::RegistryOpError::new(code, e.to_string())
        })?
    else {
        return Ok(());
    };
    let enrollment = store
        .agent_identity_import_enrollment()
        .map_err(|e| crate::agent_registry_ops::RegistryOpError::storage(e.to_string()))?
        .ok_or_else(|| {
            crate::agent_registry_ops::RegistryOpError::storage("missing zero-import enrollment")
        })?;
    crate::agent_identity_relay::send_zero_import(
        store,
        relay,
        intent,
        enrollment["path"].as_str().unwrap(),
        enrollment["digest"].as_str().unwrap(),
    )
    .await
    .map(|_| ())
    .map_err(|mut e| {
        if e.upstream_code.as_deref() == Some("import_already_done") {
            e.message
                .push_str("; operator must use agent.adopt_cutover with the observed incarnation");
        }
        e
    })
}
