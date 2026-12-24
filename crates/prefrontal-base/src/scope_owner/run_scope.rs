//! The scope record a codemode run is published under.

use super::*;

/// Build the base record when no invoking session row is available.
pub fn run_scope_record(row: &OwnedRunScope) -> Result<ScopeRecord, String> {
    run_scope_record_with_session(row, None, PREFRONTAL_MODULE_ID)
}

/// Basal is the run executor and can carry the run scope to the providers in
/// the stored catalog. Those providers keep their targeted session routes, so
/// calls made on the session's behalf can still reach the same modules. They
/// can also carry the scope back to Prefrontal to open awaited work. The scope
/// delegates no agent rights.
/// Routing rides along in the carrier targets so a codemode run's Broca steps
/// can reach routing's account choice under the run scope.
///
/// Broca also carries the run scope, to Cingulate and routing. A model call in
/// a program (`llm_classify`) that reads private content files its consent card
/// under the run's own scope, so the card names the run's agent. Broca asks
/// routing for the call's account under the same scope, so the run's agent is
/// stamped on the account choice and per-Alfonso spend limits apply to it.
/// Broca reaches Cerebellum as itself, naming the run in its arguments, so it
/// needs no carrier for that.
pub(crate) fn run_scope_record_with_session(
    row: &OwnedRunScope,
    invoking_session: Option<&SessionScopeRow>,
    core_module_id: &str,
) -> Result<ScopeRecord, String> {
    let catalog: Vec<Value> = serde_json::from_str(&row.catalog_json)
        .map_err(|error| format!("corrupt run catalog: {error}"))?;
    let mut targets = vec![BROCA.to_owned(), ROUTING_MODULE_ID.to_owned()];
    let mut providers = BTreeSet::new();
    for entry in &catalog {
        let target = entry["module"]
            .as_str()
            .filter(|id| !id.is_empty())
            .ok_or_else(|| "run catalog entry has no module".to_owned())?;
        providers.insert(target);
        if !targets.iter().any(|id| id == target) {
            targets.push(target.to_owned());
        }
    }
    // The executor asks the modules whose hooks check the program's calls.
    // They get no carrier of their own and give the program no tools.
    if let Some(json) = &row.program_hooks_json {
        let hooks: Value = serde_json::from_str(json)
            .map_err(|error| format!("corrupt program hooks: {error}"))?;
        for module in prefrontal_ground::program_step_hooks::hook_modules(&hooks["step_hooks"]) {
            if !targets.iter().any(|id| id == module) {
                targets.push(module.to_owned());
            }
        }
    }
    let mut carriers = vec![
        ScopeCarrier::new(reserved(BASAL)).with_targets(Some(targets)),
        targeted(BROCA, &[CINGULATE, ROUTING_MODULE_ID]),
    ];
    let session_carriers = invoking_session
        .map(|session| scope_carriers(session.kind, session.harness, core_module_id))
        .unwrap_or_default();
    for provider in providers {
        let principal = reserved(provider);
        // Basal and Broca already have routes for running the program. Keep
        // those rather than inheriting their session routes as tool providers.
        let mut targets = if matches!(provider, BASAL | BROCA) {
            Vec::new()
        } else {
            session_carriers
                .iter()
                .find(|carrier| carrier.principal == principal)
                .and_then(|carrier| carrier.targets.clone())
                .unwrap_or_default()
        };
        if !targets.iter().any(|target| target == PREFRONTAL_MODULE_ID) {
            targets.push(PREFRONTAL_MODULE_ID.to_owned());
        }
        // A provider that is also the executor may already have a full target
        // list. Keep its existing tool routes if the return route won't fit.
        crate::rich_ui_carrier::add_carrier(
            &mut carriers,
            ScopeCarrier::new(principal).with_targets(Some(targets)),
        );
    }
    Ok(ScopeRecord::new(
        row.scope_ref.clone(),
        u64::try_from(row.scope_epoch).map_err(|_| "invalid run scope epoch")?,
        ScopeKind::Ephemeral,
    )
    .with_parent(Some(ScopeParent::new(
        reserved(prefrontal_core::MODULE_ID),
        row.invoking_ref.clone(),
        row.invoking_epoch,
    )))
    .with_expires_at_ms(Some(
        u64::try_from(row.expires_at_ms).map_err(|_| "invalid run expiry")?,
    ))
    .with_carriers(carriers)
    .with_attributes(
        ScopeAttributes::new()
            .with_agent_id(row.agent_id.clone())
            .with_run_id(Some(row.run_id.clone())),
    ))
}
