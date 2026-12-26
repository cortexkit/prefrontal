//! Give a catalog role's coding worker the compaction that the built-in mason gets.
//!
//! A catalog role names only the tool capabilities it wants, so nothing in it asks
//! for the context provider. The person's setting `workers.compaction` does, for
//! every coding worker alike.

use std::path::Path;
use std::time::Duration;

use serde_json::{json, Map, Value};

use super::plan::{PlanItem, PlanSpec, SessionKind, ToolItem};
use super::preflight::{Discovery, PreflightError, PreflightPort, Preflighter};
use super::production::ComposeError;

const COMPACTION_RETRY_BUDGET: Duration = Duration::from_secs(30);
const LATE_FIRST_ATTEMPT: Duration = Duration::from_secs(5);
const HOOK_RESERVE: Duration = Duration::from_secs(20);

/// `spec` with the context provider's compacting tools, its text and the compaction
/// item. The same `spec` comes back when the runner or the provider can't compact, or
/// when the role already chose tools of that provider: its choice stays as it is.
pub(crate) async fn add<P: PreflightPort>(
    preflighter: &Preflighter<P>,
    modules: &[Value],
    runner_module: &str,
    cwd: &Path,
    refresh: bool,
    deadline: tokio::time::Instant,
    spec: &PlanSpec,
    worker_id: &str,
) -> Result<PlanSpec, ComposeError> {
    if !super::admission::catalog_advertises_compaction(modules, runner_module) {
        tracing::warn!(
            runner_module,
            "plan_compaction_omitted reason=runner_missing_compaction_runner_v1"
        );
        return Ok(spec.clone());
    }
    let kind = SessionKind::Worker;
    let key = preflighter.key(runner_module, cwd, kind.role_preset(), &Map::new());
    let Some(provider) =
        super::context_provider::select(modules, &preflighter.cache, key, |message| {
            eprintln!("{message}")
        })
    else {
        return Ok(spec.clone());
    };
    if spec
        .tool_items
        .iter()
        .any(|item| item.item.provider == provider)
    {
        return Ok(spec.clone());
    }
    let started = tokio::time::Instant::now();
    let remaining = deadline.saturating_duration_since(started);
    let retry_deadline = started
        + remaining
            .saturating_sub(HOOK_RESERVE)
            .min(COMPACTION_RETRY_BUDGET);
    // Give a healthy compactor a chance even after a slow base plan. Retries must
    // leave time for mandatory hooks. A session started without compaction stays
    // without it: a refresh keeps the session's original compaction provider.
    let first_deadline = if remaining < COMPACTION_RETRY_BUDGET {
        started + remaining.min(LATE_FIRST_ATTEMPT)
    } else {
        retry_deadline
    };
    let result = super::production::retry_preflight_with_first_deadline(
        Some(first_deadline),
        retry_deadline,
        || async {
            preflighter.reset_required_fetches();
            compacting(preflighter, modules, provider, cwd, refresh, spec)
                .await
                .map_err(ComposeError::Preflight)
        },
    )
    .await;
    match result {
        Err(ComposeError::Preflight(PreflightError::RetryExhausted { last_cause, .. })) => {
            tracing::warn!(worker_id, provider, reason = %last_cause, "plan_compaction_omitted");
            Ok(spec.clone())
        }
        other => other,
    }
}

async fn compacting<P: PreflightPort>(
    preflighter: &Preflighter<P>,
    modules: &[Value],
    provider: &str,
    cwd: &Path,
    refresh: bool,
    spec: &PlanSpec,
) -> Result<PlanSpec, PreflightError> {
    let kind = SessionKind::Worker;
    let omitted = |reason: &str| {
        tracing::warn!(provider, reason, "plan_compaction_omitted");
        Ok(spec.clone())
    };
    if preflighter.discovery(modules, provider, cwd).await? != Discovery::Confirmed {
        return omitted("provider_unconfirmed");
    }
    if !preflighter
        .cache
        .role_supports(provider, super::plan::COMPACTING_PREFLIGHT_CAPABILITY)
    {
        return omitted("provider_missing_compacting_preflight");
    }
    let default = preflighter
        .manifest(provider, cwd, "", &Map::new(), refresh)
        .await?;
    let Some(preset) =
        preflighter.listed_preset(provider, &default, kind.context_provider_preset())
    else {
        return omitted("unlisted_preset");
    };
    let params = super::plan::context_provider_params(true);
    let tools = preflighter
        .manifest(
            provider,
            cwd,
            preset,
            params.as_object().expect("context provider params object"),
            refresh,
        )
        .await?
        .for_classic(modules, provider)
        .tools;
    // A plan can't name one tool twice. The role's own tool stays.
    if tools.iter().any(|tool| {
        spec.tool_items
            .iter()
            .flat_map(|item| &item.tools)
            .any(|own| own.name == tool.name)
    }) {
        return omitted("role_has_tool_of_that_name");
    }

    let mut spec = spec.clone();
    spec.runner_capabilities.declares_compaction = true;
    let mut item = PlanItem::new(provider, preset, params.clone());
    item.params = preflighter.catalog_params(provider, &item.params);
    spec.tool_items.push(ToolItem { item, tools });
    let mut text = PlanItem::new(provider, preset, params);
    if spec.runner_capabilities.declares_system_text_default
        && !preflighter.requires_system_text_preset(provider)
        && super::plan::provides_system_text_default(modules, provider)
    {
        text.preset = None;
    }
    spec.system_text_items.push(text);
    spec.compaction_item = Some(PlanItem::new(provider, preset, json!({})));
    // The provider sends its reminders into the chat and reads its history.
    if spec.runner_capabilities.declares_delivery_order {
        let mut sender = cortexkit_role_llm_runner::delivery_order::PlanSender::new(provider);
        if let Some(advertised) = preflighter.cache.reminder_sender(provider) {
            sender.templates = advertised.templates;
        }
        spec.senders.push(sender);
    }
    if spec.runner_capabilities.declares_app_readers
        && !spec.readers.iter().any(|reader| reader == provider)
    {
        spec.readers.push(provider.to_owned());
    }
    let notice_templates = spec.runner_capabilities.declares_delivery_order
        && super::capability::aft_notice_templates_verified(modules);
    spec.provider_fingerprints = preflighter.catalog_fingerprints(&spec, cwd, notice_templates);
    Ok(spec)
}
