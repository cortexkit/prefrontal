use cortexkit_role_llm_runner::delivery_order::PlanSender;
use cortexkit_role_tool_provider::SESSION_NOTICES_V1;
use prefrontal_base::fetch_plan::{
    admission, app_server, context_provider,
    module_hooks::{HOOK_STRUCTURED, PRE_USER_REPLACE},
    plan::{
        build_plan, context_provider_params, PlanItem, PlanSpec, RunnerCapabilities, SessionKind,
        StepHooks, ToolItem,
    },
    preflight::{PreflightPort, Preflighter},
    production::{add_allowed_modules, launch_preflight_deadline, ComposeError},
    required::{hooks_meet, tools_meet, UNSERVED_CODE},
};
use prefrontal_base::{
    catalog_install::revision_capabilities, fetch_plan::head_tool_groups::is_prefrontal_tag,
    persona::manifest::PersonaNeed, runner_head::declared_groups,
};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
};
use subc_protocol::ErrorBody;

use super::{personas, refusal, row_model};

pub(super) const PRESET: &str = "session";

pub(super) async fn compose<P: PreflightPort>(
    preflighter: Preflighter<P>,
    session: &super::StoredSession,
    modules: &[Value],
    describe: &Value,
) -> Result<Value, ErrorBody> {
    let preflighter = &preflighter.with_runner(&session.runner, declared_groups(describe));
    let reader = app_server::select(modules).ok_or_else(|| refusal("host_unavailable"))?;
    let root = Path::new(&session.folder);
    let context = context_provider::select(
        modules,
        &preflighter.cache,
        preflighter.key(&session.runner, root, PRESET, &Default::default()),
        |message| tracing::debug!(message),
    )
    .ok_or_else(|| refusal("persona_unavailable"))?;
    let ordinary: Vec<_> = modules
        .iter()
        // Prefrontal can advertise tools with other tags. Do not match them at all.
        .filter(|entry| {
            entry["module_id"] != prefrontal_core::MODULE_ID && !context_provider::claims(entry)
        })
        .cloned()
        .collect();
    let mut capabilities = revision_capabilities(&personas::revision(session)?)
        .map_err(|_| refusal("session_store_unavailable"))?;
    capabilities.retain(|item| !is_prefrontal_tag(&item.capability));
    let mandatory: Vec<_> = capabilities
        .iter()
        .filter(|item| item.need == PersonaNeed::Mandatory)
        .map(|item| item.capability.clone())
        .collect();
    let tools: &[&str] = if capabilities
        .iter()
        .all(|capability| capability.need == PersonaNeed::Optional)
    {
        &["ctx_keep"]
    } else {
        &["ctx_keep", "ctx_reduce", "ctx_expand"]
    };
    // This also reads the templates of the provider's reminders. A provider
    // that can't be described still serves the chat, only without reminders;
    // `discovery` logs that.
    let _ = preflighter.discovery(modules, &context, root).await;
    let mut context = PlanItem::new(context, PRESET, json!({"compacting":true,"tools":tools}));
    preflighter
        .cache
        .omit_unserved_tools(&context.provider, &mut context.params);
    let manifest = preflighter
        .manifest(&context.provider, root, PRESET, &context.params, false)
        .await
        .map_err(|_| refusal("persona_unavailable"))?;
    if !manifest.tools.iter().any(|tool| tool.name == "ctx_keep")
        || manifest
            .tools
            .iter()
            .any(|tool| !tools.contains(&tool.name.as_str()))
    {
        return Err(refusal("persona_unavailable"));
    }
    let direct = prefrontal_core_module::agent_configuration::compose_persona_direct_tools(
        capabilities,
        preflighter,
        &ordinary,
        root,
    )
    .await
    .map_err(|error| {
        tracing::debug!(code = %error.code, "quick session tool selection refused");
        refusal("persona_unavailable")
    })?;
    let mut selected = direct.items;
    selected.push(ToolItem {
        item: context.clone(),
        tools: manifest.tools,
    });
    let mut reminders = PlanSender::new(&context.provider);
    if let Some(advertised) = preflighter.cache.reminder_sender(&context.provider) {
        reminders.templates = advertised.templates;
    }
    let notices = modules
        .iter()
        .filter(|entry| {
            entry
                .pointer("/capabilities/provides")
                .and_then(Value::as_array)
                .is_some_and(|provides| provides.iter().any(|cap| cap == SESSION_NOTICES_V1))
        })
        .filter_map(|entry| entry["module_id"].as_str().map(str::to_owned))
        .collect();
    // Compaction is a role of its own, so the runner declares it in the module
    // list and not among its groups.
    let compacts = admission::catalog_advertises_compaction(modules, &session.runner);
    let mut spec = assemble(selected, reminders, &notices, reader, describe, compacts);
    // CortexKit's own modules' hooks don't come into a quick session's plan.
    add_allowed_modules(
        preflighter,
        modules,
        root,
        SessionKind::Head,
        &mut spec,
        true,
        launch_preflight_deadline(),
    )
    .await
    .map_err(|error| waits_for_module(&error))?;
    check_mandatory(&spec, modules, &mandatory, &direct.modules)?;
    build(session, &spec)
}

/// Refuse a plan that lacks a tool, or the hooks instead of it, for one of the
/// persona's mandatory capabilities. A provider that offered the tool at first
/// can leave it out when it's asked for its selected tools.
fn check_mandatory(
    spec: &PlanSpec,
    modules: &[Value],
    mandatory: &[String],
    chosen: &BTreeMap<String, String>,
) -> Result<(), ErrorBody> {
    let unmet = mandatory.iter().find(|tag| {
        !tools_meet(spec, tag) && !matches!(hooks_meet(spec, modules, tag), Some(Ok(())))
    });
    let Some(tag) = unmet else { return Ok(()) };
    let module = chosen
        .get(tag)
        .map(String::as_str)
        .or_else(|| tag.split_once(':').map(|(module, _)| module));
    tracing::warn!(capability = %tag, ?module, "a quick session lacks a tool that its persona needs");
    let title = modules
        .iter()
        .find(|entry| module.is_some_and(|module| entry["module_id"] == module))
        .and_then(|entry| entry["display_name"].as_str());
    let message = match title {
        Some(title) => format!("This session can't start yet: {title} didn't offer a tool that this persona needs. Try again in a moment."),
        None => "This session can't start yet: a tool that this persona needs isn't available. Try again in a moment.".to_owned(),
    };
    Err(ErrorBody::new("persona_unavailable", message)
        .with_detail(json!({"capability": tag, "part": tag})))
}

/// The refusal of a session that an allowed module holds up. Like a Fonso's, it
/// names the module in its detail.
fn waits_for_module(error: &ComposeError) -> ErrorBody {
    tracing::warn!(%error, "a quick session needs an allowed module that it can't have");
    let refusal = ErrorBody::new(UNSERVED_CODE, error.not_started());
    match error {
        ComposeError::RequiredCapabilityUnserved(unserved) => {
            let mut detail = unserved.detail();
            if unserved.is_allowed_module() {
                detail["capability_source"] = json!("chat_module");
            } else {
                detail["capability_source"] = json!("persona_part");
                detail["part"] = json!(unserved.capability);
            }
            refusal.with_detail(detail)
        }
        _ => refusal,
    }
}

fn assemble(
    tool_items: Vec<ToolItem>,
    reminders: PlanSender,
    notices: &BTreeSet<String>,
    app: &str,
    describe: &Value,
    compacts: bool,
) -> PlanSpec {
    use cortexkit_role_llm_runner::capabilities;
    let group = |name| {
        describe["capabilities"]
            .as_array()
            .is_some_and(|groups| groups.iter().any(|group| group == name))
    };
    // The tool selection belongs to the tool item only: a provider refuses
    // parameters that the part it's asked for doesn't have.
    let context = |params| PlanItem::new(&reminders.module, PRESET, params);
    let mut person = PlanSender::new(app).with_idle_start().with_interrupt();
    person.person = group(capabilities::CALL_YIELD);
    let mut spec = PlanSpec {
        system_text_items: vec![
            PlanItem::new(prefrontal_core::MODULE_ID, PRESET, json!({})),
            context(context_provider_params(true)),
        ],
        compaction_item: Some(context(json!({}))),
        readers: vec![app.into()],
        senders: vec![person, reminders.clone()],
        tool_items,
        runner_capabilities: RunnerCapabilities {
            declares_compaction: compacts,
            declares_delivery_order: group(capabilities::DELIVERY_ORDER),
            declares_app_readers: group(capabilities::APP_READERS),
            declares_call_yield: group(capabilities::CALL_YIELD),
            declares_template_datetime: group(capabilities::TEMPLATE_DATETIME),
            step_hooks: StepHooks::from_describe(describe),
            declares_pre_user_replace: group(PRE_USER_REPLACE),
            declares_hook_structured: group(HOOK_STRUCTURED),
            declares_reply_method: group(capabilities::REPLY_METHOD),
            ..Default::default()
        },
        ..Default::default()
    };
    // A runner refuses a message from a module that isn't in `senders`. Without
    // these the model never hears that its background command has finished.
    spec.add_session_notice_senders(notices);
    spec.keep_renderable_templates();
    spec.reply_method = prefrontal_base::fetch_plan::plan::head_reply_method(&spec);
    spec
}

fn build(session: &super::StoredSession, spec: &PlanSpec) -> Result<Value, ErrorBody> {
    let mut plan = build_plan(spec)
        .map_err(|error| {
            tracing::warn!(%error, "quick session plan refused by runner capabilities");
            refusal("host_unavailable")
        })?
        .value;
    // The stored model has the same fields `agent.hire` accepts, and the
    // runner-head plan carries its model the same way, so build this plan's
    // model from the stored parts without splitting strings.
    plan["model"] = row_model(session).selection();
    Ok(plan)
}
