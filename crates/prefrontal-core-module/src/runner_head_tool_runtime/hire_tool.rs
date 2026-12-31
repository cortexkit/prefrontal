use std::sync::Arc;

use base64::Engine as _;
use prefrontal_base::agent_hire::{
    catalog, folder, parse_placement,
    persona::{self, Resolved, Selection},
    HireCheckFailure, HIERARCHY_UNAVAILABLE,
};
use prefrontal_base::head_directory::HeadDirectory;
use prefrontal_base::runner_head::ModelRef;
use prefrontal_core::ask::types::{AskOption, RecordAskInput};
use prefrontal_core::causes::phrases::{self as p, Text, Thing};
use prefrontal_core_store::agent_configuration::ConfigurationChange;
use prefrontal_core_store::hire_request::{
    HireAskWords, HireDecisionAction, HirePlacement, INVALID_START_FOLDER, START_FOLDER_MESSAGE,
};
use serde::Deserialize;
use serde_json::{json, Value};
use subc_protocol::ErrorBody;

use crate::{codemode_head_runtime::ProgramReply, CoreState, RouteContext};

pub(crate) const RETIRE_CONTEXT: &str = "Retiring is permanent. The Fonso’s chat is deleted, its work stops and its questions close, so save what you still need from the chat first.";

#[derive(Deserialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
enum Input {
    List,
    Propose {
        name: String,
        tag: String,
        placement: Value,
        #[serde(default, deserialize_with = "persona::selection_or_default")]
        persona: Selection,
        configuration: Option<Vec<ConfigurationChange>>,
        purpose: String,
        harness: Option<String>,
        model: Option<ModelRef>,
        reason: String,
        start_folder: Option<String>,
    },
    Retire {
        agent_id: String,
        reason: String,
    },
}

fn refusal(code: &str) -> ErrorBody {
    let message = match code {
        "placement_not_allowed" => "That hire isn't allowed. Propose a hire into your own project with placement {\"hire\": true}, or into a project of the workspace you head with {\"project_id\": \"<project id>\", \"hire\": true}. Only a workspace head may propose another workspace head. Hired Fonsos and probe heads can't use hire.".to_owned(),
        "invalid_supervisor" => "A workspace head you propose must report to you, in the workspace you head: placement {\"role\": \"workspace_head\"}.".to_owned(),
        HIERARCHY_UNAVAILABLE => "Entorhinal on this computer can't record that one head reports to another yet, so a workspace head can't be hired under you. Propose it after Entorhinal is updated.".to_owned(),
        "not_supervisor" => "You can propose retiring only a Fonso you supervise. hire(action=\"list\") shows them.".to_owned(),
        "invalid_params" => "These arguments don't fit hire. propose needs name, tag, placement, purpose and reason; persona may be left out for the default, and harness and model may be left out only while you run on a harness yourself. retire needs agent_id and reason.".to_owned(),
        "store_error" => "Prefrontal couldn't read or write the hire records. Try again in a minute.".to_owned(),
        "hire_persona_attachment_mismatch" => "The persona file attached to the card doesn't match the checked persona, so no hire was proposed. Propose it again.".into(),
        INVALID_START_FOLDER => START_FOLDER_MESSAGE.into(),
        other => format!("hire couldn't run from this chat ({other})."),
    };
    ErrorBody::new(code, message)
}

fn storage(error: impl std::fmt::Display) -> ErrorBody {
    tracing::warn!(%error, "could not read or write hire decision state");
    refusal("store_error")
}

/// Fill in what a placement leaves out with the proposer's own project, workspace and
/// id, so that a Fonso needn't look up ids of its own.
fn complete_placement(
    store: &prefrontal_core_store::AlfonsoCoreStore,
    proposer: &str,
    placement: &mut Value,
) -> Result<(), prefrontal_core_store::CoreStoreError> {
    let Some(fields) = placement.as_object_mut() else {
        return Ok(());
    };
    if fields
        .get("role")
        .is_some_and(|role| role == "workspace_head")
    {
        if !fields.contains_key("workspace_id") {
            if let Some(workspace) = store.workspace_headed_by(proposer)? {
                fields.insert("workspace_id".into(), workspace.into());
            }
        }
        fields
            .entry("reports_to")
            .or_insert_with(|| proposer.into());
    } else if fields.get("hire") == Some(&json!(true)) && !fields.contains_key("project_id") {
        if let Some(project) = store.project_led_by(proposer)? {
            fields.insert("project_id".into(), project.into());
        }
    }
    Ok(())
}

pub(crate) async fn execute(
    state: &Arc<CoreState>,
    route: &RouteContext,
    args: &Value,
    now: i64,
) -> Result<ProgramReply, ErrorBody> {
    let head = state
        .store
        .resolve_head(&route.session)
        .map_err(|error| refusal(error.code()))?;
    if !state
        .store
        .hire_tool_allowed(&head.agent_id)
        .map_err(storage)?
        || state
            .store
            .runner_head_is_probe(&head.agent_id)
            .map_err(storage)?
    {
        return Err(refusal("placement_not_allowed"));
    }
    let input =
        serde_json::from_value::<Input>(args.clone()).map_err(|_| refusal("invalid_params"))?;
    if matches!(&input, Input::Propose { .. }) {
        crate::op_error::ManagerOpError::require_current_computer(&state.store)
            .map_err(|error| ErrorBody::new(error.code, error.message))?;
    }
    let mut configuration_titles = None;
    let (action, reason, context, context_words, attachment) = match input {
        Input::List => {
            let hires = state
                .store
                .hire_decision_list(&head.agent_id)
                .map_err(storage)?;
            let text = list_text(&hires);
            return Ok(ProgramReply::rendered(text, json!({"hires": hires})));
        }
        Input::Propose {
            name,
            tag,
            mut placement,
            persona,
            configuration,
            purpose,
            harness,
            model,
            reason,
            start_folder,
        } => {
            complete_placement(&state.store, &head.agent_id, &mut placement).map_err(storage)?;
            let Some((target, reports_to)) = parse_placement(&placement) else {
                return Err(refusal("placement_not_allowed"));
            };
            match &target {
                HirePlacement::WorkspaceHead(workspace)
                    if reports_to == Some(head.agent_id.as_str()) =>
                {
                    if !state
                        .store
                        .is_live_workspace_head_in(&head.agent_id, workspace)
                        .map_err(storage)?
                    {
                        return Err(refusal("invalid_supervisor"));
                    }
                    if !state
                        .manager
                        .assertion_identity_relay()
                        .supervisor_advertised()
                        .await
                    {
                        return Err(refusal(HIERARCHY_UNAVAILABLE));
                    }
                }
                HirePlacement::Hiree(project)
                    if state
                        .store
                        .hire_proposal_placement_allowed(&head.agent_id, project)
                        .map_err(storage)? => {}
                _ => return Err(refusal("placement_not_allowed")),
            };
            let start_folder = folder::for_proposal(
                &state.store,
                &head.agent_id,
                &target,
                start_folder.as_deref(),
            )
            .map_err(|error| {
                refusal(match error {
                    HireCheckFailure::Refused(code) => code,
                    HireCheckFailure::Unavailable => "store_error",
                })
            })?;
            let binding = if harness.is_none() || model.is_none() {
                Some(
                    state
                        .store
                        .runner_head_binding(&head.agent_id)
                        .map_err(storage)?
                        .ok_or_else(|| refusal("invalid_params"))?,
                )
            } else {
                None
            };
            let harness = harness.or_else(|| binding.as_ref().map(|b| b.harness.clone()));
            let model = model
                .map(|model| json!(model))
                .or_else(|| binding.map(|b| b.model));
            let installed = state.manager.installed_packages();
            let selected = persona::resolve(&state.store, &persona, None, &installed)?;
            if let Resolved::Local { package, .. } = &selected {
                prefrontal_base::persona::private::verify_dependencies(package, &installed)?;
            }
            let mut params = json!({"name":name,"tag":tag,"placement":placement,"persona":persona,
                "purpose":purpose,"harness":harness,"model":model});
            if let Some(folder) = start_folder {
                params["start_folder"] = folder.into();
            }
            let mut catalog_sections = String::new();
            let mut configuration = configuration;
            let workspace_pin = match (&target, &selected) {
                (_, Resolved::Catalog(package)) if matches!(persona, Selection::Reference(_)) => {
                    installed.persona_pin(&package.package).cloned()
                }
                (HirePlacement::WorkspaceHead(_), Resolved::Catalog(package)) => {
                    let installed = catalog::fresh_install(
                        state.manager.persona.catalog_consumer(),
                        catalog::INSTALL_WAIT,
                    )
                    .await?;
                    match catalog::workspace_persona(&installed, package) {
                        Ok(pin) => Some(pin.clone()),
                        Err(error) if error.code == catalog::WORKSPACE_PERSONA_NOT_INSTALLED => {
                            None
                        }
                        Err(error) => return Err(error),
                    }
                }
                _ => None,
            };
            let (persona_label, attachment) = match (&selected, workspace_pin) {
                (Resolved::Catalog(_), Some(pin)) => {
                    match persona {
                        Selection::Package(_) => params["persona"]["version"] = json!(pin.version),
                        Selection::Reference(_) => {
                            params["persona"] = json!(pin.name);
                            params["installed_persona_version"] = json!(pin.version);
                        }
                        Selection::Compose(_) => unreachable!("composed persona is local"),
                    }
                    (
                        format!("{} {} from the catalog", pin.name, pin.version),
                        None,
                    )
                }
                (Resolved::Catalog(package), None) => {
                    let relay = state.manager.assertion_identity_relay();
                    let key = format!(
                        "hire-proposal:{}",
                        prefrontal_base::llm_runner_consumer::service_items::mint_uuid_like()
                    );
                    let prepared =
                        catalog::prepare(relay.as_ref(), package, &target, &key, &head.agent_id)
                            .await?;
                    params["persona"]["version"] = json!(prepared.version());
                    let label = match prepared {
                        catalog::Prepared::Review(review) => {
                            if let Some(changes) = configuration
                                .as_deref()
                                .filter(|changes| !changes.is_empty())
                            {
                                let checked = state
                                    .manager
                                    .reviewed_catalog_hire_configuration(
                                        &review,
                                        params["start_folder"].as_str(),
                                        changes,
                                    )
                                    .await
                                    .map_err(catalog::configuration_refused)?
                                    .ok_or_else(catalog::checked_persona_missing)?;
                                configuration_titles = Some(checked.titles);
                            } else {
                                configuration = None;
                            }
                            params["catalog_review"] = review.frozen();
                            catalog_sections = review.sections;
                            format!("{} from the catalog", review.subject_label)
                        }
                        catalog::Prepared::Already(already) => {
                            params["catalog_already"] = already.frozen();
                            format!(
                                "{} {} from the catalog",
                                already.persona.name, already.persona.version
                            )
                        }
                    };
                    (label, None)
                }
                (
                    Resolved::Local {
                        version, package, ..
                    },
                    _,
                ) => {
                    // Keep the requested selector so approval resolves a name-only choice again.
                    params["persona_digest"] = json!(version.digest);
                    if matches!(persona, Selection::Compose(_)) {
                        params["persona"]["compose"]["extends"] = package.body["extends"].clone();
                        let title = format!("{}.md", package.name.trim_start_matches("local:"));
                        let artifact = super::create_artifact(state, route, json!({
                            "kind": "file", "title": title, "mime": "text/markdown",
                            "bytes_b64": base64::engine::general_purpose::STANDARD.encode(&package.prompt),
                        }))
                            .await.map_err(|error| {
                                tracing::warn!(code = %error.code, "could not save the persona attachment");
                                let mut refusal = refusal("hire_persona_attachment_mismatch");
                                refusal.detail = Some(json!({"artifact_code": error.code}));
                                refusal
                            })?;
                        let id = artifact["artifact_id"]
                            .as_str()
                            .ok_or_else(|| refusal("hire_persona_attachment_mismatch"))?;
                        let digest =
                            prefrontal_core_store::local_persona::digest(package.prompt.as_bytes());
                        let proposer = state
                            .store
                            .get_agent_row(&head.agent_id)
                            .map_err(storage)?
                            .map_or_else(|| head.agent_id.clone(), |agent| agent.name);
                        (format!("new persona {}, written by {proposer}. Its text is the attached Markdown file", package.title), Some((id.to_owned(), digest)))
                    } else {
                        (
                            format!("local persona {} ({})", package.title, version.digest),
                            None,
                        )
                    }
                }
            };
            let computer = hire_computer(&state.store, &head.agent_id);
            let localized =
                if catalog_sections.is_empty() && configuration.is_none() && attachment.is_none() {
                    let persona = match &selected {
                        Resolved::Local { package, .. } => package.title.as_str(),
                        Resolved::Catalog(_) => persona_label.trim_end_matches(" from the catalog"),
                    };
                    localized_hire_context(&params, persona, computer.as_ref())
                } else {
                    None
                };
            let (mut context, context_words) = match localized {
                Some((context, words)) => (context, Some(words)),
                None => {
                    let mut context = hire_context(&params, &persona_label, &catalog_sections);
                    if let Some(computer) = computer {
                        context.push('\n');
                        context.push_str(&computer_line(&computer.name));
                    }
                    append_start_folder(&mut context, &params);
                    (context, None)
                }
            };
            if let Some(configuration) = configuration {
                if configuration_titles.is_none() && !configuration.is_empty() {
                    // Freeze display names on the card now; reading an ask only reads
                    // stored rows and never asks another module for names.
                    configuration_titles = Some(
                        state
                            .manager
                            .hire_configuration_titles(
                                &selected,
                                params["start_folder"].as_str(),
                                &configuration,
                            )
                            .await,
                    );
                }
                params["configuration"] = json!(configuration);
                context.push_str(&format!(
                    "\nChanges from the persona's defaults: {}",
                    params["configuration"]
                ));
            }
            (
                HireDecisionAction::Hire { params },
                reason,
                context,
                context_words,
                attachment,
            )
        }
        Input::Retire { agent_id, reason } => (
            HireDecisionAction::Retire { agent_id },
            reason,
            RETIRE_CONTEXT.into(),
            Some(p::retire_means()),
            None,
        ),
    };
    let (question, question_words) = hire_question(&state.store, &action);
    let options = ["Approve", "Decline"]
        .into_iter()
        .map(|label| AskOption {
            label: label.into(),
            description: None,
            tradeoff: None,
            recommended: None,
        })
        .collect::<Vec<_>>();
    let ask: RecordAskInput = serde_json::from_value(json!({
        "recipientKind":"user", "askerSessionID":route.session, "question":question,
        "context":context, "whyItMatters":reason, "options":options, "askedAt":now,
    }))
    .map_err(storage)?;
    let request = state
        .store
        .record_hire_decision_with_artifact(
            &head.agent_id,
            &ask,
            &action,
            attachment
                .as_ref()
                .map(|(id, digest)| (id.as_str(), digest.as_str())),
            configuration_titles,
            Some(HireAskWords {
                question: question_words,
                context: context_words,
                why_it_matters: None,
            }),
        )
        .map_err(storage)?
        .map_err(refusal)?;
    let result = json!({"ok":true,"requestID":request.request_id,"request":request});
    crate::maybe_push_ask_transition(state, "ask.record", &json!({}), &result);
    let text = format!(
        "Filed the approval card \"{question}\" ({}). Nothing happens before the person answers; their answer reaches you as a notice.",
        request.request_id
    );
    Ok(ProgramReply::rendered(text, result))
}

pub(crate) fn hire_question(
    store: &prefrontal_core_store::AlfonsoCoreStore,
    action: &HireDecisionAction,
) -> (String, Text) {
    match action {
        HireDecisionAction::Hire { params } if params["placement"]["role"] == "workspace_head" => {
            let name = p::clean(params["name"].as_str().unwrap_or_default(), 400);
            (
                format!("Hire a new workspace head named {name}?"),
                p::hire_workspace_head(&name),
            )
        }
        HireDecisionAction::Hire { params } => {
            let name = p::clean(params["name"].as_str().unwrap_or_default(), 400);
            (
                format!("Hire a new Fonso named {name}?"),
                p::hire_fonso(&name),
            )
        }
        HireDecisionAction::Retire { agent_id } => {
            let name = store
                .with_agent_registry_read(|read| read.resolve_agent(agent_id))
                .ok()
                .and_then(Result::ok)
                .and_then(|agent| match agent {
                    prefrontal_core_store::agent_registry::ResolveAgent::Live(row) => {
                        Some(row.name)
                    }
                    _ => None,
                })
                .unwrap_or_else(|| agent_id.clone());
            let fonso = Thing::new(agent_id, &name);
            (
                format!("Retire the hired Fonso {}?", fonso.name()),
                p::retire_fonso(&fonso),
            )
        }
    }
}

/// One line per Alfonso the head proposed or supervises, so the model reads
/// sentences rather than a JSON dump.
fn list_text(hires: &[Value]) -> String {
    if hires.is_empty() {
        return "You have proposed no hires and supervise no hired Fonsos.".to_owned();
    }
    hires
        .iter()
        .map(|hire| {
            let field = |name: &str| hire[name].as_str().filter(|value| !value.is_empty());
            let mut line = format!(
                "- {} ({}): {}",
                field("name").unwrap_or("unnamed"),
                field("agent_id").unwrap_or("not started"),
                field("state").unwrap_or("unknown").replace('_', " ")
            );
            if let Some(code) = field("code") {
                line.push_str(&format!(", last result {code}"));
            }
            if let Some(ask) = field("ask_id") {
                line.push_str(&format!(", card {ask}"));
            }
            line
        })
        .collect::<Vec<_>>()
        .join("\n")
}

pub(crate) fn append_hire_computer(
    context: &mut String,
    store: &prefrontal_core_store::AlfonsoCoreStore,
    proposer: &str,
) {
    if let Some(computer) = hire_computer(store, proposer) {
        context.push('\n');
        context.push_str(&computer_line(&computer.name));
    }
}

pub(crate) struct HireComputer {
    pub id: Option<String>,
    pub name: String,
}

fn hire_computer(
    store: &prefrontal_core_store::AlfonsoCoreStore,
    proposer: &str,
) -> Option<HireComputer> {
    match store.entorhinal_residence(proposer) {
        Ok(Some(claim)) => Some(HireComputer {
            id: claim.holding_computer().map(|computer| computer.id),
            name: claim.local_computer_name()?.to_owned(),
        }),
        Ok(None) => None,
        Err(error) => {
            tracing::warn!(%error, "could not read the hire proposer's computer");
            None
        }
    }
}

fn computer_line(name: &str) -> String {
    format!("The new Fonso lives on {name}, the computer of the Fonso that proposes it.")
}

pub(crate) fn append_start_folder(context: &mut String, params: &Value) {
    if let Some(folder) = params["start_folder"].as_str() {
        context.push_str(&format!("\nStarts in the folder {folder}."));
    }
}

/// The ask's context for a person deciding on a hire, one fact per sentence.
fn hire_context(params: &Value, persona: &str, catalog_sections: &str) -> String {
    let text = |field: &str| params[field].as_str().unwrap_or_default().to_owned();
    let model = hire_model_display(params);
    if !catalog_sections.is_empty() {
        return format!(
            "Purpose: {} Tag: {}.\nPersona: {}.\n{}\nHarness: {}. Model: {}.",
            text("purpose"),
            text("tag"),
            persona,
            catalog_sections,
            text("harness"),
            model
        );
    }
    format!(
        "Purpose: {} Tag: {}. Persona: {}. Harness: {}. Model: {}.",
        text("purpose"),
        text("tag"),
        persona,
        text("harness"),
        model
    )
}

fn hire_model_display(params: &Value) -> String {
    match params.get("model") {
        Some(Value::Object(model)) => [
            model.get("provider"),
            model.get("model"),
            model.get("variant"),
        ]
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .collect::<Vec<_>>()
        .join("/"),
        _ => String::new(),
    }
}

pub(crate) fn localized_hire_context(
    params: &Value,
    persona: &str,
    computer: Option<&HireComputer>,
) -> Option<(String, Text)> {
    let purpose = params["purpose"].as_str()?;
    let tag = params["tag"].as_str()?;
    if [purpose, tag, persona]
        .into_iter()
        .any(|part| p::clean(part, 400) != part)
    {
        return None;
    }
    let harness = params["harness"].as_str()?;
    let program = Thing::new(harness, harness);
    let model_name = hire_model_display(params);
    let model_id = params["model"]["model"].as_str().unwrap_or(&model_name);
    let model = Thing::new(model_id, &model_name);
    let mut parts = vec![
        (
            format!("Purpose: {purpose}"),
            Text::joined("sentences", vec![p::hire_purpose(), Text::written(purpose)]),
        ),
        (format!("Tag: {tag}."), p::hire_tag(tag)),
        (format!("Persona: {persona}."), p::hire_persona(persona)),
        (
            format!("Program: {}.", program.name()),
            p::hire_program(&program),
        ),
        (format!("Model: {}.", model.name()), p::hire_model(&model)),
    ];
    if let Some(computer) = computer {
        let on = Thing::new(computer.id.as_deref()?, &computer.name);
        parts.push((computer_line(on.name()), p::hire_lives_on(&on)));
    }
    if let Some(folder) = params["start_folder"].as_str() {
        if p::clean(folder, 400) != folder {
            return None;
        }
        parts.push((
            format!("It starts in the folder {folder}."),
            p::hire_starts_in(folder),
        ));
    }
    let (english, words): (Vec<_>, Vec<_>) = parts.into_iter().unzip();
    let words = Text::joined("lines", words);
    words.check().ok()?;
    Some((english.join("\n"), words))
}

#[cfg(test)]
#[test]
fn hire_card_context_uses_the_display_title_instead_of_the_package_id() {
    let params = json!({"persona":"@example/persona"});
    let context = hire_context(&params, "Example Alfonso", "");
    assert!(context.contains("Persona: Example Alfonso."), "{context}");
    assert!(!context.contains("@example/persona"), "{context}");
}
