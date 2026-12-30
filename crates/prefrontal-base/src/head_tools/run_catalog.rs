//! The catalog a program runs with: every provider that serves programs is
//! asked at once, and the answers are put together in the daemon's module
//! order, whichever arrives first.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::Arc;

use serde_json::{json, Value};
use subc_protocol::ErrorBody;

use super::plugin_programs;
use super::run_catalog_cache::RunCatalogRead;
use super::run_catalog_observations::{
    reply_admission_cause, RunCatalogObservations, RunProviderFailure, RunProviderObservation,
};
use super::HeadTools;
use crate::fetch_plan::head_selection::{
    runner_plexus_search_capabilities, runner_provider_tools, CatalogPreset, HeadSelection,
};
use crate::fetch_plan::plan::has_runner_head_core_item;
use crate::fetch_plan::preflight::{
    catalog_claims_tool_provider, manifest_from_answer_for_preset, omit_unserved_tools,
    omitted_tool_names, presets_from_answer, remove_tools_param, Manifest, TOOLS_MISSING_PARAM,
};
use crate::flow_relay::HeadScope;
pub(super) use crate::run_catalog::RunCatalog;
pub(crate) use crate::run_catalog::{CatalogAnswer, CatalogReads, ProviderAnswer};
use crate::runner_head_tools::{
    is_cerebellum_head_tool, is_plexus_head_search, is_plexus_head_search_capability,
    plexus_search_names, CEREBELLUM_HEAD_PROVIDER, PLEXUS_HEAD_PROVIDER, PLEXUS_HEAD_SEARCH,
};

/// What all modules of one program's catalog have in common.
struct Run<'a> {
    root: &'a Path,
    scope: &'a HeadScope,
    selection: Option<&'a HeadSelection>,
    worker_plan: Option<&'a Value>,
    head_plan: Option<&'a Value>,
    /// The head's plan, when a runner serves the head core's tools directly.
    runner_plan: Option<&'a Value>,
    compaction_provider: Option<&'a str>,
    observed: bool,
}

/// What one module contributes, decided before any provider is asked.
enum Ask<'a> {
    /// Nothing to ask. `cause` is observed; `no_tools` empties the module's
    /// tool list, which otherwise stays as the daemon catalog has it.
    Nothing {
        cause: Option<&'static str>,
        no_tools: bool,
    },
    NoModuleId,
    /// Service Connections or Cerebellum under a runner's plan: only the tools
    /// that plan admits.
    Direct {
        plan: &'a Value,
        request: Option<CatalogPreset>,
    },
    Provider {
        preset: Option<String>,
        request: Value,
    },
}

/// One module's answers, with everything the fold reports about reading them.
#[derive(Default)]
struct Answer {
    preset: Option<String>,
    /// `None` when there was no request to send.
    reply: Option<Result<Arc<CatalogAnswer>, ErrorBody>>,
    /// Whether the reply may stand in for the executor's own read of this
    /// module (see [`HeadTools::prepare_request`]).
    complete: bool,
    /// Plugin tags the agent holds, read for Service Connections alone.
    granted: Option<BTreeSet<String>>,
    grants_error: Option<String>,
    omitted: Vec<Vec<String>>,
    failures: Vec<RunProviderFailure>,
    reads: CatalogReads,
}

fn declares_runs(module: &Value) -> bool {
    module["capabilities"]["provides"]
        .as_array()
        .is_some_and(|caps| {
            caps.iter()
                .any(|cap| cap == "call-modes/v1" || cap == "agent-run-scopes/v1")
        })
}

fn claims_tool_provider(module: &Value, id: &str) -> bool {
    catalog_claims_tool_provider(std::slice::from_ref(module), id)
}

fn tool_role(tools: impl serde::Serialize) -> Value {
    json!([{"role":"tool_provider", "tools":tools}])
}

fn parse(id: &str, answer: &Value, preset: Option<&str>) -> Result<Manifest, ErrorBody> {
    manifest_from_answer_for_preset(id, answer, preset)
        .map_err(|error| ErrorBody::new(error.code(), &error.to_string()))
}

impl Run<'_> {
    fn observed_head(&self) -> bool {
        self.observed && self.worker_plan.is_none()
    }
}

fn decide<'a>(run: &Run<'a>, module: &Value) -> Ask<'a> {
    let nothing = |cause| Ask::Nothing {
        cause: Some(cause),
        no_tools: false,
    };
    let id = module["module_id"].as_str();
    if !declares_runs(module) {
        return Ask::Nothing {
            cause: id
                .filter(|id| run.observed_head() && claims_tool_provider(module, id))
                .map(|_| "no_run_capability"),
            no_tools: false,
        };
    }
    let Some(id) = id else {
        return Ask::NoModuleId;
    };
    if let Some(plan) = run
        .runner_plan
        .filter(|_| matches!(id, PLEXUS_HEAD_PROVIDER | CEREBELLUM_HEAD_PROVIDER))
    {
        if !claims_tool_provider(module, id) {
            return Ask::Nothing {
                cause: Some("no_direct_catalog_request"),
                no_tools: true,
            };
        }
        let direct_item = || {
            plan["tool_items"]
                .as_array()
                .into_iter()
                .flatten()
                .find(|item| {
                    item["provider"] == id
                        && if id == PLEXUS_HEAD_PROVIDER {
                            item["preset"] == "head"
                        } else {
                            item.get("preset").is_none()
                        }
                })
                .map(CatalogPreset::from_wire_item)
        };
        return Ask::Direct {
            plan,
            request: run
                .selection
                .and_then(|selection| selection.runner_provider_request(id))
                .cloned()
                .or_else(direct_item),
        };
    }
    if !claims_tool_provider(module, id) {
        return nothing("no_tool_provider_claim");
    }
    // Core's chat preset omits tools that it serves only to programs.
    let planned = run
        .worker_plan
        .or_else(|| {
            run.head_plan
                .filter(|_| !matches!(id, PLEXUS_HEAD_PROVIDER | CEREBELLUM_HEAD_PROVIDER))
        })
        .filter(|_| !prefrontal_core::is_self(id))
        .and_then(|plan| plan["tool_items"].as_array())
        .and_then(|items| items.iter().find(|item| item["provider"] == id))
        .map(CatalogPreset::from_plan_item);
    let request = if let Some(selection) = run.selection.filter(|selection| {
        (!selection.runner_providers_only || selection.providers.contains_key(id))
            && !prefrontal_core::is_self(id)
    }) {
        // A provider that neither the persona nor the person chose anything of keeps
        // its default tools in the chat. The selection doesn't name it, the plan does.
        match selection.providers.get(id).or(planned.as_ref()) {
            Some(provider) => Some(provider),
            None if selection.mail.contains_key(id) => None,
            None => return nothing("provider_not_selected"),
        }
    } else {
        planned.as_ref()
    };
    let preset = request.and_then(|request| request.preset.clone());
    let mut request = request.map_or_else(|| json!({}), CatalogPreset::request);
    if run.compaction_provider == Some(id) {
        request["params"]["compacting"] = json!(true);
    }
    Ask::Provider { preset, request }
}

impl HeadTools {
    pub(super) async fn run_catalog_inner(
        &self,
        root: &Path,
        scope: &HeadScope,
        selection: Option<&HeadSelection>,
        worker_plan: Option<&Value>,
        mut observations: Option<&mut RunCatalogObservations>,
    ) -> Result<RunCatalog, String> {
        let head_plan = if worker_plan.is_some() || scope.agent_id.is_empty() {
            None
        } else {
            crate::codemode_scope::head_run_plan(
                &self.store,
                &scope.agent_id,
                &scope.harness,
                &scope.session_id,
            )
            .map_err(|error| error.message)?
        };
        let run = Run {
            root,
            scope,
            selection,
            worker_plan,
            head_plan: head_plan.as_ref(),
            runner_plan: head_plan
                .as_ref()
                .filter(|plan| has_runner_head_core_item(plan)),
            compaction_provider: head_plan.as_ref().and_then(|plan| {
                plan["composition"]["compaction"]["provider"]
                    .as_str()
                    .or_else(|| plan["compaction_item"]["provider"].as_str())
            }),
            observed: observations.is_some(),
        };
        let mut modules = self.port.modules().await?;
        let asks: Vec<_> = modules.iter().map(|module| decide(&run, module)).collect();
        let answers = futures_util::future::join_all(
            modules
                .iter()
                .zip(&asks)
                .map(|(module, ask)| self.ask_provider(&run, module, ask)),
        )
        .await;

        // Core's answer to the read above describes the agent's scope, where its
        // program tools have other modes than on the program's own scope.
        let own_answer = (run.observed
            && modules
                .iter()
                .filter_map(|module| module["module_id"].as_str())
                .any(prefrontal_core::is_self))
        .then(|| self.run_catalogs.own_answer(&modules))
        .transpose()
        .unwrap_or_else(|error| {
            tracing::warn!(code = %error.code, error = %error.message,
                    "core's own catalog could not be made for a program's scope");
            None
        });

        let mut live_plugin_tools = BTreeSet::new();
        let mut provider_answers = BTreeMap::new();
        for ((module, ask), mut answer) in modules.iter_mut().zip(&asks).zip(answers) {
            let id = module["module_id"].as_str().map(str::to_owned);
            for omitted in &answer.omitted {
                self.omitted_tool_warnings.warn(
                    &scope.agent_id,
                    id.as_deref().unwrap_or_default(),
                    omitted,
                );
            }
            if let Some(observations) = observations.as_mut() {
                observations.failures.append(&mut answer.failures);
                observations.reads.total += answer.reads.total;
                observations.reads.cached += answer.reads.cached;
            }
            let mut record = |preset: Option<&str>, count, refusal, cause| {
                if let (Some(observations), Some(id)) = (observations.as_mut(), id.as_deref()) {
                    observations.providers.push(RunProviderObservation::new(
                        id, preset, count, refusal, cause,
                    ));
                }
            };
            match (ask, id.as_deref()) {
                (Ask::Nothing { cause, no_tools }, _) => {
                    if let Some(cause) = cause {
                        record(None, None, None, cause);
                    }
                    if *no_tools {
                        module["roles"] = tool_role([(); 0]);
                    }
                }
                (Ask::NoModuleId, _) | (_, None) => {
                    return Err("run provider has no module id".into())
                }
                (Ask::Direct { plan, .. }, Some(id)) => {
                    let (tools, plugins) = self.admit_direct(&run, id, plan, &answer, &mut record);
                    if let Some(tools) = tools {
                        live_plugin_tools.extend(plugins);
                        module["roles"] = tool_role(tools);
                        keep_answer(&mut provider_answers, id, answer);
                    } else {
                        module["roles"] = tool_role([(); 0]);
                    }
                }
                (Ask::Provider { preset, .. }, Some(id)) => {
                    let tools = self.fold_provider(
                        &run,
                        module,
                        id,
                        preset.as_deref(),
                        &answer,
                        &mut record,
                    )?;
                    if let Some(tools) = tools {
                        module["roles"] = tool_role(tools);
                        if prefrontal_core::is_self(id) {
                            answer.complete = own_answer.is_some();
                            answer.reply = own_answer.clone().map(Ok);
                        }
                        keep_answer(&mut provider_answers, id, answer);
                    } else {
                        module["roles"] = tool_role([(); 0]);
                    }
                }
            }
        }
        if !scope.agent_id.is_empty() {
            drop_relayed_copies(&mut modules, run.runner_plan.is_some());
        }
        Ok(RunCatalog {
            modules,
            live_plugin_tools,
            answers: provider_answers,
        })
    }

    async fn ask_provider(&self, run: &Run<'_>, module: &Value, ask: &Ask<'_>) -> Answer {
        let Some(id) = module["module_id"].as_str() else {
            return Answer::default();
        };
        match ask {
            Ask::Nothing { .. } | Ask::NoModuleId => Answer::default(),
            Ask::Direct { plan, request } => {
                self.ask_direct(run, module, id, plan, request.clone())
                    .await
            }
            Ask::Provider { preset, request } => {
                let mut answer = Answer {
                    preset: preset.clone(),
                    ..Answer::default()
                };
                let mut request = request.clone();
                answer.complete = self
                    .prepare_request(run, module, id, &mut request, false)
                    .await;
                let reply = self
                    .read_provider(run, module, id, request, &mut answer)
                    .await;
                answer.reply = Some(reply);
                answer
            }
        }
    }

    /// Service Connections needs its steps one after another: the agent's
    /// plugin grants, the current names of the plan's searches, then the
    /// request that names both.
    async fn ask_direct(
        &self,
        run: &Run<'_>,
        module: &Value,
        id: &str,
        plan: &Value,
        request: Option<CatalogPreset>,
    ) -> Answer {
        let mut answer = Answer::default();
        if id == PLEXUS_HEAD_PROVIDER {
            answer.granted = Some(
                match self.port.granted_plugin_tags(&run.scope.agent_id).await {
                    Ok(tags) => tags,
                    Err(error) => {
                        answer.grants_error = Some(error);
                        BTreeSet::new()
                    }
                },
            );
        }
        let request = request.or_else(|| {
            (answer.granted.as_ref().is_some_and(|tags| !tags.is_empty())
                || run
                    .selection
                    .is_some_and(|selection| selection.mail.contains_key(id)))
            .then(|| CatalogPreset {
                preset: (id == PLEXUS_HEAD_PROVIDER).then(|| "head".into()),
                params: Default::default(),
            })
        });
        let Some(request) = request else {
            return answer;
        };
        answer.preset = request.preset.clone();
        let reply = self
            .send_direct(run, module, id, plan, request, &mut answer)
            .await;
        answer.reply = Some(reply);
        answer
    }

    async fn send_direct(
        &self,
        run: &Run<'_>,
        module: &Value,
        id: &str,
        plan: &Value,
        mut request: CatalogPreset,
        answer: &mut Answer,
    ) -> Result<Arc<CatalogAnswer>, ErrorBody> {
        let mail = run.selection.and_then(|selection| selection.mail.get(id));
        if let Some(tags) = answer.granted.clone() {
            let search = runner_plexus_search_capabilities(plan, run.selection);
            // Never replay names from an applied plan: the provider
            // can rename a search without changing its capability.
            // The plan's `tools_missing` choice still applies to
            // the names chosen below.
            let omit = request.params.contains_key(TOOLS_MISSING_PARAM);
            remove_tools_param(&mut request.params);
            request.params.remove("direct");
            request.params.insert("capabilities".into(), json!(search));
            if search.len() < PLEXUS_HEAD_SEARCH.len() || !tags.is_empty() || mail.is_some() {
                let mut selectors = Vec::new();
                if !search.is_empty() {
                    let discovery = if mail.is_some() {
                        CatalogPreset {
                            preset: request.preset.clone(),
                            params: Default::default(),
                        }
                        .request()
                    } else {
                        request.request()
                    };
                    let discovery = self
                        .read_provider(run, module, id, discovery, answer)
                        .await?;
                    let manifest = parse(id, &discovery, request.preset.as_deref())?;
                    let names =
                        plexus_search_names(&manifest.tools, &search, false).ok_or_else(|| {
                            ErrorBody::new(
                                "head_catalog_selection_mismatch",
                                "search capability discovery mismatch",
                            )
                        })?;
                    selectors.extend(names.into_iter().map(str::to_owned));
                }
                selectors.extend(tags);
                selectors.extend(mail.cloned());
                if mail.is_some() {
                    // The live search names above already encode the search subset.
                    selectors.sort();
                    selectors.dedup();
                    request.params.remove("capabilities");
                }
                request.params.insert("tools".into(), json!(selectors));
                omit_unserved_tools(&mut request.params, omit);
            }
        } else if let Some(mail) = mail {
            // Cerebellum uses `tools` for the head's context and `direct` for
            // the descriptors returned to this program, not to the model.
            for key in ["tools", "direct"] {
                let mut names = request
                    .params
                    .remove(key)
                    .and_then(|names| names.as_array().cloned())
                    .unwrap_or_default();
                if !names.iter().any(|name| name == mail.as_str()) {
                    names.push(json!(mail));
                }
                request.params.insert(key.into(), json!(names));
            }
        }
        let mut request = request.request();
        answer.complete = self
            .prepare_request(run, module, id, &mut request, mail.is_some())
            .await;
        self.read_provider(run, module, id, request, answer).await
    }

    /// Ask the provider to say why tools it used to list are gone, when it can,
    /// and return whether its answer may stand in for the read the program's
    /// executor would otherwise make. Nothing here reads those notices; they
    /// travel to the executor inside the provider's own answer.
    ///
    /// An answer to a selected read (a preset, or named tools) never names the
    /// removed tools. So the executor must ask such a provider itself, or a
    /// program would read "no such tool" instead of who switched the tool off.
    /// The same holds when the provider didn't say whether it has notices.
    async fn prepare_request(
        &self,
        run: &Run<'_>,
        module: &Value,
        id: &str,
        request: &mut Value,
        omit_if_advertised: bool,
    ) -> bool {
        if (!run.observed && !omit_if_advertised) || starting(module) {
            return false;
        }
        let role = self
            .run_catalogs
            .catalog_role(&self.port, id, module, run.root, run.scope)
            .await;
        if omit_if_advertised {
            if let Some(params) = request["params"].as_object_mut() {
                params.remove(TOOLS_MISSING_PARAM);
                omit_unserved_tools(params, role.is_some_and(|role| role.omit));
            }
        }
        match role.map(|role| role.removed) {
            Some(true) if run.observed => {
                let selected =
                    request.get("preset").is_some() || request["params"].get("tools").is_some();
                if !selected {
                    request["params"]["removed"] = json!(true);
                }
                !selected
            }
            Some(false) => run.observed,
            _ => false,
        }
    }

    async fn read_provider(
        &self,
        run: &Run<'_>,
        module: &Value,
        id: &str,
        request: Value,
        into: &mut Answer,
    ) -> Result<Arc<CatalogAnswer>, ErrorBody> {
        let reply = if run.observed && starting(module) {
            Err(ErrorBody::new(
                "module_warming",
                module["state"].as_str().unwrap_or_default(),
            ))
        } else {
            into.reads.total += 1;
            self.run_catalogs
                .read(
                    &self.port,
                    RunCatalogRead {
                        module: id,
                        entry: module,
                        root: run.root,
                        request,
                        scope: run.scope,
                    },
                )
                .await
        };
        match reply {
            Ok((answer, cached)) => {
                into.reads.cached += usize::from(cached);
                into.omitted.push(omitted_tool_names(&answer));
                Ok(answer)
            }
            Err(error) => {
                into.failures.push(RunProviderFailure::new(id, &error));
                Err(error)
            }
        }
    }

    /// The tools of a runner's direct provider, when its answer matches what
    /// the plan and the agent's grants admit, and which of them are plugin
    /// tools.
    fn admit_direct(
        &self,
        run: &Run<'_>,
        id: &str,
        plan: &Value,
        answer: &Answer,
        record: &mut impl FnMut(Option<&str>, Option<usize>, Option<String>, &'static str),
    ) -> (Option<Vec<Value>>, BTreeSet<String>) {
        let none = (None, BTreeSet::new());
        if let Some(error) = &answer.grants_error {
            tracing::warn!(agent = %run.scope.agent_id, provider = id, %error,
                "program catalog left out plugin tools because plugin access could not be read");
        }
        let preset = answer.preset.as_deref();
        let Some(reply) = &answer.reply else {
            record(None, None, None, "no_direct_catalog_request");
            return none;
        };
        let count = reply
            .as_ref()
            .ok()
            .and_then(|answer| answer["tools"].as_array().map(Vec::len));
        let manifest = match reply {
            Ok(answer) => parse(id, answer, preset),
            Err(error) => Err(error.clone()),
        };
        let manifest = match manifest {
            Ok(manifest) => manifest,
            Err(error) => {
                tracing::warn!(provider = id, code = %error.code, error = %error.message, "codemode_head_catalog_unavailable");
                record(preset, count, Some(error.code), "catalog_refused");
                return none;
            }
        };
        let search = runner_plexus_search_capabilities(plan, run.selection);
        let expected = runner_provider_tools(plan, run.selection, id);
        let mail = run.selection.and_then(|selection| selection.mail.get(id));
        let selected_mail = |tool: &&crate::fetch_plan::plan::ComposedTool| {
            mail.is_some_and(|mail| {
                &tool.name == mail
                    && tool
                        .capabilities
                        .iter()
                        .any(|tag| tag == crate::fetch_plan::mail::CAPABILITY)
            })
        };
        let actual: BTreeSet<_> = manifest
            .tools
            .iter()
            .filter(|tool| !selected_mail(tool))
            .map(|tool| tool.name.as_str())
            .collect();
        let mut plugins = BTreeSet::new();
        let admitted = if let Some(grants) = &answer.granted {
            let (extensions, searches): (Vec<_>, Vec<_>) = manifest
                .tools
                .iter()
                .filter(|tool| !selected_mail(tool))
                .partition(|tool| {
                    tool.capabilities
                        .iter()
                        .any(|tag| plugin_programs::is_plugin_tag(tag))
                });
            plexus_search_names(searches, &search, true).is_some()
                && extensions.into_iter().all(|tool| {
                    !tool
                        .capabilities
                        .iter()
                        .any(|tag| is_plexus_head_search_capability(tag))
                        && plugin_programs::granted_extra(&tool.capabilities, grants)
                        && plugins.insert(tool.name.clone())
                })
        } else {
            // A name the provider reported as omitted is one
            // it no longer serves, not a selection mismatch.
            expected
                .iter()
                .filter(|name| !manifest.omitted.iter().any(|gone| gone == *name))
                .eq(actual.iter())
        };
        if admitted
            && actual.len() + manifest.tools.iter().filter(selected_mail).count()
                == manifest.tools.len()
        {
            record(preset, count, None, reply_admission_cause(count));
            (Some(manifest.catalog_tools), plugins)
        } else {
            record(preset, count, None, "direct_selection_mismatch");
            tracing::warn!(
                provider = id,
                ?expected,
                ?search,
                ?actual,
                "codemode_head_catalog_selection_mismatch"
            );
            none
        }
    }

    /// The tools an ordinary provider contributes, or `None` when its read
    /// failed. A malformed answer refuses the whole program.
    fn fold_provider(
        &self,
        run: &Run<'_>,
        module: &Value,
        id: &str,
        preset: Option<&str>,
        answer: &Answer,
        record: &mut impl FnMut(Option<&str>, Option<usize>, Option<String>, &'static str),
    ) -> Result<Option<Value>, String> {
        // Modes belong to the live tool catalog, not the manifest's tools.
        // A failed read contributes no tools. The open handler decides
        // whether the failure can be left out of the run.
        let answer = match answer
            .reply
            .as_ref()
            .expect("an asked provider has a reply")
        {
            Ok(answer) => answer,
            Err(error) => {
                if run.observed_head() {
                    self.warn_empty_run_catalog(
                        run.scope,
                        &RunProviderObservation::new(
                            id,
                            preset,
                            None,
                            Some(error.code.clone()),
                            "catalog_refused",
                        ),
                    );
                }
                tracing::warn!(
                    provider = id,
                    code = %error.code,
                    error = %error.message,
                    "program catalog left out a provider that didn't answer"
                );
                return Ok(None);
            }
        };
        presets_from_answer(id, answer, preset).map_err(|error| error.to_string())?;
        let mut listed = answer["tools"]
            .as_array()
            .ok_or_else(|| format!("{id}: catalog has no tools array"))?
            .clone();
        let count = Some(listed.len());
        if id == PLEXUS_HEAD_PROVIDER {
            listed.retain(|tool| !plugin_programs::carries_plugin_tag(tool));
        }
        let mut tools = Value::Array(listed);
        record(preset, count, None, reply_admission_cause(count));
        if module["capabilities"]["provides"]
            .as_array()
            .is_some_and(|caps| {
                caps.iter()
                    .any(|cap| cap == crate::codemode_head::CAPABILITY)
            })
        {
            // The provider's own catalog lists its program-only tools as
            // codemode-only. The run catalog also tags shared classic
            // tools as head program tools, so the parent scope filters
            // all of them out for runs whose parent is not a head.
            crate::codemode_head::declare_modes(&mut tools);
            crate::codemode_head::declare_run_modes(&mut tools);
            if run.scope.agent_id.is_empty() {
                // Remove head-only names before collision detection, so a
                // new head relay cannot shadow a worker's provider tool.
                tools.as_array_mut().expect("run tools").retain(|tool| {
                    !tool["capabilities"].as_array().is_some_and(|caps| {
                        caps.iter()
                            .filter_map(Value::as_str)
                            .any(crate::codemode_head::is_program_tool_tag)
                    })
                });
            }
        }
        Ok(Some(tools))
    }
}

#[cfg(test)]
#[path = "run_catalog_mail_tests.rs"]
mod mail_tests;

/// A provider the daemon is starting can't answer yet, so it isn't asked.
fn starting(module: &Value) -> bool {
    matches!(module["state"].as_str(), Some("starting" | "restarting"))
}

fn keep_answer(answers: &mut BTreeMap<String, ProviderAnswer>, id: &str, answer: Answer) {
    if let Some(Ok(reply)) = answer.reply.filter(|_| answer.complete) {
        answers.insert(
            id.to_owned(),
            ProviderAnswer {
                preset: answer.preset,
                answer: reply,
            },
        );
    }
}

/// Remove tools a head reaches through their owner from every other module.
fn drop_relayed_copies(modules: &mut [Value], managed: bool) {
    for module in modules {
        let id = module["module_id"].as_str();
        let is_core = id.is_some_and(prefrontal_core::is_self);
        if (managed && matches!(id, Some(PLEXUS_HEAD_PROVIDER | CEREBELLUM_HEAD_PROVIDER)))
            || (!managed && is_core)
        {
            continue;
        }
        for role in module["roles"].as_array_mut().into_iter().flatten() {
            if let Some(tools) = role["tools"].as_array_mut() {
                tools.retain(|tool| {
                    if managed {
                        !tool["name"].as_str().is_some_and(|name| {
                            is_plexus_head_search(name) || is_cerebellum_head_tool(name)
                        })
                    } else {
                        // Heads without runner plans still use the legacy relay.
                        tool["name"] != crate::web_search_relay::WEB_SEARCH_TOOL_NAME
                    }
                });
            }
        }
    }
}
