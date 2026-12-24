//! Which tool providers the plan of a new session waits for.
//!
//! Every listed provider is asked at once, and the session starts as soon as
//! all of them have answered. A provider that stays silent holds the start up
//! only while the plan can't go without it. What an unanswered provider serves
//! isn't known, so nothing here guesses at it: after [`PATIENCE`] the plan is
//! composed without the silent ones, and again after each later answer, until
//! it holds everything the session needs.

use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
    path::Path,
    sync::Mutex,
    time::Duration,
};

use futures_util::{
    future::FutureExt,
    stream::{FuturesUnordered, StreamExt},
};
use prefrontal_core_store::runner_head_typed::ProviderAbsence;
use serde_json::{Map, Value};
use subc_protocol::ErrorBody;
use tokio::time::Instant;

use super::{
    capability::{aft_notice_templates_verified, provider_names, REPOSITORY_READ},
    context_provider,
    plan::{SessionKind, AFT_PROVIDER},
    preflight::{bounded_diagnostic, Discovery, PreflightError, PreflightPort, Preflighter},
    required::UNSERVED_CODE,
    step_transform::TRANSFORM_DECLARE,
};
use crate::runner_head::provider_late;

/// How long a new session waits for every listed tool provider. After that, the
/// silent ones only hold it up while something it needs is missing.
pub const PATIENCE: Duration = Duration::from_secs(30);
/// The pause before a provider that gave no answer is asked again.
const ASK_AGAIN: Duration = Duration::from_secs(1);

const DESCRIBE: &str = "role.describe";
const CATALOG: &str = "tool.catalog";
const PLAN_UNAVAILABLE: &str = "runner_head_plan_unavailable";

/// The modules that the current attempt at a new session's plan goes without.
/// `None` for every other composition.
#[derive(Debug, Default)]
pub(super) struct LeftOut(Mutex<Option<BTreeSet<String>>>);

impl LeftOut {
    fn set(&self, modules: BTreeSet<String>) {
        *self.0.lock().unwrap() = Some(modules);
    }

    /// Whether [`compose`] repeats the attempts at this plan, so that the
    /// composition itself must not.
    pub(super) fn repeats_attempts(&self) -> bool {
        self.0.lock().unwrap().is_some()
    }

    pub(super) fn contains(&self, module: &str) -> bool {
        self.0
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(|modules| modules.contains(module))
    }

    /// The answer to a request for a module that is left out: it isn't sent.
    pub(super) fn check(&self, module: &str, stage: &'static str) -> Result<(), PreflightError> {
        if !self.contains(module) {
            return Ok(());
        }
        Err(PreflightError::Transport {
            module: module.to_owned(),
            stage,
            code: "preflight_unavailable".into(),
            message: "it gave no answer, so the new session's plan goes without it".into(),
        })
    }

    /// Whether `error` only says that a module is left out.
    pub(super) fn explains(&self, error: &PreflightError) -> bool {
        matches!(error, PreflightError::Transport { module, .. } if self.contains(module))
    }
}

/// The request that a provider didn't serve, and why.
#[derive(Debug, Clone)]
struct Failure {
    stage: &'static str,
    reason: String,
}

impl Failure {
    fn no_answer(stage: &'static str) -> Self {
        Self {
            stage,
            reason: "no answer".into(),
        }
    }
}

/// A provider that answered, with its refusal if it refused.
type Answer<'a> = (&'a str, Option<Failure>);

/// What is known about the providers so far.
#[derive(Default)]
struct Known<'a> {
    silent: BTreeSet<&'a str>,
    refused: BTreeMap<String, Failure>,
    /// Providers that said what they serve, but didn't answer a later request.
    failed: BTreeMap<String, Failure>,
    /// Those of `failed` without which the plan lacks something.
    missed: BTreeSet<String>,
}

impl<'a> Known<'a> {
    fn add(&mut self, (module, refusal): Answer<'a>) {
        self.silent.remove(module);
        if let Some(refusal) = refusal {
            self.refused.insert(module.to_owned(), refusal);
        }
        // The new answer may cover what was missing.
        self.missed.clear();
    }
}

/// Compose the plan of a new session: `attempt` composes it once, without the
/// modules that are left out at that moment. Also answers the providers that
/// the plan goes without because they were silent or refused.
///
/// A plan that lacks something required is tried again after every new answer.
/// At `deadline` the refusal names a silent provider.
pub async fn compose<T, P, F, Fut>(
    preflighter: &Preflighter<P>,
    agent: &str,
    modules: &[Value],
    cwd: &Path,
    notice_templates: bool,
    deadline: Instant,
    mut attempt: F,
) -> Result<(T, BTreeMap<String, ProviderAbsence>), ErrorBody>
where
    P: PreflightPort,
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, ErrorBody>>,
{
    let patience = (Instant::now() + PATIENCE).min(deadline);
    let names = provider_names(modules);
    let indispensable = indispensable(modules, &names);
    let last_failures = Mutex::new(BTreeMap::new());
    let mut asks: FuturesUnordered<_> = names
        .iter()
        .map(|module| {
            ask(
                preflighter,
                modules,
                module,
                cwd,
                notice_templates,
                &last_failures,
            )
        })
        .collect();
    let last_failure = |module: &str| {
        let failures = last_failures.lock().unwrap();
        failures
            .get(module)
            .cloned()
            .unwrap_or_else(|| Failure::no_answer(DESCRIBE))
    };
    let mut known = Known {
        silent: names.iter().copied().collect(),
        ..Known::default()
    };
    while !known.silent.is_empty() && Instant::now() < patience {
        wait(&mut asks, patience, &mut known).await;
    }

    // The refusal that names a provider the plan is known to need.
    let mut late: Option<ErrorBody> = None;
    loop {
        if Instant::now() >= deadline {
            let first = known.silent.first();
            return Err(late.unwrap_or_else(|| match first {
                Some(module) => provider_late(module, last_failure(module).stage),
                None => ErrorBody::new(
                    PLAN_UNAVAILABLE,
                    "The session's plan wasn't composed in time.",
                ),
            }));
        }
        if let Some(module) = indispensable.intersection(&known.silent).next() {
            late = Some(provider_late(module, last_failure(module).stage));
            wait(&mut asks, deadline, &mut known).await;
            continue;
        }
        let patient = Instant::now() < patience;
        let must_have = |module: &str, known: &Known<'_>| {
            indispensable.contains(module) || known.missed.contains(module)
        };
        let mut without: BTreeSet<String> = known.silent.iter().map(|m| (*m).to_owned()).collect();
        let dropped: BTreeSet<String> = known
            .failed
            .iter()
            .filter(|(module, failure)| {
                // A session asks only the modules it needs for their hooks
                // under this stage, and leaves the others out by itself.
                !patient && failure.stage != TRANSFORM_DECLARE && !must_have(module, &known)
            })
            .map(|(module, _)| module.clone())
            .collect();
        without.extend(dropped.iter().cloned());
        preflighter.left_out.set(without.clone());
        preflighter.reset_required_fetches();

        let limit = if patient { patience } else { deadline };
        let mut answers = Vec::new();
        let result = {
            let mut run = Box::pin(tokio::time::timeout_at(limit, attempt()));
            loop {
                tokio::select! {
                    biased;
                    result = &mut run => break result,
                    Some(answer) = asks.next(), if !asks.is_empty() => answers.push(answer),
                }
            }
        };
        let news = !answers.is_empty();
        let unanswered = preflighter.unavailable_provider();
        let error = match (result, &unanswered) {
            (Ok(Ok(plan)), None) => {
                return Ok((plan, absences(agent, &without, &known, &last_failure)));
            }
            (Ok(Ok(plan)), Some((module, stage))) if !patient => {
                without.insert(module.clone());
                known
                    .failed
                    .insert(module.clone(), Failure::no_answer(stage));
                return Ok((plan, absences(agent, &without, &known, &last_failure)));
            }
            (Ok(Err(error)), None) => {
                if without.is_empty() || !lacks_something(&error) {
                    return Err(error);
                }
                late = None;
                // The others were asked again and answered.
                known.failed.retain(|module, _| dropped.contains(module));
                known.missed.extend(dropped.iter().cloned());
                for answer in answers {
                    known.add(answer);
                }
                if !news {
                    // Without a new answer only a provider that failed before
                    // can still change the plan.
                    let until = if dropped.is_empty() {
                        deadline
                    } else {
                        (Instant::now() + ASK_AGAIN).min(deadline)
                    };
                    wait(&mut asks, until, &mut known).await;
                }
                continue;
            }
            (Ok(Ok(_)), Some(_)) => None,
            (Ok(Err(error)), Some(_)) => Some(error),
            // An earlier attempt's refusal also names the capability that the
            // module's hooks are needed for.
            (Err(_), Some((_, TRANSFORM_DECLARE))) if late.is_some() => None,
            (Err(_), Some((module, stage))) => Some(provider_late(module, stage)),
            // The time to wait for every provider is over in the middle of an
            // attempt that wasn't waiting for one. Go on with a full one.
            (Err(_), None) => {
                for answer in answers {
                    known.add(answer);
                }
                continue;
            }
        };
        // A module that had answered gave no answer to a later request.
        for answer in answers {
            known.add(answer);
        }
        let (module, stage) = unanswered.expect("matched above");
        let hold = patient || stage == TRANSFORM_DECLARE || must_have(&module, &known);
        known.failed.insert(module, Failure::no_answer(stage));
        late = error.or(late);
        if hold {
            let until = (Instant::now() + ASK_AGAIN).min(limit);
            wait(&mut asks, until, &mut known).await;
        }
    }
}

/// Wait for the next answers, at most until `until`.
async fn wait<'a, Ask>(asks: &mut FuturesUnordered<Ask>, until: Instant, known: &mut Known<'a>)
where
    Ask: Future<Output = Answer<'a>>,
{
    if asks.is_empty() {
        tokio::time::sleep_until(until).await;
        return;
    }
    if let Ok(Some(answer)) = tokio::time::timeout_at(until, asks.next()).await {
        known.add(answer);
        while let Some(Some(answer)) = asks.next().now_or_never() {
            known.add(answer);
        }
    }
}

/// The listed providers without which no plan is composed, whatever the others
/// answer. A chat's compaction is fixed when it starts, so it can't get the
/// context provider later, and Basal owns the approvals of the head's flows.
fn indispensable<'a>(modules: &[Value], names: &[&'a str]) -> BTreeSet<&'a str> {
    let claimants: BTreeSet<_> = modules
        .iter()
        .filter(|entry| context_provider::claims(entry))
        .filter_map(|entry| entry["module_id"].as_str())
        .collect();
    names
        .iter()
        .copied()
        .filter(|name| {
            *name == crate::flow_relay::BASAL_MODULE_ID
                || claimants.len() == 1 && claimants.contains(name)
        })
        .collect()
}

/// Whether another provider's answer can still turn this refusal into a plan.
fn lacks_something(error: &ErrorBody) -> bool {
    matches!(error.code.as_str(), UNSERVED_CODE | PLAN_UNAVAILABLE)
}

fn absences(
    agent: &str,
    without: &BTreeSet<String>,
    known: &Known<'_>,
    last_failure: impl Fn(&str) -> Failure,
) -> BTreeMap<String, ProviderAbsence> {
    let now = crate::clock::now_ms();
    let silent = without.iter().map(|module| {
        let failure = known.failed.get(module).cloned();
        (module, failure.unwrap_or_else(|| last_failure(module)))
    });
    let refused = known
        .refused
        .iter()
        .map(|(m, refusal)| (m, refusal.clone()));
    let failures: BTreeMap<_, _> = silent.chain(refused).collect();
    failures
        .into_iter()
        .map(|(module, Failure { stage, reason })| {
            tracing::warn!(agent_id = agent, module = %module, stage, reason = %reason, "session_started_without_tool_provider");
            (
                module.clone(),
                ProviderAbsence::left_out(now, stage, &reason),
            )
        })
        .collect()
}

/// Ask one provider what it serves until it answers or refuses.
async fn ask<'a, P: PreflightPort>(
    preflighter: &Preflighter<P>,
    modules: &[Value],
    module: &'a str,
    cwd: &Path,
    notice_templates: bool,
    last_failures: &Mutex<BTreeMap<&'a str, Failure>>,
) -> Answer<'a> {
    loop {
        let asked = read_catalogs(preflighter, modules, module, cwd, notice_templates).await;
        let Err((stage, error)) = asked else {
            return (module, None);
        };
        let failure = Failure {
            stage,
            reason: bounded_diagnostic(&error.to_string()),
        };
        if !error.is_retryable() {
            return (module, Some(failure));
        }
        last_failures.lock().unwrap().insert(module, failure);
        tokio::time::sleep(ASK_AGAIN).await;
    }
}

/// Read the catalogs that composition reads from every provider, so that it
/// finds them in the cache.
async fn read_catalogs<P: PreflightPort>(
    preflighter: &Preflighter<P>,
    modules: &[Value],
    module: &str,
    cwd: &Path,
    notice_templates: bool,
) -> Result<(), (&'static str, PreflightError)> {
    let discovery = preflighter
        .discover_provider(modules, module, cwd)
        .await
        .map_err(|error| (DESCRIBE, error))?;
    if discovery != Discovery::Confirmed {
        return Ok(());
    }
    let notice_templates =
        notice_templates && module == AFT_PROVIDER && aft_notice_templates_verified(modules);
    let catalog = async |preset: &str, params: &Map<String, Value>| {
        let params = preflighter.catalog_params(module, params);
        let mut key = preflighter.key(module, cwd, preset, &params);
        key.notice_templates = notice_templates;
        preflighter
            .manifest_request_for_key(key, &params, false)
            .await
            .map_err(|error| (CATALOG, error))
    };
    let default = catalog("", &Map::new()).await?;
    // The context provider's request depends on whether the session compacts.
    if modules
        .iter()
        .any(|entry| entry["module_id"] == module && context_provider::claims(entry))
    {
        return Ok(());
    }
    let head = SessionKind::Head;
    let Some(preset) = preflighter.listed_preset(module, &default, head.role_preset()) else {
        return Ok(());
    };
    let serves_repository = preflighter
        .cache
        .role_description(module)
        .is_none_or(|role| {
            role.tool_capabilities.is_empty()
                || role
                    .tool_capabilities
                    .iter()
                    .any(|tag| tag == REPOSITORY_READ)
        });
    let params = match head.aft_params() {
        Value::Object(params) if serves_repository => params,
        _ => Map::new(),
    };
    catalog(preset, &params).await.map(|_| ())
}

#[cfg(test)]
#[path = "new_session_tests.rs"]
mod tests;
