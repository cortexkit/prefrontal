use std::{future::Future, time::Duration};

use prefrontal_base::{
    agent_details::runner_harnesses_from_catalog, agent_hire::HireHarness,
    catalog_follower::shared_daemon_catalog_consumer, harness_move::start::harness_title,
    llm_runner_consumer::parse_envelope, route_open,
};
use prefrontal_core_module::manager_runtime::ManagerRuntime;
use serde::Serialize;
use serde_json::{json, Map, Value};
use subc_client_rs::{CallOptions, HandlerOutcome};
use subc_protocol::{BindIdentity, RouteTarget};

use crate::{
    error_outcome, harness_switch_app, operator_app_authority, result_outcome, RouteContext,
};

#[cfg(test)]
#[path = "chat_hosts/tests.rs"]
mod tests;

pub(crate) const METHOD: &str = "chat.hosts";
const CATALOG_WAIT: Duration = Duration::from_secs(1);
const RUNNER_WAIT: Duration = Duration::from_secs(3);

#[derive(Serialize)]
struct Host<'a> {
    runner: &'a str,
    harness: &'a str,
    title: &'a str,
    state: &'a str,
    hire: bool,
    quick_session: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    can_leave: Option<bool>,
}

pub(super) async fn serve(
    manager: &ManagerRuntime,
    route: Option<&RouteContext>,
    params: Value,
) -> HandlerOutcome {
    if !operator_app_authority::operator_app(route.filter(|route| route.scope.is_none())) {
        return error_outcome(
            "operator_carrier_required",
            "chat.hosts requires an attested operator app route",
        );
    }
    if !params.is_null() && !params.as_object().is_some_and(Map::is_empty) {
        return error_outcome("invalid_params", "chat.hosts takes no parameters");
    }
    let catalog = match tokio::time::timeout(CATALOG_WAIT, manager.daemon_catalog_modules()).await {
        Ok(Ok(modules)) => modules,
        _ => {
            return error_outcome(
                "catalog_unavailable",
                "This computer's list of programs couldn't be read. Try again in a moment.",
            )
        }
    };
    result_outcome(
        read(&catalog, |runner, harness| {
            describe(manager, runner, harness)
        })
        .await,
    )
}

pub(in crate::app_operation) async fn describe(
    manager: &ManagerRuntime,
    runner: String,
    harness: String,
) -> Option<Value> {
    let consumer =
        shared_daemon_catalog_consumer(manager.connection_file(), &manager.catalog_consumer())
            .await
            .ok()?;
    let reply = route_open::call(
        &consumer,
        RouteTarget::ManagementSurface { module_id: runner },
        BindIdentity::new(harness, "prefrontal-chat-hosts"),
        br#"{"method":"role.describe","params":{"serves":true}}"#.to_vec(),
        CallOptions {
            timeout: RUNNER_WAIT,
            ..CallOptions::default()
        },
    )
    .await
    .ok()?;
    parse_envelope::<Map<String, Value>>("role.describe", &reply)
        .ok()
        .map(Value::Object)
}

async fn read<F>(catalog: &[Value], describe: impl Fn(String, String) -> F) -> Value
where
    F: Future<Output = Option<Value>>,
{
    let mut runners = runner_harnesses_from_catalog(catalog);
    // Older Model Runner versions declare a runner slot without harnesses and
    // report models in `entries`. They still take the `broca` host name.
    if catalog.iter().any(|module| {
        module["module_id"] == "broca"
            && module["role_declarations"]["routing/v1"]["runner"].is_object()
    }) {
        let broca = runners.entry("broca".into()).or_default();
        if broca.is_empty() {
            broca.insert("broca".into());
        }
    }
    let answers =
        futures_util::future::join_all(runners.into_iter().filter_map(|(runner, harnesses)| {
            let bind = harnesses
                .iter()
                .min_by_key(|harness| order(harness))?
                .clone();
            let ask = describe(runner.clone(), bind);
            Some(async move {
                let answer = tokio::time::timeout(RUNNER_WAIT, ask).await.ok().flatten();
                (runner, harnesses, answer)
            })
        }))
        .await;

    let mut hosts = Vec::new();
    for (runner, harnesses, answer) in &answers {
        for harness in harnesses {
            let hire =
                HireHarness::parse(harness).is_some_and(|host| host.runner_module() == runner);
            let quick_session = super::quick_sessions::host(runner, harness).is_ok();
            if !hire && !quick_session {
                continue;
            }
            let can_leave = harness_switch_app::can_leave_declared(
                harness,
                answer.as_ref(),
                answers
                    .iter()
                    .filter(|(other, _, _)| other != runner)
                    .map(|(_, _, reply)| reply.as_ref()),
            );
            hosts.push(Host {
                runner,
                harness,
                title: harness_title(harness),
                state: state(runner, harness, answer.as_ref()),
                hire,
                quick_session,
                can_leave,
            });
        }
    }
    hosts.sort_by_key(|host| order(host.harness));
    json!({"hosts": hosts})
}

fn order(harness: &str) -> usize {
    match harness {
        "broca" => 0,
        "opencode2" => 1,
        "claude-code" => 2,
        "pi" => 3,
        _ => 4,
    }
}

fn state<'a>(runner: &str, harness: &str, describe: Option<&'a Value>) -> &'a str {
    let Some(serves) = describe.and_then(|describe| describe.get("serves")) else {
        return "not_answering";
    };
    let list = match serves.get("harnesses") {
        Some(harnesses) => harnesses.get(harness),
        None if runner == "broca" => serves.get("entries"),
        _ => None,
    };
    match list.and_then(Value::as_array) {
        None => "not_answering",
        Some(entries) if !entries.is_empty() => "ready",
        Some(_) => serves["absent"][harness].as_str().unwrap_or(match harness {
            "opencode2" | "pi" => "ready",
            _ => "no_models",
        }),
    }
}
