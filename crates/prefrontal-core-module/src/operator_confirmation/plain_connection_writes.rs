use crate::{error_outcome, runner_head_maintenance, HandlerOutcome, RouteContext};

pub(crate) fn refusal(route: Option<&RouteContext>, method: &str) -> Option<HandlerOutcome> {
    if !route.is_some_and(runner_head_maintenance::terminal_route) {
        return None;
    }
    match method {
        "work.create"
        | "work.settle"
        | "work.restamp"
        | "work.rescore"
        | "athena.cancel"
        | "athena.pause"
        | "athena.resume"
        | "attachment.begin"
        | "attachment.append"
        | "attachment.commit"
        | "artifact.create"
        | "artifact.append"
        | "artifact.seal"
        | "agent.deliver"
        | "persona.flows.override"
        | "wake.create"
        | "policy.set" => Some(error_outcome(
            "plain_connection_refused",
            format!("{method} can't run on a plain connection: it needs a Fonso, app or paired-device route."),
        )),
        _ => None,
    }
}
