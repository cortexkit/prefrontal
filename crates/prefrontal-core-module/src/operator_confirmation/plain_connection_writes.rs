use crate::{error_outcome, runner_head_maintenance, HandlerOutcome, RouteContext};

pub(crate) fn refusal(route: Option<&RouteContext>, method: &str) -> Option<HandlerOutcome> {
    if !route.is_some_and(runner_head_maintenance::terminal_route) {
        return None;
    }
    match method {
        "work.create"
        | "work.add_dep"
        | "work.claim"
        | "work.close_epic"
        | "work.cancel_campaign_item"
        | "work.rearm_slice"
        | "work.claim_dispatch"
        | "work.mark_dispatch_launched"
        | "work.link_execution"
        | "work.set_status"
        | "work.settle"
        | "work.restamp"
        | "work.rescore"
        | "work.integrate"
        | "work.unblock"
        | "work.delegations"
        | "manager.retry_queued_launch"
        | "athena.consult"
        | "athena.cancel"
        | "athena.pause"
        | "athena.resume"
        | "attachment.begin"
        | "attachment.append"
        | "attachment.commit"
        | "ask.prompt_campaign"
        | "ask.clear_answer"
        | "ask.mark_consumed"
        | "ask.mark_answer_delivered"
        | "ask.clear_consumed"
        | "ask.release_claim"
        | "ask.mark_auto_proceeded"
        | "ask.clear_auto_proceeded"
        | "ask.reassign_owner"
        | "ask.mark_canceled_for_task"
        | "ask.mark_canceled_by_request_id"
        | "ask.mark_renudged"
        | "artifact.create"
        | "artifact.append"
        | "artifact.seal"
        | "agent.deliver"
        | "agent.rebind_machine"
        | "persona.flows.override"
        | "wake.policy_set"
        | "wake.policy_delete"
        | "wake.schedule_set"
        | "wake.schedule_delete"
        | "wake.create"
        | "policy.set"
        | "policy.delete"
        | "policy.park"
        | "wake.fire_ack"
        | "gather.cancel" => Some(error_outcome(
            "plain_connection_refused",
            format!("{method} can't run on a plain connection: it needs a Fonso, app or paired-device route."),
        )),
        _ => None,
    }
}
