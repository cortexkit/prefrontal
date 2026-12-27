use crate::operations::{self, Terminal};
use crate::{error_outcome, runner_head_maintenance, HandlerOutcome, RouteContext};

pub(crate) fn refusal(route: Option<&RouteContext>, method: &str) -> Option<HandlerOutcome> {
    if !route.is_some_and(runner_head_maintenance::terminal_route) {
        return None;
    }
    operations::lookup(method).is_some_and(|row| matches!(row.terminal, Terminal::NoPlainWrite))
        .then(|| error_outcome(
            "plain_connection_refused",
            format!("{method} can't run on a plain connection: it needs a Fonso, app or paired-device route."),
        ))
}
