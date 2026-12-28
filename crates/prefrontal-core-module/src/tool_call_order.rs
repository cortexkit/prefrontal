use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use cortexkit_role_tool_provider::{call::CallStep, scope::ScopeIdentity};
use prefrontal_core_module::call_keepalive::{Checkpoints, Keepalive};
use prefrontal_core_module::forwarding_provider::ForwardingTool;
use subc_client_rs::{HandlerOutcome, RequestCtx, RouteHandle};
use subc_protocol::{scope::ScopeKind, ErrorBody};
use tokio::sync::watch;
use tokio::time::{self, Instant};

use super::{
    error_outcome, session_tool_control::Open, CoreState, DecodedRequest, RouteContext,
    ToolCallEnvelope,
};

const ARRIVAL_LIMIT: Duration = Duration::from_secs(10);
const FINISH_LIMIT: Duration = Duration::from_secs(30);
const REMEMBER_FOR: Duration = Duration::from_secs(5 * 60);

#[derive(Clone, PartialEq, Eq, Hash)]
pub(super) enum Caller {
    Scoped(ScopeIdentity),
    Unscoped(RouteHandle),
}

#[derive(Clone, PartialEq, Eq, Hash)]
struct Key {
    caller: Caller,
    message_id: String,
}

#[derive(Default)]
pub(super) struct Ordering {
    messages: Arc<Mutex<HashMap<Key, Arc<Message>>>>,
}

#[derive(Default)]
struct Message {
    calls: Mutex<HashMap<u32, Position>>,
    changed: watch::Sender<()>,
}

struct Position {
    tool: String,
    active: usize,
}

#[must_use = "keep the arrival alive until the call has finished"]
pub(super) struct Arrival {
    message: Arc<Message>,
    message_id: String,
    index: u32,
    predecessors: Vec<u32>,
    tool: String,
    arrived_at: Instant,
}

impl Ordering {
    /// Write a tool call down on the incoming route, before anything can suspend it:
    /// its place in the message, and the call itself for a hand-back or a stop.
    pub(super) fn arrival(
        &self,
        state: &CoreState,
        ctx: &RequestCtx,
        route: Option<&RouteContext>,
        request: &DecodedRequest,
    ) -> Result<(Option<Arrival>, Option<Open>), ErrorBody> {
        let (DecodedRequest::Tool(Ok(call)), Some(route)) = (request, route) else {
            return Ok((None, None));
        };
        Ok((
            self.register(ctx, route, call)?,
            state.tool_control.arrive(route, call),
        ))
    }

    pub(super) fn register(
        &self,
        ctx: &RequestCtx,
        route: &RouteContext,
        call: &ToolCallEnvelope,
    ) -> Result<Option<Arrival>, ErrorBody> {
        let Some(step) = &call.step else {
            return Ok(None);
        };
        if route
            .scope
            .as_ref()
            .is_some_and(|stamp| stamp.kind == ScopeKind::Ephemeral)
        {
            return Ok(None);
        }
        let step = step.as_ref().map_err(Clone::clone)?;
        // A scope whose owner has no principal label still has its route.
        let caller = match route.scope.as_ref().and_then(|stamp| {
            Some(ScopeIdentity {
                owner: super::route_principal_label(Some(&stamp.owner))?,
                scope_ref: stamp.scope_ref.clone(),
                scope_epoch: stamp.scope_epoch,
            })
        }) {
            Some(identity) => Caller::Scoped(identity),
            None => Caller::Unscoped(ctx.route_handle()),
        };
        Ok(Some(self.arrive(caller, &call.name, step)))
    }

    pub(super) fn arrive(&self, caller: Caller, tool: &str, step: &CallStep) -> Arrival {
        let arrived_at = Instant::now();
        let key = Key {
            caller,
            message_id: step.message_id.clone(),
        };
        let mut messages = self.messages.lock().unwrap();
        let message = Arc::clone(messages.entry(key.clone()).or_insert_with(|| {
            // The wire doesn't identify the last call. Keep completed positions
            // long enough for later calls to arrive with an older `done` list.
            let registry = Arc::downgrade(&self.messages);
            let expires_at = arrived_at + REMEMBER_FOR;
            tokio::spawn(async move {
                time::sleep_until(expires_at).await;
                if let Some(registry) = registry.upgrade() {
                    registry.lock().unwrap().remove(&key);
                }
            });
            Arc::default()
        }));
        message
            .calls
            .lock()
            .unwrap()
            .entry(step.index)
            .or_insert_with(|| Position {
                tool: tool.to_owned(),
                active: 0,
            })
            .active += 1;
        drop(messages);
        message.changed.send_replace(());
        Arrival {
            message,
            message_id: step.message_id.clone(),
            index: step.index,
            predecessors: step
                .earlier
                .iter()
                .filter(|index| !step.done.contains(index))
                .copied()
                .collect(),
            tool: tool.to_owned(),
            arrived_at,
        }
    }
}

impl Arrival {
    pub(super) fn should_wait(&self) -> bool {
        !self.predecessors.is_empty()
            && !ForwardingTool::from_name(&self.tool).is_some_and(|tool| !tool.is_local())
    }

    pub(super) async fn wait_on_wire(
        &self,
        ctx: &RequestCtx,
        keepalive: Option<&dyn Keepalive>,
        open: Option<&Open>,
    ) -> Result<Duration, HandlerOutcome> {
        let started = Instant::now();
        let mut pulse = Checkpoints::new(keepalive);
        tokio::select! {
            biased;
            () = ctx.cancelled() => {},
            // The call then only says that it handed back or was stopped, so its
            // place among the others no longer matters.
            () = async {
                match open {
                    Some(open) => open.signalled().await,
                    None => std::future::pending().await,
                }
            } => return Ok(started.elapsed()),
            result = pulse.supervise(self.wait()) => {
                if result.is_ok() {
                    return Ok(started.elapsed());
                }
            }
        }
        Err(error_outcome(
            "turn_stopped",
            "The tool call was cancelled.",
        ))
    }

    pub(super) async fn wait(&self) {
        let mut changes = self.message.changed.subscribe();
        let missing = self
            .wait_for(&mut changes, self.arrived_at + ARRIVAL_LIMIT, |call| {
                call.is_none()
            })
            .await;
        let unfinished = self
            .wait_for(&mut changes, Instant::now() + FINISH_LIMIT, |call| {
                call.is_some_and(|call| call.tool == self.tool && call.active != 0)
            })
            .await;
        if !missing.is_empty() || !unfinished.is_empty() {
            tracing::warn!(
                message_id = %self.message_id,
                index = self.index,
                ?missing,
                ?unfinished,
                "running tool call after its ordering wait expired"
            );
        }
    }

    async fn wait_for(
        &self,
        changes: &mut watch::Receiver<()>,
        deadline: Instant,
        pending: impl Fn(Option<&Position>) -> bool,
    ) -> Vec<u32> {
        loop {
            // Mark the notification seen before checking state, so changes
            // between the check and suspension can't leave the call asleep.
            changes.borrow_and_update();
            {
                let calls = self.message.calls.lock().unwrap();
                let mut waiting = self
                    .predecessors
                    .iter()
                    .copied()
                    .filter(|index| pending(calls.get(index)))
                    .peekable();
                if waiting.peek().is_none() || Instant::now() >= deadline {
                    return waiting.collect();
                }
            }
            let _ = time::timeout_at(deadline, changes.changed()).await;
        }
    }
}

impl Drop for Arrival {
    fn drop(&mut self) {
        if let Some(call) = self.message.calls.lock().unwrap().get_mut(&self.index) {
            call.active -= 1;
        }
        self.message.changed.send_replace(());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::poll;
    use std::task::Poll;

    fn caller() -> Caller {
        Caller::Unscoped(RouteHandle::detached(1, 1))
    }

    #[tokio::test(start_paused = true)]
    async fn different_tool_runs_as_soon_as_predecessor_arrives() {
        let order = Ordering::default();
        let later = order.arrive(caller(), "ask", &CallStep::new("msg", 1, vec![0], vec![]));
        let wait = later.wait();
        tokio::pin!(wait);
        assert_eq!(poll!(&mut wait), Poll::Pending);

        let earlier = order.arrive(caller(), "say", &CallStep::new("msg", 0, vec![], vec![]));
        assert_eq!(poll!(&mut wait), Poll::Ready(()));
        drop(earlier);
    }

    #[tokio::test(start_paused = true)]
    async fn missing_predecessor_releases_at_arrival_limit() {
        let order = Ordering::default();
        let later = order.arrive(caller(), "ask", &CallStep::new("msg", 1, vec![0], vec![]));
        let wait = later.wait();
        tokio::pin!(wait);
        assert_eq!(poll!(&mut wait), Poll::Pending);
        time::advance(ARRIVAL_LIMIT - Duration::from_secs(1)).await;
        assert_eq!(poll!(&mut wait), Poll::Pending);
        time::advance(Duration::from_secs(1)).await;
        assert_eq!(poll!(&mut wait), Poll::Ready(()));
    }

    #[tokio::test(start_paused = true)]
    async fn unfinished_predecessor_releases_at_finish_limit() {
        let order = Ordering::default();
        let earlier = order.arrive(caller(), "ask", &CallStep::new("msg", 0, vec![], vec![]));
        let later = order.arrive(caller(), "ask", &CallStep::new("msg", 1, vec![0], vec![]));
        let wait = later.wait();
        tokio::pin!(wait);
        assert_eq!(poll!(&mut wait), Poll::Pending);
        time::advance(FINISH_LIMIT - Duration::from_secs(1)).await;
        assert_eq!(poll!(&mut wait), Poll::Pending);
        time::advance(Duration::from_secs(1)).await;
        assert_eq!(poll!(&mut wait), Poll::Ready(()));
        drop(earlier);
    }

    #[tokio::test(start_paused = true)]
    async fn recorded_predecessor_needs_no_arrival() {
        let order = Ordering::default();
        let later = order.arrive(caller(), "ask", &CallStep::new("msg", 1, vec![0], vec![0]));
        assert!(!later.should_wait());
        let wait = later.wait();
        tokio::pin!(wait);
        assert_eq!(poll!(&mut wait), Poll::Ready(()));
    }
}
