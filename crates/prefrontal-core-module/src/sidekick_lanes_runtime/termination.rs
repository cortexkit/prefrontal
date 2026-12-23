use std::future::Future;

use prefrontal_core_store::awaited_work::sidekick::SidekickCallerState;
use prefrontal_core_store::AlfonsoCoreStore;
use tokio::sync::Notify;

use super::{Arc, CallToolBindings, LeadOutcome, SidekickCall};

pub(crate) const CALLER_ENDED: &str = "caller_ended";

pub(super) async fn run_lanes_until_caller_ends(
    store: &Arc<AlfonsoCoreStore>,
    call: &SidekickCall,
    lanes: impl Future<Output = LeadOutcome>,
) -> LeadOutcome {
    let outcome = if call.module.is_some() {
        lanes.await
    } else {
        // Subscribe before reading so a commit that races the first snapshot
        // forces another read before lanes are polled.
        let changes = store
            .change_feed()
            .subscribe(Some(&["awaited_work", "session_scope"]));
        let changed = Arc::new(Notify::new());
        let wake = changed.clone();
        changes.set_waker(Arc::new(move || wake.notify_one()));
        tokio::pin!(lanes);
        let mut live_ref = None;
        let mut first = true;
        loop {
            if std::mem::take(&mut first) || changes.take().is_some() {
                let store = store.clone();
                let key = call.request_id.clone();
                let session = call.caller_session.clone();
                let known = live_ref.clone();
                // Don't poll lanes until the committed change has been checked.
                match tokio::task::spawn_blocking(move || {
                    store.sidekick_caller_state(&key, &session, known)
                })
                .await
                {
                    Ok(Ok(SidekickCallerState::Ended)) => {
                        call.progress.caller_stage(
                            CALLER_ENDED,
                            "the worker that asked for this research ended, so its reader sessions were stopped and no answer was composed",
                        );
                        return LeadOutcome::Error {
                            cause: CALLER_ENDED.into(),
                            report: Default::default(),
                        };
                    }
                    Ok(Ok(SidekickCallerState::Live(scope_ref))) => live_ref = Some(scope_ref),
                    _ => {}
                }
                continue;
            }
            tokio::select! {
                biased;
                () = changed.notified() => {}
                outcome = &mut lanes => break outcome,
            }
        }
    };
    call.progress.caller_stage("answer_composed", "");
    outcome
}

/// Revokes the call's tool bindings and fires its stop watch together, so
/// sessions still unwinding their tool-call handlers cannot keep tool access
/// after the call ends. Also stops the caller's cancellation-forwarding task.
pub(super) struct StopOnDrop {
    pub(super) stop: Arc<tokio::sync::watch::Sender<bool>>,
    pub(super) forward: tokio::task::JoinHandle<()>,
    pub(super) tool_bindings: Arc<CallToolBindings>,
}

impl Drop for StopOnDrop {
    fn drop(&mut self) {
        self.tool_bindings.close();
        let _ = self.stop.send(true);
        self.forward.abort();
    }
}
