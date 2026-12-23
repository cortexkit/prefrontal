use std::time::Duration;
use tokio::sync::watch;
use tokio::time::Instant;

const RECHECK: Duration = Duration::from_secs(10 * 60);

#[derive(Clone, Default)]
struct State {
    episode: bool,
    retry_after: Option<Instant>,
}

/// Shared across subscription task replacements when a head accepts a new plan.
pub struct RunnerHeadReadAccess {
    agent: String,
    runner: String,
    session: String,
    state: watch::Sender<State>,
}

impl RunnerHeadReadAccess {
    pub fn new(agent: &str, runner: &str, session: &str) -> Self {
        Self {
            agent: agent.into(),
            runner: runner.into(),
            session: session.into(),
            state: watch::channel(State::default()).0,
        }
    }

    pub fn refused(&self) {
        let mut first = false;
        self.state.send_modify(|state| {
            first = !state.episode;
            state.episode = true;
            state.retry_after = Some(Instant::now() + RECHECK);
        });
        if first {
            tracing::warn!(agent_id = %self.agent, runner = %self.runner, session = %self.session,
                code = "scope_owner_mismatch",
                "Runner head stream read access refused; waiting for an accepted plan refresh, adoption, or the ten-minute recheck");
        }
    }

    pub fn plan_accepted(&self) {
        self.state.send_modify(|state| state.retry_after = None);
    }

    pub fn succeeded(&self) {
        self.state.send_replace(State::default());
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn suspended(&self) -> bool {
        self.state.borrow().retry_after.is_some()
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn episode(&self) -> bool {
        self.state.borrow().episode
    }

    /// Wait until the head's subscription may check read access again. A true
    /// result makes it open live, ignoring its old cursor even if clearing that
    /// cursor in the store failed. Plan acceptance alone does not end the episode.
    pub async fn wait(&self) -> bool {
        let mut changes = self.state.subscribe();
        loop {
            let state = changes.borrow_and_update().clone();
            let Some(until) = state.retry_after else {
                return state.episode;
            };
            tokio::select! {
                _ = tokio::time::sleep_until(until) => {
                    self.state.send_if_modified(|state| {
                        if state.retry_after == Some(until) {
                            state.retry_after = None;
                            true
                        } else {
                            false
                        }
                    });
                }
                _ = changes.changed() => {}
            }
        }
    }
}
