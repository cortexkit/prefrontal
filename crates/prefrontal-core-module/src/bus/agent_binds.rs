//! Binding the readers of several agents at the same time.
//!
//! Binding one agent's readers is three round trips of up to two seconds each,
//! and after a reconnect every agent needs it. The connection loop starts the
//! binds here and goes on sending messages, renewing its login and handing
//! messages off to other computers. It alone takes the results, so each reader
//! has one owner.

use super::AbortOnDrop;
use std::{
    collections::{HashMap, HashSet},
    future::Future,
    pin::Pin,
    sync::Arc,
    task::Poll,
};
use tokio::sync::Semaphore;

const BINDS_AT_ONCE: usize = 8;

/// The binds under way on one connection. Dropping this, or one entry, stops
/// the bind, so a result can't come in after a disconnect or for an agent that
/// is gone.
pub(super) struct Binds<R> {
    running: HashMap<String, AbortOnDrop<Result<R, String>>>,
    slots: Arc<Semaphore>,
}

impl<R> Default for Binds<R> {
    fn default() -> Self {
        Self {
            running: HashMap::new(),
            slots: Arc::new(Semaphore::new(BINDS_AT_ONCE)),
        }
    }
}

impl<R: Send + 'static> Binds<R> {
    /// Start `bind` for `agent` as soon as one of the places is free. The caller
    /// checks first that none is under way.
    pub(super) fn start(
        &mut self,
        agent: &str,
        bind: impl Future<Output = Result<R, String>> + Send + 'static,
    ) {
        let slots = Arc::clone(&self.slots);
        let task = tokio::spawn(async move {
            let _slot = slots.acquire().await.map_err(|error| error.to_string())?;
            bind.await
        });
        self.running.insert(agent.to_owned(), AbortOnDrop(task));
    }

    pub(super) fn contains(&self, agent: &str) -> bool {
        self.running.contains_key(agent)
    }

    /// Stop the binds of agents that aren't `live`, and return those agents.
    pub(super) fn retain(&mut self, live: &HashSet<String>) -> Vec<String> {
        let gone: Vec<_> = self
            .running
            .keys()
            .filter(|agent| !live.contains(*agent))
            .cloned()
            .collect();
        for agent in &gone {
            self.running.remove(agent);
        }
        gone
    }

    /// The next bind that ends. Waits forever while none is under way. Dropping
    /// the future loses no result.
    pub(super) async fn next(&mut self) -> (String, Result<R, String>) {
        let (agent, result) = std::future::poll_fn(|cx| {
            for (agent, task) in &mut self.running {
                if let Poll::Ready(result) = Pin::new(&mut task.0).poll(cx) {
                    return Poll::Ready((agent.clone(), result));
                }
            }
            Poll::Pending
        })
        .await;
        self.running.remove(&agent);
        (agent, result.unwrap_or_else(|error| Err(error.to_string())))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::poll;
    use std::{pin::pin, time::Duration};
    use tokio::time::Instant;

    async fn bound_after(seconds: u64, dropped: Arc<()>) -> Result<(u64, Arc<()>), String> {
        tokio::time::sleep(Duration::from_secs(seconds)).await;
        Ok((seconds, dropped))
    }

    #[tokio::test(start_paused = true)]
    async fn a_slow_bind_holds_up_neither_its_caller_nor_the_other_agents() {
        let started = Instant::now();
        let held = Arc::new(());
        let mut binds = Binds::default();
        binds.start("slow", bound_after(60, held.clone()));
        for index in 0..14 {
            binds.start(&format!("agent-{index}"), bound_after(1, held.clone()));
        }
        assert!(binds.contains("slow"));
        assert!(poll!(pin!(binds.next())).is_pending());
        assert_eq!(started.elapsed(), Duration::ZERO);

        // Eight places, one of them taken by the slow bind: two rounds of seven.
        let mut ended = Vec::new();
        for _ in 0..14 {
            let (agent, bound) = binds.next().await;
            assert_eq!(bound.unwrap().0, 1);
            ended.push((agent, started.elapsed().as_secs()));
        }
        assert_eq!(ended.iter().filter(|(_, at)| *at == 1).count(), 7);
        assert_eq!(ended.iter().filter(|(_, at)| *at == 2).count(), 7);

        // A retired agent's bind is thrown away with everything it holds.
        assert_eq!(binds.retain(&HashSet::new()), ["slow"]);
        assert!(!binds.contains("slow"));
        tokio::time::sleep(Duration::from_secs(120)).await;
        assert!(poll!(pin!(binds.next())).is_pending());
        assert_eq!(Arc::strong_count(&held), 1);

        // So are the binds of a connection that ended.
        binds.start("agent-1", bound_after(1, held.clone()));
        drop(binds);
        tokio::time::sleep(Duration::from_secs(120)).await;
        assert_eq!(Arc::strong_count(&held), 1);
    }
}
