use std::collections::VecDeque;
use std::mem::size_of;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use prefrontal_core::held_memory::HeldReport;
use prefrontal_core_store::agent_details::{Execution, ExecutionRead, WorkRow};
use prefrontal_core_store::{AlfonsoCoreStore, CoreStoreError};
use tokio::time::Instant;

const AGENTS: usize = 8;
const ROWS: usize = 128;
const BYTES: usize = 512 * 1024;
const IDLE: Duration = Duration::from_secs(10 * 60);

#[derive(Clone, Default)]
pub struct ExecutionCache(Arc<Mutex<Pages>>);

#[derive(Default)]
struct Pages {
    recent: VecDeque<Page>,
    expiring: bool,
}

type Entries = Arc<Vec<Arc<Entry>>>;

struct Page {
    store: u64,
    agent: String,
    touched: Instant,
    entries: Entries,
    bytes: usize,
}

struct Entry {
    source: String,
    id: String,
    since: u64,
    read: ExecutionRead,
    bytes: usize,
}

impl Entry {
    fn new(row: &WorkRow, since: u64, read: ExecutionRead) -> Self {
        let mut entry = Self {
            source: row.source.clone(),
            id: row.id.clone(),
            since,
            read,
            bytes: 0,
        };
        entry.bytes = entry.measure_bytes();
        entry
    }

    fn key(&self) -> (&str, &str) {
        (&self.source, &self.id)
    }

    fn measure_bytes(&self) -> usize {
        let strings = |values: &Vec<String>| {
            values.capacity() * size_of::<String>()
                + values.iter().map(String::capacity).sum::<usize>()
        };
        size_of::<Self>()
            + 2 * size_of::<usize>()
            + size_of::<Arc<Entry>>()
            + self.source.capacity()
            + self.id.capacity()
            + strings(&self.read.linked_tasks)
            + self.read.executions.capacity() * size_of::<Execution>()
            + self
                .read
                .executions
                .iter()
                .map(|execution| {
                    execution.harness.capacity()
                        + execution.runner.capacity()
                        + execution.raw_session.capacity()
                        + execution.execution_id.as_ref().map_or(0, String::capacity)
                        + strings(&execution.run_ids)
                        + execution.route.as_ref().map_or(0, |route| {
                            route.provider.capacity()
                                + route.model.capacity()
                                + route.variant.as_ref().map_or(0, String::capacity)
                        })
                })
                .sum::<usize>()
    }
}

impl ExecutionCache {
    pub fn held_memory(&self, report: &mut HeldReport) {
        report.measured("manager.agent_details_executions", &self.0, |pages, _| {
            let bytes = pages
                .recent
                .iter()
                .map(|page| page.bytes + page.agent.capacity())
                .sum();
            (pages.recent.len(), bytes)
        });
    }

    fn remember(&self, store: u64, agent: &str, entries: Vec<Arc<Entry>>, bytes: usize) {
        if agent.len() > 256 {
            return;
        }
        let start_timer = {
            let mut pages = self.0.lock().unwrap_or_else(|e| e.into_inner());
            pages
                .recent
                .retain(|page| (page.store, page.agent.as_str()) != (store, agent));
            pages.recent.push_front(Page {
                store,
                agent: agent.to_owned(),
                touched: Instant::now(),
                entries: Arc::new(entries),
                bytes,
            });
            pages.recent.truncate(AGENTS);
            let start = !pages.expiring && tokio::runtime::Handle::try_current().is_ok();
            if start {
                pages.expiring = true;
            }
            start
        };
        if start_timer {
            let weak = Arc::downgrade(&self.0);
            tokio::spawn(async move {
                loop {
                    let next = {
                        let Some(pages) = weak.upgrade() else { return };
                        let mut pages = pages.lock().unwrap_or_else(|e| e.into_inner());
                        let now = Instant::now();
                        pages.recent.retain(|page| page.touched + IDLE > now);
                        let Some(oldest) = pages.recent.back() else {
                            pages.expiring = false;
                            return;
                        };
                        oldest.touched + IDLE
                    };
                    tokio::time::sleep_until(next).await;
                }
            });
        }
    }

    pub(super) fn read(
        &self,
        store: &AlfonsoCoreStore,
        agent: &str,
        rows: &[WorkRow],
    ) -> Result<Vec<Vec<Execution>>, CoreStoreError> {
        if store.is_read_only() {
            return store.agent_details_executions(rows);
        }
        let instance = store.instance_id();
        let prior = {
            let mut pages = self.0.lock().unwrap_or_else(|e| e.into_inner());
            let now = Instant::now();
            pages.recent.retain(|page| page.touched + IDLE > now);
            pages
                .recent
                .iter()
                .find(|page| (page.store, page.agent.as_str()) == (instance, agent))
                .map(|page| Arc::clone(&page.entries))
        };
        let mut hits: Vec<_> = rows
            .iter()
            .map(|row| {
                let prior = prior.as_ref().filter(|_| row.ended_at_ms.is_some())?;
                let key = (row.source.as_str(), row.id.as_str());
                let index = prior.binary_search_by(|entry| entry.key().cmp(&key)).ok()?;
                Some(Arc::clone(&prior[index]))
            })
            .collect();
        let feed = store.change_feed();
        let valid = |fence: &prefrontal_core_store::change_feed::ExecutionFence<'_>,
                     entry: &Entry| {
            fence.holds(
                entry.since,
                &entry.source,
                &entry.id,
                &entry.read.linked_tasks,
            )
        };
        let Some(since) = feed.with_execution_fence(|fence| {
            for hit in &mut hits {
                if hit.as_ref().is_some_and(|entry| !valid(&fence, entry)) {
                    *hit = None;
                }
            }
            fence.revision()
        }) else {
            return store.agent_details_executions(rows);
        };
        let misses: Vec<_> = rows
            .iter()
            .zip(&hits)
            .filter_map(|(row, hit)| hit.is_none().then_some(row))
            .collect();
        let mut reads = store
            .agent_details_executions_with_links(&misses)?
            .into_iter();
        // A commit between taking the hits and the store read can make mixing
        // them inconsistent. In that case read every execution as one batch.
        if !misses.is_empty()
            && hits.iter().any(Option::is_some)
            && feed.with_execution_fence(|fence| {
                hits.iter().flatten().all(|entry| valid(&fence, entry))
            }) != Some(true)
        {
            return store.agent_details_executions(rows);
        }

        let mut held = Vec::with_capacity(rows.len().min(ROWS));
        let mut bytes = 0;
        let result = rows
            .iter()
            .zip(hits)
            .map(|(row, hit)| {
                let retain = row.ended_at_ms.is_some()
                    && held.len() < ROWS
                    && matches!(
                        row.source.as_str(),
                        "work_item"
                            | "task"
                            | "sidekick"
                            | "sidekick_legacy"
                            | "verdict"
                            | "campaign"
                    );
                match hit {
                    Some(entry) => {
                        let result = entry.read.executions.clone();
                        if retain && bytes + entry.bytes <= BYTES {
                            bytes += entry.bytes;
                            held.push(entry);
                        }
                        result
                    }
                    None => {
                        let read = reads.next().expect("one execution read per miss");
                        if !retain {
                            return read.executions;
                        }
                        let entry = Entry::new(row, since, read);
                        if bytes + entry.bytes > BYTES {
                            return entry.read.executions;
                        }
                        let result = entry.read.executions.clone();
                        bytes += entry.bytes;
                        held.push(Arc::new(entry));
                        result
                    }
                }
            })
            .collect();
        held.sort_unstable_by(|a, b| a.key().cmp(&b.key()));
        held.dedup_by(|a, b| a.key() == b.key());
        self.remember(instance, agent, held, bytes);
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn details_execution_cache_keeps_only_recent_agents_and_expires_while_idle() {
        let cache = ExecutionCache::default();
        for i in 0..=AGENTS {
            cache.remember(1, &format!("agent-{i}"), Vec::new(), 0);
        }
        {
            let pages = cache.0.lock().unwrap();
            assert_eq!(pages.recent.len(), AGENTS);
            assert!(!pages.recent.iter().any(|page| page.agent == "agent-0"));
        }
        tokio::time::advance(IDLE - Duration::from_secs(60)).await;
        cache.remember(1, "agent-1", Vec::new(), 0);
        tokio::time::advance(Duration::from_secs(60)).await;
        tokio::task::yield_now().await;
        {
            let pages = cache.0.lock().unwrap();
            assert_eq!(pages.recent.len(), 1);
            assert_eq!(pages.recent[0].agent, "agent-1");
        }
        tokio::time::advance(IDLE).await;
        tokio::task::yield_now().await;
        assert!(cache.0.lock().unwrap().recent.is_empty());
    }
}
