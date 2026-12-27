//! Best-effort show reads have independent budgets and their own bounded workers.
//! A cancelled filesystem or git read can keep running, but cannot occupy Tokio's
//! dispatch threads or fill its shared blocking pool with abandoned show requests.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use prefrontal_core::manager::task_record::ManagerTaskRecord;
use serde_json::{json, Value};
use tokio::sync::{oneshot, Semaphore};

use crate::delivery::path_history::DeliveryPathHistory;
use crate::worktree::TaskWorktree;
use crate::worktree_runtime::service_items::WorktreeOpGuard;

/// Store, Git, delivery and transcript show reads that may run at once.
const SHOW_READ_SLOTS: usize = 4;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Phase {
    Store,
    Git,
    Delivery,
    InventoryRange,
    InventoryCommitted,
    InventoryUncommitted,
    Transcript,
}

impl Phase {
    pub fn budget(self) -> Duration {
        match self {
            // Without the first there is nothing to show, and the second runs only
            // when the caller asked for the delivery. Both may take their time on
            // a busy computer. The reads below only add to what the first found.
            Self::Store | Self::Delivery => Duration::from_secs(10),
            Self::Git
            | Self::Transcript
            | Self::InventoryRange
            | Self::InventoryCommitted
            | Self::InventoryUncommitted => Duration::from_secs(2),
        }
    }

    fn label(self) -> &'static str {
        match self {
            Self::Store => "store projection",
            Self::Git => "git facts and worktree activity",
            Self::Delivery => "delivery package",
            Self::InventoryRange => "delivery range",
            Self::InventoryCommitted => "committed files inventory",
            Self::InventoryUncommitted => "worktree files inventory",
            Self::Transcript => "host transcript read",
        }
    }
}

#[derive(Clone)]
pub struct ShowReads {
    slots: Arc<Semaphore>,
    // Abandoned git-facts or patch reads must not consume inventory admission.
    inventory_slots: Arc<Semaphore>,
    /// Read-only stores kept for show reads. Opening one samples the payload
    /// archive's integrity (dozens of file opens), so shows reuse these instead.
    stores: Arc<std::sync::Mutex<Vec<Arc<prefrontal_core_store::AlfonsoCoreStore>>>>,
    #[cfg(any(test, feature = "test-support"))]
    pub stores_opened: Arc<std::sync::atomic::AtomicUsize>,
    #[cfg(any(test, feature = "test-support"))]
    pub hooks: Arc<std::sync::Mutex<std::collections::HashMap<Phase, Arc<dyn Fn() + Send + Sync>>>>,
    #[cfg(any(test, feature = "test-support"))]
    pub timings: Arc<std::sync::Mutex<Vec<(Phase, Duration)>>>,
}

impl Default for ShowReads {
    fn default() -> Self {
        Self {
            slots: Arc::new(Semaphore::new(SHOW_READ_SLOTS)),
            inventory_slots: Arc::new(Semaphore::new(4)),
            stores: Default::default(),
            #[cfg(any(test, feature = "test-support"))]
            stores_opened: Default::default(),
            #[cfg(any(test, feature = "test-support"))]
            hooks: Default::default(),
            #[cfg(any(test, feature = "test-support"))]
            timings: Default::default(),
        }
    }
}

impl ShowReads {
    /// A read-only store for one show read: a kept store no other read holds,
    /// or a newly opened one, kept for later reads while fewer than one per
    /// concurrent show read are kept. A read that outlived its budget still
    /// holds its store, so it is never handed to a second read.
    pub fn read_only_store<E>(
        &self,
        open: impl FnOnce() -> Result<prefrontal_core_store::AlfonsoCoreStore, E>,
    ) -> Result<Arc<prefrontal_core_store::AlfonsoCoreStore>, E> {
        let mut stores = self.stores.lock().expect("show stores poisoned");
        if let Some(store) = stores.iter().find(|store| Arc::strong_count(store) == 1) {
            return Ok(Arc::clone(store));
        }
        let store = Arc::new(open()?);
        #[cfg(any(test, feature = "test-support"))]
        self.stores_opened
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if stores.len() < SHOW_READ_SLOTS {
            stores.push(Arc::clone(&store));
        }
        Ok(store)
    }

    /// Admission is included in the phase budget. The permit lives on the worker,
    /// not the waiter: timing out must not admit more still-stalled dependencies.
    pub async fn run<T: Send + 'static>(
        &self,
        phase: Phase,
        subject: String,
        read: impl FnOnce() -> T + Send + 'static,
    ) -> Result<T, String> {
        let started = Instant::now();
        // A dedicated read thread does not inherit the calling tool's task-local label.
        let store_label = prefrontal_core::write_ledger::current_store_label();
        #[cfg(any(test, feature = "test-support"))]
        let hook = self
            .hooks
            .lock()
            .expect("show hooks poisoned")
            .get(&phase)
            .cloned();
        let result = tokio::time::timeout(phase.budget(), async {
            let slots = match phase {
                Phase::InventoryRange | Phase::InventoryCommitted | Phase::InventoryUncommitted => {
                    &self.inventory_slots
                }
                _ => &self.slots,
            };
            let permit = Arc::clone(slots)
                .acquire_owned()
                .await
                .map_err(|error| error.to_string())?;
            let (send, receive) = oneshot::channel();
            std::thread::Builder::new()
                .name("work-show-read".into())
                .spawn(move || {
                    let _permit = permit;
                    #[cfg(any(test, feature = "test-support"))]
                    if let Some(hook) = hook {
                        hook();
                    }
                    let result = match store_label {
                        Some(label) => prefrontal_core::write_ledger::with_store_label(label, read),
                        None => read(),
                    };
                    let _ = send.send(result);
                })
                .map_err(|error| error.to_string())?;
            receive.await.map_err(|error| error.to_string())
        })
        .await
        .unwrap_or_else(|_| {
            Err(format!(
                "{} exceeded {}s",
                phase.label(),
                phase.budget().as_secs()
            ))
        });
        tracing::debug!(method = "work.show", %subject, phase = phase.label(), elapsed_ms = started.elapsed().as_millis(), available = result.is_ok(), "show read phase");
        #[cfg(any(test, feature = "test-support"))]
        self.timings
            .lock()
            .expect("show timings poisoned")
            .push((phase, started.elapsed()));
        if let Err(reason) = &result {
            eprintln!(
                "[work-show] subject={subject} phase={} elapsed_ms={} unavailable: {reason}",
                phase.label(),
                started.elapsed().as_millis()
            );
        } else if started.elapsed() >= Duration::from_millis(100) {
            eprintln!(
                "[work-show] subject={subject} phase={} elapsed_ms={} available=true",
                phase.label(),
                started.elapsed().as_millis()
            );
        }
        result
    }

    pub async fn inventory(
        &self,
        read: &DeliveryRead,
        range: Result<crate::delivery_review::ReviewRange, String>,
        worktree_op: Option<&Arc<WorktreeOpGuard>>,
        repository_only: bool,
    ) -> String {
        use crate::delivery_review::{delivery_claims, files_inventory, CheckoutMetadata};
        let mut claims = delivery_claims(read.result_text.as_deref());
        let (stats, paths) = match &range {
            Ok(range) => {
                let committed_range = range.clone();
                let dirty_range = range.clone();
                let path_history = read.path_history.clone();
                let mut coverage_claims = claims.clone();
                let committed_op = worktree_op.cloned();
                let uncommitted_op = worktree_op.cloned();
                let (stats, paths) = tokio::join!(
                    self.run(Phase::InventoryCommitted, read.item_id.clone(), move || {
                        let _worktree_op = committed_op;
                        let stats = files_inventory::committed(&committed_range)?;
                        committed_range.extend_claims(&mut coverage_claims, &path_history);
                        Ok::<_, String>((stats, coverage_claims))
                    }),
                    self.run(
                        Phase::InventoryUncommitted,
                        read.item_id.clone(),
                        move || {
                            let _worktree_op = uncommitted_op;
                            files_inventory::uncommitted(&dirty_range)
                        }
                    ),
                );
                let stats = stats
                    .and_then(|stats| stats)
                    .map(|(stats, coverage_claims)| {
                        claims = coverage_claims;
                        stats
                    });
                (stats, paths.and_then(|paths| paths))
            }
            Err(reason) => (Err(reason.clone()), Err(reason.clone())),
        };
        let review = crate::delivery_review::append_completion_artifacts(
            files_inventory::render(
                &read.item_id,
                &claims,
                read.worktree.as_ref(),
                &read.params,
                read.settled,
                Some(CheckoutMetadata {
                    background_task_id: &read.background_task_id,
                    reclaimed_at_ms: read.worktree_reclaimed_at_ms,
                    repository_range: repository_only.then_some(&range),
                }),
                range.as_ref().map_err(String::as_str),
                stats,
                paths,
                Some(&read.internal_docs_json),
            ),
            read.result_text.as_deref(),
            Some(&read.background_task_id),
        );
        let review = crate::delivery_review::append_internal_docs(
            review,
            &read.internal_docs_json,
            &read.params,
            read.settlement_notes.as_deref(),
        );
        let review = crate::delivery_review::append_lost_uncaptured_internal_docs(
            review,
            &read.internal_docs_json,
            read.settled,
            repository_only || read.checkout_gone(),
        );
        match &read.header {
            Some(header) => format!("{header}\n\n{review}"),
            None => review,
        }
    }
}

#[derive(Default)]
pub struct ReadPlan {
    pub tasks: Vec<ManagerTaskRecord>,
    /// Connection hints for explanations, kept out of the public routing projection.
    pub routing_projects: HashMap<String, String>,
    pub delivery: Option<DeliveryRead>,
    pub delivery_location: Option<TaskWorktree>,
    pub failure_review: Option<String>,
}

#[derive(Clone)]
pub struct DeliveryRead {
    pub item_id: String,
    pub background_task_id: String,
    pub result_text: Option<String>,
    pub(crate) path_history: DeliveryPathHistory,
    pub worktree: Option<TaskWorktree>,
    pub worktree_reclaimed_at_ms: Option<i64>,
    pub params: Value,
    pub internal_docs_json: String,
    pub settlement_notes: Option<String>,
    pub settled: bool,
    pub(crate) terminal: bool,
    pub header: Option<String>,
}

impl DeliveryRead {
    /// Whether the worker checkout is known to be gone: core recorded its reclaim, or the
    /// recorded directory no longer exists.
    pub fn checkout_gone(&self) -> bool {
        self.worktree_reclaimed_at_ms.is_some()
            || self
                .worktree
                .as_ref()
                .is_some_and(|worktree| !std::path::Path::new(&worktree.path).exists())
    }
}

pub fn git_facts(
    tasks: Vec<ManagerTaskRecord>,
    no_edits_after_ms: i64,
    mut verify: impl FnMut(&TaskWorktree) -> Result<(), crate::execution_binding::BindingRefusal>,
) -> Vec<(String, Value)> {
    tasks
        .into_iter()
        .map(|task| {
            let mut facts = json!({});
            if let Some(worktree) = task
                .worktree_json
                .as_deref()
                .and_then(|raw| serde_json::from_str::<TaskWorktree>(raw).ok())
            {
                let broken = crate::worktree_reclaim::git_link_is_broken(std::path::Path::new(
                    &worktree.path,
                ));
                let mut identity_worktree = worktree.clone();
                if broken {
                    facts["gitLinkBroken"] = json!(true);
                    // The checkout cannot prove its identity through a broken link.
                    // Verify the recorded main repository without running Git.
                    identity_worktree.path = worktree.repo_root.clone();
                }
                // A checkout can be replaced at the same path. Verify its recorded
                // identity before every kind of git fact, including failed-run commits.
                if let Err(error) = verify(&identity_worktree) {
                    facts["gitFactsUnavailable"] = json!(format!(
                        "git facts unavailable for {}: {}",
                        task.background_task_id, error.message
                    ));
                    return (task.background_task_id, facts);
                }
                if broken {
                    facts["gitFactsUnavailable"] = json!(format!(
                        "git link is broken for {}; checkout git facts are unavailable",
                        task.background_task_id
                    ));
                    return (task.background_task_id, facts);
                }
                if let Some(hint) = super::worker_visibility::mason_productivity_hint(
                    task.agent.as_deref(),
                    task.worktree_json.as_deref(),
                    super::worker_visibility::launched_at_ms(&task),
                    chrono::Utc::now().timestamp_millis(),
                    no_edits_after_ms,
                ) {
                    facts["productivity"] = json!(hint);
                }
                if crate::delivery_review::execution_failure_facts(&task).is_some() {
                    if let Some(commits) = crate::delivery_review::task_record_branch_commits(&task)
                    {
                        facts["branchCommits"] = commits.to_json();
                    }
                }
                if task.task_state.as_deref().unwrap_or(&task.status_snapshot) == "running" {
                    if let Some(activity) = super::worker_visibility::recorded_worktree_activity(
                        &worktree,
                        &task.background_task_id,
                    ) {
                        facts["worktreeActivity"] = activity.wire();
                    }
                }
                if let Some(commit) = super::execution_facts::last_commit(
                    &worktree.repo_root,
                    &worktree.base_sha,
                    &worktree.branch,
                ) {
                    facts["lastCommit"] = commit;
                }
            } else if task
                .worktree_json
                .as_deref()
                .is_some_and(|raw| !raw.trim().is_empty())
            {
                facts["gitFactsUnavailable"] = json!(format!(
                    "git facts unavailable for {}: execution worktree metadata is unreadable",
                    task.background_task_id
                ));
            }
            (task.background_task_id, facts)
        })
        .collect()
}

pub fn merge_git_facts(shown: &mut Value, facts: Vec<(String, Value)>) {
    for (id, facts) in &facts {
        if let Some(reason) = facts.get("gitFactsUnavailable").and_then(Value::as_str) {
            omitted(shown, reason.to_string());
        }
        if shown["deliveryExecutionId"] == *id {
            if let (Some(delivery), Some(commits)) = (
                shown.get_mut("delivery").and_then(Value::as_object_mut),
                facts.get("branchCommits"),
            ) {
                delivery.insert("branchCommits".into(), commits.clone());
            }
        }
    }
    if let Some(executions) = shown.get_mut("executions").and_then(Value::as_array_mut) {
        for (id, facts) in facts {
            if let Some(execution) = executions
                .iter_mut()
                .find(|row| row["backgroundTaskId"] == id)
            {
                execution
                    .as_object_mut()
                    .expect("execution object")
                    .extend(facts.as_object().expect("facts object").clone());
            }
        }
    }
}

pub fn omitted(shown: &mut Value, reason: String) {
    let object = shown.as_object_mut().expect("show object");
    object
        .entry("omitted")
        .or_insert_with(|| json!([]))
        .as_array_mut()
        .expect("omissions array")
        .push(json!(reason));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn work_show_read_thread_keeps_the_tool_store_label() {
        use prefrontal_core::write_ledger::{current_store_label, store_labelled};

        let reads = ShowReads::default();
        let label = store_labelled(
            "tool_call.work:show",
            reads.run(Phase::Store, "work item".into(), current_store_label),
        )
        .await
        .unwrap();
        assert_eq!(label.as_deref(), Some("tool_call.work:show"));
        assert_eq!(current_store_label(), None);
    }

    #[tokio::test]
    async fn inventory_admission_is_independent_of_occupied_optional_read_slots() {
        let reads = ShowReads::default();
        let _occupied = reads.slots.acquire_many(4).await.unwrap();
        assert_eq!(
            reads
                .run(
                    Phase::InventoryCommitted,
                    "inventory-admission".into(),
                    || 22
                )
                .await
                .unwrap(),
            22
        );
    }
}
