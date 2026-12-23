//! Status-line changes for runner-hosted heads ride with the next tool result.
//!
//! The runner durably queues the bracketed line. A newer line replaces any still-queued status send, and the
//! delivery list never starts a run.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use async_trait::async_trait;
use cortexkit_role_llm_runner::delivery_order::{DeliveryOrder, Mode};
use prefrontal_core_store::change_feed::{ChangeFeed, ChangeSubscription};
use prefrontal_core_store::runner_head::{RunnerHeadBinding, RunnerHeadBindingSummary};
use prefrontal_core_store::{AlfonsoCoreStore, CoreStoreError};
use serde_json::Value;
use subc_protocol::ErrorBody;

use crate::inbox::runner_head::{send_request, verdict, RunnerHeadSender, Verdict};
use crate::llm_runner_consumer::refusal_rule::{
    owner_action_send_refusal, session_release_deadline,
};
use crate::llm_runner_consumer::session_retention::SESSION_RELEASED;
use crate::status_line::{
    append_flow_status_counts, append_status_part, head_status_scopes, next_line_change_at,
    StatusLineHolder,
};

/// The runner describe source also used when composing a head's plan.
#[async_trait]
pub trait RunnerHeadCapabilitySource: Send + Sync {
    async fn describe(&self, binding: &RunnerHeadBinding) -> Result<Value, ErrorBody>;
}

#[test]
fn fork_answer_status_line_describe_gate_is_unchanged() {
    crate::llm_runner_consumer::broca_fork_answer_tests::unchanged(|description| {
        // Status-line delivery checks the role contract before reading ToolResult.
        let checked = cortexkit_role_llm_runner::describe::check_describe(description).unwrap();
        let declared = Mode::ToolResult.is_declared_by(&checked);
        assert!(declared);
        declared
    });
}

#[test]
fn send_promote_status_line_describe_gate_is_unchanged() {
    crate::llm_runner_consumer::send_promote_describe_tests::unchanged(|description| {
        let checked = cortexkit_role_llm_runner::describe::check_describe(description).unwrap();
        let declared = Mode::ToolResult.is_declared_by(&checked);
        assert!(declared);
        declared
    });
}

/// What one pass did.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StatusPass {
    /// Heads whose new status line landed on the runner, in binding order.
    pub sent: Vec<String>,
    /// The earliest moment a deferred change or a failed send may be retried;
    /// `None` when no head is waiting.
    pub retry_at_ms: Option<u64>,
}

/// The last line accepted by each head's runner, and when. After a restart
/// every head is sent its current line once; the runner deduplicates queued
/// status sends. Warning sets last for the process, even if a head is released.
#[derive(Debug, Default)]
pub struct RunnerHeadStatus {
    summaries: Option<BindingSummaries>,
    /// Each head's binding, read the first time a line is sent to it and kept
    /// while the head's summary stays the same.
    bindings: HashMap<String, (RunnerHeadBindingSummary, Arc<RunnerHeadBinding>)>,
    sent: HashMap<String, (String, u64)>,
    store_parts: HashMap<String, RunnerStoreParts>,
    retry_not_before: HashMap<String, u64>,
    session_refusals: HashMap<String, RefusedBinding>,
    warned_unsupported: HashSet<String>,
    warned_failed: HashSet<String>,
}

// The live-summary query checks bindings, the identity and residence behind
// the agent view, and whether a head has moved or is held elsewhere.
const BINDING_TABLES: &[&str] = &[
    "runner_head_binding",
    "agent_identity_replica_agent",
    "agent_residence",
    "entorhinal_residence",
    "agent_move_tombstone",
];

const BINDING_REFRESH_INTERVAL_MS: u64 = 10 * 60 * 1_000;

struct BindingSummaries {
    feed: Arc<ChangeFeed>,
    changes: ChangeSubscription,
    rows: Arc<[RunnerHeadBindingSummary]>,
    refresh_at_ms: Option<u64>,
}

impl std::fmt::Debug for BindingSummaries {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BindingSummaries")
            .field("rows", &self.rows.len())
            .field("refresh_at_ms", &self.refresh_at_ms)
            .finish_non_exhaustive()
    }
}

impl BindingSummaries {
    fn new(store: &AlfonsoCoreStore) -> Self {
        let feed = Arc::clone(store.change_feed());
        let changes = feed.subscribe(Some(BINDING_TABLES));
        Self {
            feed,
            changes,
            rows: Arc::default(),
            refresh_at_ms: None,
        }
    }

    fn refresh(&mut self, store: &AlfonsoCoreStore, now_ms: u64) -> Result<bool, CoreStoreError> {
        // Take changes before reading so a commit during the read still
        // invalidates the next pass. Raw SQLite writers do not publish at all.
        if self.changes.take().is_none() && self.refresh_at_ms.is_some_and(|at| now_ms < at) {
            return Ok(false);
        }
        self.refresh_at_ms = None;
        self.rows = store.live_runner_head_binding_summaries()?.into();
        self.refresh_at_ms = Some(now_ms.saturating_add(BINDING_REFRESH_INTERVAL_MS));
        Ok(true)
    }
}

#[derive(Debug)]
enum SessionRefusal {
    RetryAt(u64),
    Held,
}

#[derive(Debug)]
struct RefusedBinding {
    binding: Arc<RunnerHeadBinding>,
    state: SessionRefusal,
    needs_check: bool,
}

impl RefusedBinding {
    fn new(binding: Arc<RunnerHeadBinding>, state: SessionRefusal) -> Self {
        Self {
            binding,
            state,
            needs_check: false,
        }
    }

    fn should_check(&self, now_ms: u64) -> bool {
        self.needs_check || matches!(self.state, SessionRefusal::RetryAt(at) if at <= now_ms)
    }
}

#[derive(Debug)]
struct RunnerStoreParts {
    refreshed_at_ms: u64,
    counts: Vec<(String, String, i64)>,
    review_token: String,
    awaited_work: String,
    awaited_work_changed: bool,
}

impl RunnerHeadStatus {
    fn binding_summaries(&mut self, store: &AlfonsoCoreStore) -> &mut BindingSummaries {
        if self
            .summaries
            .as_ref()
            .is_some_and(|cache| !Arc::ptr_eq(&cache.feed, store.change_feed()))
        {
            self.summaries = None;
        }
        self.summaries
            .get_or_insert_with(|| BindingSummaries::new(store))
    }

    /// Compose every adopted runner head's line with its scopes and flow
    /// counts, then send the changed lines, each head's at its own pace.
    pub async fn pass(
        &mut self,
        store: &AlfonsoCoreStore,
        holder: &StatusLineHolder,
        sender: &dyn RunnerHeadSender,
        capabilities: &dyn RunnerHeadCapabilitySource,
        now_ms: u64,
    ) -> Result<StatusPass, CoreStoreError> {
        let cache = self.binding_summaries(store);
        let refreshed = cache.refresh(store, now_ms)?;
        let summaries = Arc::clone(&cache.rows);
        if refreshed {
            // A later adoption of a released head starts with no remembered line.
            let live = summaries
                .iter()
                .map(|summary| summary.agent_id.as_str())
                .collect::<HashSet<_>>();
            self.bindings
                .retain(|agent, _| live.contains(agent.as_str()));
            self.sent.retain(|agent, _| live.contains(agent.as_str()));
            self.store_parts
                .retain(|agent, _| live.contains(agent.as_str()));
            self.retry_not_before
                .retain(|agent, _| live.contains(agent.as_str()));
            self.session_refusals.retain(|agent, refusal| {
                refusal.needs_check = true;
                live.contains(agent.as_str())
            });
        }
        let mut pass = StatusPass::default();
        for summary in summaries.iter() {
            let agent = &summary.agent_id;
            if self
                .session_refusals
                .get(agent)
                .is_some_and(|refusal| refusal.should_check(now_ms))
            {
                // A refusal lasts until the head's binding changes, a new host
                // start included. The summary doesn't carry the host start, so
                // compare with the whole binding read now.
                let current = match self.binding(store, summary, true) {
                    Ok(Some(current)) => current,
                    Ok(None) => continue,
                    Err(error) => {
                        tracing::warn!(agent_id = %agent, %error, "status line skipped for this head: its binding couldn't be read; retrying at the next step");
                        continue;
                    }
                };
                let refusal = self
                    .session_refusals
                    .get_mut(agent)
                    .expect("binding was refused");
                if refusal.binding != current {
                    self.session_refusals.remove(agent);
                    self.retry_not_before.remove(agent);
                    self.sent.remove(agent);
                } else {
                    refusal.needs_check = false;
                }
            }
            let release_retry = match self
                .session_refusals
                .get(agent)
                .map(|refusal| &refusal.state)
            {
                Some(SessionRefusal::Held) => continue,
                Some(SessionRefusal::RetryAt(at)) if *at > now_ms => {
                    pass.retry_at_ms = Some(pass.retry_at_ms.map_or(*at, |due| due.min(*at)));
                    continue;
                }
                Some(SessionRefusal::RetryAt(_)) => true,
                None => false,
            };
            let previous = self.sent.get(agent);
            let due = previous
                .map_or(now_ms, |(_, at)| next_line_change_at(*at))
                .max(self.retry_not_before.get(agent).copied().unwrap_or(now_ms));
            if now_ms < due {
                // No line can be sent yet. Defer composition and count queries
                // until this deadline, even if the line turns out unchanged.
                pass.retry_at_ms = Some(pass.retry_at_ms.map_or(due, |at| at.min(due)));
                continue;
            }
            let line = match holder.line(&head_status_scopes(&summary.project_root), now_ms) {
                Ok(line) => line.line,
                Err(error) => {
                    tracing::warn!(agent_id = %agent, project_root = %summary.project_root,
                        error = %error.message, "Cannot compose a runner-hosted head's status line");
                    continue;
                }
            };
            // Refresh store parts at most once a minute even if no line is sent.
            // Only store parts are cached, so publisher and presence changes can
            // still be composed immediately.
            if let Some(parts) = self.store_parts.get(agent) {
                let refresh_at = next_line_change_at(parts.refreshed_at_ms);
                if parts.awaited_work_changed && now_ms < refresh_at {
                    // A commit woke the loop before the cache could be refreshed.
                    // Retry at expiry even if no publisher sends another update.
                    pass.retry_at_ms =
                        Some(pass.retry_at_ms.map_or(refresh_at, |at| at.min(refresh_at)));
                    continue;
                }
            }
            if self
                .store_parts
                .get(agent)
                .is_none_or(|parts| now_ms >= next_line_change_at(parts.refreshed_at_ms))
            {
                // A failed read holds back only this head's line, until the
                // normal pacing allows another try. Returning the error would
                // end the pass for every head, and nothing would retry it
                // before the next status publish.
                let parts = store.pending_flow_status_counts(agent).and_then(|counts| {
                    crate::status_line::agent_review_status_token(store, agent, now_ms)
                        .map_err(CoreStoreError::new)
                        .and_then(|review_token| {
                            let awaited_work =
                                crate::awaited_work::visibility::head_status(store, agent)?;
                            Ok(RunnerStoreParts {
                                refreshed_at_ms: now_ms,
                                counts,
                                review_token,
                                awaited_work,
                                awaited_work_changed: false,
                            })
                        })
                });
                match parts {
                    Ok(parts) => {
                        self.store_parts.insert(agent.clone(), parts);
                    }
                    Err(error) => {
                        tracing::warn!(agent_id = %agent, %error, "status line skipped for this head: its store parts couldn't be read; retrying at the next step");
                        self.retry_later(agent, now_ms, &mut pass);
                        continue;
                    }
                }
            }
            let parts = &self.store_parts[agent];
            let line = append_flow_status_counts(line, &parts.counts);
            let line = append_status_part(line, &parts.review_token);
            let line = append_status_part(line, &parts.awaited_work);
            let line = holder.append_presence(line, Some(agent), now_ms);
            if line.is_empty() || previous.is_some_and(|(previous_line, _)| *previous_line == line)
            {
                continue;
            }
            // Only a head that is sent a line needs its whole binding: the send
            // names the model, which the plan can set.
            let binding = match self.binding(store, summary, false) {
                Ok(Some(binding)) => binding,
                Ok(None) => continue,
                Err(error) => {
                    tracing::warn!(agent_id = %agent, %error, "status line skipped for this head: its binding couldn't be read; retrying at the next step");
                    self.retry_later(agent, now_ms, &mut pass);
                    continue;
                }
            };
            let binding = &binding;
            let declared = match capabilities.describe(binding).await.and_then(|describe| {
                cortexkit_role_llm_runner::describe::check_describe(&describe).map_err(|errors| {
                    ErrorBody::new("runner_head_describe_invalid", format!("{errors:?}"))
                })
            }) {
                Ok(describe) => Mode::ToolResult.is_declared_by(&describe),
                Err(error) => {
                    self.failed(agent, &error.message, now_ms, &mut pass);
                    continue;
                }
            };
            if !declared {
                if self.warned_unsupported.insert(binding.agent_id.clone()) {
                    tracing::warn!(agent_id = %binding.agent_id, runner_module = %binding.runner_module,
                        "Runner does not declare tool_result delivery; no status line was sent");
                }
                continue;
            }
            let mut request = send_request(
                &format!("runner_head_status:{}:{now_ms}", binding.agent_id),
                &format!("[{line}]"),
                &binding.harness,
                crate::inbox::runner_head::send_model(binding),
            );
            request
                .as_object_mut()
                .expect("send request is an object")
                .extend(
                    DeliveryOrder::new(vec![Mode::ToolResult])
                        .with_dedupe_key("status")
                        .to_send_members(),
                );
            let reply = sender.send(&binding.agent_id, request).await;
            match verdict(&reply) {
                Verdict::Landed => {
                    self.sent.insert(binding.agent_id.clone(), (line, now_ms));
                    self.retry_not_before.remove(&binding.agent_id);
                    self.session_refusals.remove(&binding.agent_id);
                    pass.sent.push(binding.agent_id.clone());
                }
                Verdict::Refused(reason) | Verdict::Unknown(reason) => {
                    let error = reply.as_ref().err();
                    let code = error.map_or(SESSION_RELEASED, |body| body.code.as_str());
                    if release_retry || owner_action_send_refusal(code) {
                        self.session_refusals.insert(
                            binding.agent_id.clone(),
                            RefusedBinding::new(binding.clone(), SessionRefusal::Held),
                        );
                        tracing::warn!(agent_id = %binding.agent_id, runner_module = %binding.runner_module,
                            session = %binding.native_session, code, %reason,
                            "Runner status stamps held until the head binding changes");
                    } else if let Some(at) = error
                        .and_then(|body| session_release_deadline(&body.code, body.detail.as_ref()))
                    {
                        let at = at as u64;
                        self.retry_not_before.remove(&binding.agent_id);
                        self.session_refusals.insert(
                            binding.agent_id.clone(),
                            RefusedBinding::new(binding.clone(), SessionRefusal::RetryAt(at)),
                        );
                        pass.retry_at_ms = Some(pass.retry_at_ms.map_or(at, |due| due.min(at)));
                    } else {
                        self.failed(agent, &reason, now_ms, &mut pass);
                    }
                }
            }
        }
        Ok(pass)
    }

    fn failed(&mut self, agent: &str, reason: &str, now_ms: u64, pass: &mut StatusPass) {
        if self.warned_failed.insert(agent.to_owned()) {
            tracing::warn!(agent_id = %agent, reason,
                "Runner status line did not land; it will be retried");
        }
        self.retry_later(agent, now_ms, pass);
    }

    /// Try this head's line again once the normal pacing allows.
    fn retry_later(&mut self, agent: &str, now_ms: u64, pass: &mut StatusPass) {
        // Failure never records the line as sent, but cannot cause a publish
        // storm (or the retry timer) to send faster than the normal pacing.
        let due = next_line_change_at(now_ms);
        self.retry_not_before.insert(agent.to_owned(), due);
        pass.retry_at_ms = Some(pass.retry_at_ms.map_or(due, |at| at.min(due)));
    }

    /// The head's binding, its plan reduced to the model: the copy kept from an earlier read while the
    /// summary still matches it, unless `fresh` asks for a new read. `None` when
    /// the head lost its binding since the summaries were read.
    fn binding(
        &mut self,
        store: &AlfonsoCoreStore,
        summary: &RunnerHeadBindingSummary,
        fresh: bool,
    ) -> Result<Option<Arc<RunnerHeadBinding>>, CoreStoreError> {
        if !fresh {
            if let Some((kept, binding)) = self.bindings.get(&summary.agent_id) {
                if kept == summary {
                    return Ok(Some(binding.clone()));
                }
            }
        }
        let Some(binding) = store.runner_head_binding(&summary.agent_id)? else {
            self.bindings.remove(&summary.agent_id);
            return Ok(None);
        };
        let binding = Arc::new(binding.without_plan_body());
        // A binding that changed after the summaries were read is still the
        // newest one, so use it, but keep it only under a summary it matches.
        if summary.summarizes(&binding) {
            self.bindings
                .insert(summary.agent_id.clone(), (summary.clone(), binding.clone()));
        } else {
            self.bindings.remove(&summary.agent_id);
        }
        Ok(Some(binding))
    }
}

/// Send status stamps for as long as core runs. A pass runs at start, after a
/// status, presence, binding or awaited-work change, and when a retry or the
/// binding refresh is due. There is no separate timer for segment expiry.
pub async fn run(
    store: Arc<AlfonsoCoreStore>,
    holder: Arc<StatusLineHolder>,
    sender: Arc<dyn RunnerHeadSender>,
    capabilities: Arc<dyn RunnerHeadCapabilitySource>,
) {
    let changes = store.change_feed().subscribe(Some(&["awaited_work"]));
    let changed = Arc::new(tokio::sync::Notify::new());
    let wake = changed.clone();
    let waker: prefrontal_core_store::change_feed::ChangeWaker =
        Arc::new(move || wake.notify_one());
    changes.set_waker(waker.clone());
    let mut status = RunnerHeadStatus::default();
    status.binding_summaries(&store).changes.set_waker(waker);
    loop {
        if changes.take().is_some() {
            for parts in status.store_parts.values_mut() {
                parts.awaited_work_changed = true;
            }
        }
        let now_ms = crate::clock::now_ms().max(0) as u64;
        let retry_at_ms = match status
            .pass(
                &store,
                &holder,
                sender.as_ref(),
                capabilities.as_ref(),
                now_ms,
            )
            .await
        {
            Ok(pass) => pass.retry_at_ms,
            Err(error) => {
                tracing::warn!(%error, "Cannot send runner-hosted head status lines");
                None
            }
        };
        let now_ms = crate::clock::now_ms().max(0) as u64;
        // A failed summary read must be retried, but not in a tight loop.
        let refresh_at_ms = status
            .binding_summaries(&store)
            .refresh_at_ms
            .unwrap_or_else(|| next_line_change_at(now_ms));
        let next_at_ms = retry_at_ms.map_or(refresh_at_ms, |at| at.min(refresh_at_ms));
        let wait = std::time::Duration::from_millis(next_at_ms.saturating_sub(now_ms));
        tokio::select! {
            () = holder.changed() => {}
            () = changed.notified() => {}
            () = tokio::time::sleep(wait) => {}
        }
    }
}
