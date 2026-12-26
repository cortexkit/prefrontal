//! The follow-up launcher: the inbox's claimant for a Broca worker that has
//! no running turn.
//!
//! A resumable terminal worker holding a due, policy-ready `wake` item gets
//! exactly one new run. The store's follow-up claim moves the task to running
//! and claims the items in one transaction; this module then renders the
//! claimed items, commits the bytes with the run's launch request, and hands
//! the attempt to the Broca adapter, which sends it and follows its receipt.
//! Every way the launch can end without reaching the worker (abandonment,
//! anchor loss, or a receipt confirming non-delivery) puts the task back to its terminal
//! fields in the store transaction that ends the attempt.
//!
//! The launch request is the task's normal admission request, as the adapter
//! builds it for a steer, sent as a plain send with no `delivery` mode: a
//! session with no run starts a turn from it, and every runner accepts it,
//! including one that advertises neither `steer` nor `delivery_order`. Items
//! a running worker could not take for want of those modes go out here.
//!
//! A launch that fails records a cutoff in the store. Only an item inserted
//! after the failure, or a timer that comes due after it, may then start a
//! run; the items that were waiting at the failure join that run but never
//! start one on their own.
//!
//! A worker task bound to a residence other than Broca gets no claim; its
//! items stay `pending` for the parent head to read.

use std::sync::Arc;

use cortexkit_role_agent_inbox::post::Attention;
use prefrontal_core_store::address_value_session;
use prefrontal_core_store::inbox::{
    ActivityObservation, BytesCommit, BytesReply, FollowUpClaim, FollowUpReply, FollowUpTarget,
    InboxAttempt, InboxItem, InboxTarget, RenderedMember,
};
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use super::broca::{BrocaWire, BrocaWorkerAdapter, BROCA_ADAPTER};
use super::render::{self, RenderMode, TemplateCatalog};
use super::scheduler::{
    module_boot_id, DeliveryOutcome, FamilyReadiness, InboxAdapter, InboxError, PendingDelivery,
    Readiness,
};
use crate::llm_runner_consumer::SendDelivery;

/// Why a pass started no follow-up run for a worker task.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NoFollowUp {
    /// The task's live scope is not on Broca: no push reaches it.
    NoDeliveryDriver,
    /// No due, policy-ready `wake` item that the failed-launch cutoff admits.
    NothingReady,
    /// The store's revalidation left no item that can start the run.
    NothingClaimable,
    /// Another claimant moved the task first.
    Lost,
    EpochMismatch,
    Unavailable,
    /// Core stopped the worker because its Broca session overflowed the model context.
    /// A run started in that session overflows again at once, so the items stay
    /// `pending` rather than being sent to the overflowed session; an owner prompt moves
    /// the worker to a fresh session.
    ContextOverflowSession,
}

/// Counts from one [`FollowUpLauncher::run_pass`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FollowUpPassReport {
    pub claimed: usize,
    pub launched: usize,
}

pub struct FollowUpLauncher {
    store: Arc<AlfonsoCoreStore>,
    wire: Arc<dyn BrocaWire>,
    broca: Arc<BrocaWorkerAdapter>,
    templates: Arc<dyn TemplateCatalog>,
    families: Arc<dyn FamilyReadiness>,
}

/// The run's launch request: the admission request the wire builds for this
/// send id, as a plain send. Without a `delivery` mode a session with no run
/// starts a turn, on every runner.
pub(super) fn launch_request(
    wire: &dyn BrocaWire,
    attempt: &InboxAttempt,
    bytes: &[u8],
) -> Result<Value, String> {
    let InboxTarget::Worker(task_id) = &attempt.target else {
        return Err("a follow-up attempt must target a worker".to_owned());
    };
    let session = address_value_session(&attempt.address).ok_or("the attempt names no session")?;
    let prompt = std::str::from_utf8(bytes).map_err(|error| error.to_string())?;
    let mut request = wire.request(
        task_id,
        session.as_str(),
        &attempt.send_id,
        prompt,
        SendDelivery::Queue,
    )?;
    if request["send_id"].as_str() != Some(attempt.send_id.as_str()) {
        return Err("the built request carries another send_id".to_owned());
    }
    if let Some(object) = request.as_object_mut() {
        object.remove("delivery");
    }
    Ok(request)
}

impl FollowUpLauncher {
    pub fn new(
        store: Arc<AlfonsoCoreStore>,
        wire: Arc<dyn BrocaWire>,
        broca: Arc<BrocaWorkerAdapter>,
        templates: Arc<dyn TemplateCatalog>,
        families: Arc<dyn FamilyReadiness>,
    ) -> Self {
        Self {
            store,
            wire,
            broca,
            templates,
            families,
        }
    }

    /// One pass over every resumable worker task with pending items: claim a
    /// follow-up run where one is due and launch it. Attempts left `claimed`
    /// or `ready` are swept by the inbox scheduler's own pass.
    pub fn run_pass(&self, now_ms: i64) -> Result<FollowUpPassReport, InboxError> {
        let mut report = FollowUpPassReport::default();
        for target in self.store.inbox_follow_up_targets()? {
            let launched = self
                .claim_task(&target, now_ms)
                .and_then(|claim| match claim {
                    Ok(pending) => self.launch(pending, now_ms).map(Some),
                    Err(_) => Ok(None),
                });
            match launched {
                Ok(None) => {}
                Ok(Some(outcome)) => {
                    report.claimed += 1;
                    report.launched += usize::from(matches!(outcome, DeliveryOutcome::Sent { .. }));
                }
                // One task's failure must not stop the others.
                Err(error) => {
                    // The same task fails again on every pass until its cause is
                    // fixed; write that once per window.
                    if let Some(held_back) = crate::log_throttle::admit(
                        "inbox.follow_up_task",
                        &format!("{} {error}", target.task_id),
                    ) {
                        tracing::error!(task_id = %target.task_id, %error, held_back, "inbox follow-up failed for task");
                    }
                }
            }
        }
        Ok(report)
    }

    /// Claim a follow-up run for `target` if a `wake` item may start one.
    pub fn claim_task(
        &self,
        target: &FollowUpTarget,
        now_ms: i64,
    ) -> Result<Result<PendingDelivery, NoFollowUp>, InboxError> {
        if target
            .residence
            .as_ref()
            .is_some_and(|residence| residence.harness != BROCA_ADAPTER)
        {
            return Ok(Err(NoFollowUp::NoDeliveryDriver));
        }
        {
            use prefrontal_core::manager::store::ManagerTaskStore;
            let task = self
                .store
                .get_task(&target.task_id)
                .map_err(|error| InboxError(error.to_string()))?;
            if task
                .as_ref()
                .and_then(crate::work_run_state::broca_context_overflow_stop)
                .is_some()
            {
                return Ok(Err(NoFollowUp::ContextOverflowSession));
            }
        }
        let catalog = self.broca.catalog_enabled();
        if self
            .store
            .inbox_worker_catalog_blocks(&target.task_id, catalog)?
        {
            // The claim below would refuse as well, but only after taking the writer.
            return Ok(Err(NoFollowUp::NothingClaimable));
        }
        let inbox_target = InboxTarget::Worker(target.task_id.clone());
        let items = self.store.inbox_pending_items_shared(&inbox_target)?;
        let mut candidates = Vec::new();
        let mut ride_only = Vec::new();
        let mut anchored = false;
        for item in items.iter() {
            if i128::from(item.notice.deliver_after_ms.unwrap_or(0)) > i128::from(now_ms) {
                continue;
            }
            let readiness = self.families.readiness(item, now_ms);
            if readiness.is_not_ready() {
                continue;
            }
            if item.notice.attention == Attention::Wake {
                let admitted = target
                    .cutoff
                    .is_none_or(|cutoff| cutoff.admits(item, now_ms));
                let unexpired = item
                    .notice
                    .expires_at_ms
                    .is_none_or(|at| i128::from(at) > i128::from(now_ms));
                if readiness == Readiness::Ready && admitted {
                    anchored |= unexpired;
                } else {
                    ride_only.push(item.item_id.clone());
                }
            }
            candidates.push(item.item_id.clone());
        }
        if !anchored {
            return Ok(Err(NoFollowUp::NothingReady));
        }
        let request = FollowUpClaim {
            task_id: target.task_id.clone(),
            expected_row_version: target.row_version,
            expected_residence_epoch: target.residence.as_ref().map(|residence| residence.epoch),
            candidate_ids: candidates,
            ride_only_ids: ride_only.clone(),
            // A worker with no running turn reads as idle now. A busy block
            // from an earlier refused send clears at that reading.
            observation: ActivityObservation {
                boot_id: module_boot_id().to_owned(),
                sequence: now_ms,
                idle: true,
                capabilities: self.wire.capabilities(),
            },
            now_ms,
        };
        let reply = if catalog {
            self.store.inbox_follow_up_claim_with_catalog(&request)?
        } else {
            self.store.inbox_follow_up_claim(&request)?
        };
        Ok(match reply {
            FollowUpReply::Claimed(claimed) => Ok(PendingDelivery {
                claimed,
                ride_only_ids: ride_only,
            }),
            FollowUpReply::Lost => Err(NoFollowUp::Lost),
            FollowUpReply::NothingClaimable => Err(NoFollowUp::NothingClaimable),
            FollowUpReply::EpochMismatch => Err(NoFollowUp::EpochMismatch),
            FollowUpReply::Unavailable => Err(NoFollowUp::Unavailable),
        })
    }

    /// Render the claimed items, commit the bytes with the launch request and
    /// hand the attempt to the Broca adapter. The anchor is the first `wake`
    /// item that may start the run; other items join in delivery order within
    /// the batching bound. A launch request that cannot be built fails the
    /// launch before the wire: the attempt is abandoned and the cutoff recorded.
    pub fn launch(
        &self,
        pending: PendingDelivery,
        now_ms: i64,
    ) -> Result<DeliveryOutcome, InboxError> {
        let PendingDelivery {
            claimed,
            ride_only_ids,
        } = pending;
        let attempt = claimed.attempt;
        let notice = render::notice_line(
            &self
                .store
                .inbox_unnamed_unconfirmed(&attempt.target, render::NOTICE_LINE_MAX_NAMES)?,
            &attempt.target,
        );
        let mode = RenderMode::for_delivery_mode(&attempt.delivery_mode);
        let rendered = render::prepare_items(
            &self.store,
            &claimed.items,
            &claimed.folds,
            mode,
            self.templates.as_ref(),
        )?;
        let starts_run = |item: &InboxItem| {
            item.notice.attention == Attention::Wake && !ride_only_ids.contains(&item.item_id)
        };
        let mut members = claimed.items;
        loop {
            let sizes = members
                .iter()
                .map(|item| {
                    rendered[&item.item_id]
                        .as_ref()
                        .map(render::PreparedItem::body_len)
                })
                .collect::<Vec<_>>();
            let anchor = members
                .iter()
                .enumerate()
                .position(|(index, item)| sizes[index].is_some() && starts_run(item));
            let user_turn = anchor.is_some_and(|index| render::is_user_turn(&members[index]));
            let notice = if user_turn { None } else { notice.clone() };
            let compose = |kept: &[usize]| {
                let parts = kept
                    .iter()
                    .filter(|index| user_turn || !render::is_user_turn(&members[**index]))
                    .filter_map(|index| rendered[&members[*index].item_id].as_ref())
                    .collect::<Vec<_>>();
                render::assemble_delivery(
                    &parts,
                    mode,
                    self.templates.as_ref(),
                    notice.as_ref().map(|line| line.text.as_str()),
                    None,
                )
            };
            let kept = anchor
                .map(|anchor| {
                    if user_turn {
                        return vec![anchor];
                    }
                    render::select_kept_with(&sizes, anchor, |kept| compose(kept).len())
                        .into_iter()
                        .filter(|index| !render::is_user_turn(&members[*index]))
                        .collect()
                })
                .unwrap_or_default();
            let bytes = compose(&kept);
            // A request that cannot be built is stored as a marker with no
            // send id, which the launch below never sends.
            let (wire_request, built) = match launch_request(self.wire.as_ref(), &attempt, &bytes) {
                Ok(request) => (request, true),
                Err(reason) => (json!({ "inbox_request_refused": reason }), false),
            };
            let request = BytesCommit {
                attempt_id: attempt.attempt_id.clone(),
                members: members
                    .iter()
                    .enumerate()
                    .map(|(index, item)| RenderedMember {
                        item_id: item.item_id.clone(),
                        kept: kept.contains(&index),
                        render_failed: sizes[index].is_none(),
                        counted_only: false,
                    })
                    .collect(),
                bytes_hash: format!("{:x}", Sha256::digest(&bytes)),
                wire_request,
                bytes,
                named_unconfirmed: notice
                    .as_ref()
                    .map(|line| line.named.clone())
                    .unwrap_or_default(),
                ride_only_ids: ride_only_ids.clone(),
                now_ms,
            };
            match self.store.inbox_commit_bytes(&request)? {
                BytesReply::Ready if built => break,
                BytesReply::Ready => {
                    tracing::error!(attempt_id = %attempt.attempt_id, "inbox follow-up launch request could not be built");
                    self.store
                        .inbox_follow_up_launch_failed(&attempt.attempt_id, now_ms)?;
                    return Ok(DeliveryOutcome::Abandoned);
                }
                BytesReply::MembershipChanged(remaining) => {
                    members.retain(|item| remaining.contains(&item.item_id));
                }
                BytesReply::Abandoned => return Ok(DeliveryOutcome::Abandoned),
                BytesReply::Refused => return Ok(DeliveryOutcome::Refused),
            }
        }
        if !self.store.inbox_mark_sending(&attempt.attempt_id, now_ms)? {
            return Ok(DeliveryOutcome::Refused);
        }
        let Some(sending) = self.store.inbox_attempt(&attempt.attempt_id)? else {
            return Err(InboxError(format!(
                "attempt {} vanished after sending",
                attempt.attempt_id
            )));
        };
        self.broca.send(&sending);
        Ok(DeliveryOutcome::Sent {
            attempt_id: sending.attempt_id,
        })
    }
}
