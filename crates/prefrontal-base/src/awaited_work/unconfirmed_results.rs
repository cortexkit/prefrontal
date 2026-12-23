//! Settle a submitted worker's late results whose inbox send stayed `unconfirmed`.
//!
//! A late awaited result can reach Broca as a steer while the worker's run is
//! still going. If that run ends (often with `submit_result`) and Broca's
//! `send.status` then answers without a delivered receipt, the inbox item is
//! `unconfirmed`. The inbox never resends an unproven send, so before this pass
//! only its one-hour bound ended the item, by dropping the result. Until then
//! the worker's delivery stayed held, and when the bound fired the worker never
//! saw the result.
//!
//! The worker's transcript says what the model actually saw. Once its run has
//! ended, the completion path reads it and settles each such send here:
//!
//! - its send id is in the transcript, as its own entry or carried in a tool
//!   result: the send landed, so its results are recorded as delivered;
//! - the transcript covers the time of the send and the id is not in it: the
//!   send was never presented, so its results go back to `pending`. The inbox
//!   then delivers them once, under a new send, as an idle-start turn that
//!   lets the worker act on them. This is skipped while a catalog trust reader
//!   is supplied, or for a send that belongs to a catalog hold;
//! - anything else, such as a transcript that starts after the send, settles
//!   nothing, and the one-hour bound stays the backstop.

use prefrontal_core_store::inbox::{ReceiptOutcome, ReturnCause, UnconfirmedWorkerResultSend};
use prefrontal_core_store::AlfonsoCoreStore;

use crate::llm_runner_consumer::{LlmRunnerReadPage, LlmRunnerReadPageMessage};

/// What one worker transcript proves about one unconfirmed send.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SendFate {
    /// The send is in the transcript, presented at this time when Broca gave one.
    Presented(Option<i64>),
    /// The transcript covers the time of the send and does not contain it.
    NotPresented,
    /// The transcript proves neither.
    Unknown,
}

fn message_time(message: &LlmRunnerReadPageMessage) -> Option<i64> {
    message
        .delivery_origin
        .accepted_at_ms()
        .or(message.created_at_ms)
        .or(message.completed_at_ms)
}

/// Judge one send from a complete read of the worker's transcript.
pub(crate) fn send_fate(page: &LlmRunnerReadPage, send: &UnconfirmedWorkerResultSend) -> SendFate {
    let id = send.send_id.as_str();
    if let Some(message) = page.messages.iter().find(|message| {
        let origin = &message.delivery_origin;
        (message.notice && origin.send_id() == Some(id))
            || (message.role == "tool" && origin.carried_notice_send_ids().any(|sent| sent == id))
    }) {
        return SendFate::Presented(message_time(message));
    }
    // Absence proves something only if the transcript reaches back to before the
    // send and forward past it: compaction or a lineage start can hide older
    // entries, and an empty or short read says nothing about later ones.
    let times = page.messages.iter().filter_map(message_time);
    let (earliest, latest) =
        times.fold((None, None), |(lo, hi): (Option<i64>, Option<i64>), at| {
            (
                Some(lo.map_or(at, |lo| lo.min(at))),
                Some(hi.map_or(at, |hi| hi.max(at))),
            )
        });
    match (earliest, latest) {
        (Some(earliest), Some(latest))
            if earliest <= send.sent_at_ms && send.sent_at_ms <= latest =>
        {
            SendFate::NotPresented
        }
        _ => SendFate::Unknown,
    }
}

/// Apply what the transcript proves to each send, and return how many settled.
/// A presented send lands at its presentation time. When Broca gave none it
/// lands at `now`, after the worker's last turn, so the completion path treats
/// the result as unread and prompts the worker to read it before accepting.
pub(crate) fn settle_from_transcript(
    store: &AlfonsoCoreStore,
    sends: &[UnconfirmedWorkerResultSend],
    page: &LlmRunnerReadPage,
    now: i64,
    catalog_enabled: bool,
) -> usize {
    // The lost answer may be a catalog refusal, or the send may still arrive.
    // Only the runner's own receipt may then return the result for a new send.
    let keeps_unknown = |send: &UnconfirmedWorkerResultSend| {
        catalog_enabled
            || store
                .inbox_worker_catalog_owns_send(&send.attempt_id)
                .unwrap_or(true)
    };
    let mut settled = 0;
    for send in sends {
        let (outcome, at) = match send_fate(page, send) {
            SendFate::Presented(at) => (
                ReceiptOutcome::Landed,
                at.map_or(now, |at| at.max(send.sent_at_ms)).min(now),
            ),
            SendFate::NotPresented if keeps_unknown(send) => continue,
            SendFate::NotPresented => (ReceiptOutcome::Unsent(ReturnCause::Unblocked), now),
            SendFate::Unknown => continue,
        };
        // A definite answer clears the record that keeps this session waiting
        // on the send's receipt before it admits other sends, as Broca's own
        // landed or not-sent answer would.
        if let Some(session) = &send.session {
            if let Err(error) = store.record_owned_send_receipt(session, &send.send_id, false) {
                tracing::warn!(attempt_id = %send.attempt_id, %error, "could not clear a settled worker send's admission wait");
                continue;
            }
        }
        match store.inbox_receipt(&send.attempt_id, &outcome, at) {
            Ok(report) => settled += usize::from(report.changed_items > 0),
            Err(error) => {
                tracing::warn!(attempt_id = %send.attempt_id, %error, "could not settle an unconfirmed worker result from the transcript");
            }
        }
    }
    settled
}
