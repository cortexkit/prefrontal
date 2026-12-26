//! Tells one listener when a run of any runner's session starts or ends.
//!
//! Both runners name the session by its `llm-runner/v1` reference and number
//! their events per session. Model Runner's `run.started`, `run.ended` and
//! `run.skipped` are decoded by [`super::broca_run_events`]. Third-Party
//! Harnesses' `turn_started` and `turn_ended` are decoded here: a turn there is
//! one run. Its notice has an empty payload and these headers, which say all
//! that is needed: `Nats-Msg-Id` (`{session_ref}:{event}:{seq}`), the body's
//! digest, `session_ref` and, from a newer module, `run_id`. `seq` rises through
//! the session's whole life, so there is no epoch.
use super::broca_run_events::{lower_hex, BrocaEvent, RunEventKind};
use cortexkit_bus_naming::AccountNames;
use cortexkit_bus_trait::Message;

/// The module id Third-Party Harnesses publishes under.
pub const HARNESS_MODULE: &str = crate::runner_bind_identity::THALAMUS_MODULE_ID;
pub const TURN_STARTED: &str = "turn_started";
pub const TURN_ENDED: &str = "turn_ended";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunChange {
    Started,
    Ended,
    /// The runner dropped some of the session's events, so whether a run is
    /// open is no longer known.
    Lost,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunActivity {
    pub session_ref: String,
    pub change: RunChange,
    /// `seq` counts within one epoch; empty for a runner without epochs.
    pub epoch: String,
    pub seq: u64,
    /// The run that started or ended. Absent on a loss, which can span runs, and
    /// on a turn event of an older Third-Party Harnesses.
    pub run_id: Option<String>,
}

pub trait RunActivityListener: Send + Sync {
    /// `at_ms` is when the event was published. The bus delivers at least once,
    /// so the same event can come again, also after later ones. Runs on a
    /// blocking thread, and the event is acknowledged after it returns.
    fn run_changed(&self, activity: &RunActivity, at_ms: i64);
}

/// What a Model Runner event says about its session's run, if anything. A
/// paused run is still open.
pub(super) fn of_broca(event: &BrocaEvent) -> Option<RunActivity> {
    let (session_ref, change, epoch, seq, run_id) = match event {
        BrocaEvent::Run(notice) => {
            let change = match notice.kind {
                RunEventKind::Started => RunChange::Started,
                RunEventKind::Ended => RunChange::Ended,
                RunEventKind::Paused | RunEventKind::SteerConsumed | RunEventKind::Progress => {
                    return None
                }
            };
            (
                &notice.session_ref,
                change,
                &notice.epoch,
                notice.seq,
                Some(notice.run_id.clone()),
            )
        }
        BrocaEvent::Skipped(notice) => (
            &notice.session_ref,
            RunChange::Lost,
            &notice.epoch,
            notice.seq,
            None,
        ),
    };
    Some(RunActivity {
        session_ref: session_ref.clone(),
        change,
        epoch: epoch.clone(),
        seq,
        run_id,
    })
}

/// Decode a turn event of Third-Party Harnesses. `None` is any other subject;
/// `Err` is a malformed turn event.
pub fn decode_turn(
    message: &Message,
    account: &AccountNames,
) -> Option<Result<RunActivity, String>> {
    let subject = account.parse_event_subject(&message.subject).ok()?;
    if subject.module != HARNESS_MODULE || subject.version != 1 || subject.reader.is_some() {
        return None;
    }
    let change = match subject.event.as_str() {
        TURN_STARTED => RunChange::Started,
        TURN_ENDED => RunChange::Ended,
        _ => return None,
    };
    let session_ref = message
        .headers
        .get("session_ref")
        .filter(|value| lower_hex(value, 32));
    let Some(session_ref) = session_ref else {
        return Some(Err(
            "turn event session_ref must be 32 lowercase hex characters".into(),
        ));
    };
    let seq = message
        .id
        .strip_prefix(&format!("{session_ref}:{}:", subject.event))
        .and_then(|text| {
            text.parse::<u64>()
                .ok()
                .filter(|seq| seq.to_string() == text)
        });
    let Some(seq) = seq else {
        return Some(Err(
            "turn event message id does not name its session, event and position".into(),
        ));
    };
    Some(Ok(RunActivity {
        session_ref: session_ref.clone(),
        change,
        epoch: String::new(),
        seq,
        run_id: message
            .headers
            .get("run_id")
            .filter(|value| !value.is_empty())
            .cloned(),
    }))
}

#[cfg(test)]
mod tests;
