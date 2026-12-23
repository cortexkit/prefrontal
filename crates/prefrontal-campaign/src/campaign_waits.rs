//! What a consult or spec campaign that is not moving waits for, and the one
//! notice its owner gets when nothing names a wait.
//!
//! An owner can keep a campaign parked by answering an escalation or a
//! recovery wall. The campaign waits for the owner to refire it with `work(spec)`.
//! [`owner_park_wait`] finds the answer so `work(show)` can name it.
//!
//! [`send_stall_notices`] is the backstop for every other stop: a consult whose
//! phase has not advanced for [`STALL_AFTER_MS`], with no open owner ask, no
//! owner park answer and no routing reset time, gets one inbox notice in the
//! campaign notice family.

use prefrontal_core::campaign::store::CampaignStore;
use prefrontal_core::campaign::types::CampaignRecord;
use prefrontal_core_store::consult_stall::StalledConsult;
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::json;

/// How long a consult's phase may stay put, with nothing named to wait for,
/// before its owner is told.
pub const STALL_AFTER_MS: i64 = 6 * 60 * 60 * 1000;

/// Stalled consults read per sweep. Running consults number in the tens, so
/// the cap only guards against a damaged store.
const STALL_SWEEP_LIMIT: usize = 500;

/// How often the recovery cadence runs the stall sweep in one process.
const STALL_SWEEP_EVERY_MS: i64 = 5 * 60 * 1000;
static LAST_STALL_SWEEP: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(i64::MIN);

pub fn next_stall_sweep_at(now: i64) -> i64 {
    let last = LAST_STALL_SWEEP.load(std::sync::atomic::Ordering::Relaxed);
    if last == i64::MIN {
        now
    } else {
        last.saturating_add(STALL_SWEEP_EVERY_MS)
    }
}

/// How many characters of the owner's answer the wait line quotes.
const ANSWER_QUOTE_CHARS: usize = 120;
const WALL_QUESTION_QUOTE_CHARS: usize = 240;

/// The answer that keeps a campaign parked until the owner refires it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OwnerParkWait {
    pub ask_id: String,
    pub answered_at_ms: i64,
    pub answer: String,
    pub wall_question: Option<String>,
}

impl OwnerParkWait {
    /// The line `work(show)` and the consult list print for the parked campaign.
    pub fn line(&self, campaign_id: &str) -> String {
        if let Some(question) = &self.wall_question {
            return format!(
                "Parked by your answer at {}: {:?}. The question was: {} Nothing runs until you refire it with work(action=\"spec\", id=\"{campaign_id}\").",
                utc(self.answered_at_ms),
                self.answer,
                quote(question, WALL_QUESTION_QUOTE_CHARS),
            );
        }
        format!(
            "Parked by your answer to {} at {}: \"{}\". It waits for you to refire it with work(action=\"spec\", id=\"{campaign_id}\").",
            self.ask_id,
            utc(self.answered_at_ms),
            quote(&self.answer, ANSWER_QUOTE_CHARS),
        )
    }
}

fn utc(at_ms: i64) -> String {
    chrono::DateTime::from_timestamp_millis(at_ms)
        .map(|at| at.format("%Y-%m-%dT%H:%M:%SZ").to_string())
        .unwrap_or_else(|| "unknown time".to_string())
}

/// A one-line excerpt with a closing ellipsis when it exceeds the limit.
fn quote(text: &str, max_chars: usize) -> String {
    let flat = text.split_whitespace().collect::<Vec<_>>().join(" ");
    if flat.chars().count() <= max_chars {
        return flat;
    }
    let mut cut = flat.chars().take(max_chars - 1).collect::<String>();
    cut.push('…');
    cut
}

/// The answer a parked campaign waits on, if the owner kept it parked.
pub fn owner_park_wait(
    store: &AlfonsoCoreStore,
    campaign: &CampaignRecord,
) -> Result<Option<OwnerParkWait>, String> {
    Ok(store
        .spec_owner_park_wait(&campaign.campaign_id)?
        .map(|wait| OwnerParkWait {
            ask_id: wait.ask_id,
            answered_at_ms: wait.answered_at_ms,
            answer: wait.answer,
            wall_question: wait.wall_question,
        }))
}

/// [`owner_park_wait`] for a campaign id, as the wait line.
pub fn owner_park_wait_line(
    store: &AlfonsoCoreStore,
    campaign_id: &str,
) -> Result<Option<String>, String> {
    let Some(campaign) = store
        .get_campaign(campaign_id)
        .map_err(|error| error.to_string())?
    else {
        return Ok(None);
    };
    Ok(owner_park_wait(store, &campaign)?.map(|wait| wait.line(campaign_id)))
}

/// The owner notice for a consult that has made no progress for `hours`.
pub fn stall_notice_text(consult_id: &str, hours: i64, phase: &str) -> String {
    format!(
        "Campaign {consult_id} has made no progress for {hours} hours in phase {phase}, and nothing names what it waits for. Show it with work(action=\"show\", id=\"{consult_id}\"), or cancel it if a later campaign replaced it."
    )
}

/// The campaign notice id of a consult's stall notice for one phase epoch.
pub fn stall_notice_id(consult_id: &str, phase_epoch: i64) -> String {
    format!("notify-consult-{consult_id}-no-progress-e{phase_epoch}")
}

/// Run [`send_stall_notices`] when the last sweep in this process is at least
/// [`STALL_SWEEP_EVERY_MS`] old. The recovery cadence calls this every pass.
pub fn send_stall_notices_when_due(store: &AlfonsoCoreStore, now: i64) {
    use std::sync::atomic::Ordering;
    let last = LAST_STALL_SWEEP.load(Ordering::Relaxed);
    if last != i64::MIN && now.saturating_sub(last) < STALL_SWEEP_EVERY_MS {
        return;
    }
    if LAST_STALL_SWEEP
        .compare_exchange(last, now, Ordering::Relaxed, Ordering::Relaxed)
        .is_err()
    {
        return;
    }
    if let Err(error) = send_stall_notices(store, now) {
        prefrontal_base::log_throttle::throttled!(warn, "campaign.consult_stall_sweep", error.to_string(); %error, "consult stall sweep failed");
    }
}

/// Send each running consult that has not advanced for [`STALL_AFTER_MS`]
/// with nothing named to wait for one notice to its owner session. A spec
/// campaign the owner parked by answering its owner-loop ask waits on that
/// answer, so it is skipped. Returns the stalls recorded this sweep.
pub fn send_stall_notices(store: &AlfonsoCoreStore, now: i64) -> Result<usize, String> {
    let stalled = store
        .stalled_consults(now, now.saturating_sub(STALL_AFTER_MS), STALL_SWEEP_LIMIT)
        .map_err(|error| error.to_string())?;
    let mut recorded = 0;
    for consult in stalled {
        let campaign = match store.get_campaign(&consult.consult_id) {
            Ok(campaign) => campaign,
            Err(error) => {
                tracing::warn!(consult = %consult.consult_id, %error, "skipping unreadable campaign in consult stall sweep");
                continue;
            }
        };
        if send_stall_notice(store, &consult, campaign.as_ref(), now)? {
            recorded += 1;
        }
    }
    Ok(recorded)
}

fn send_stall_notice(
    store: &AlfonsoCoreStore,
    consult: &StalledConsult,
    campaign: Option<&CampaignRecord>,
    now: i64,
) -> Result<bool, String> {
    // A campaign parked at an escalation keeps engine phase `fanout`; name
    // the phase `work(show)` presents instead.
    let phase = campaign
        .map(|campaign| campaign.presented_phase_token().to_string())
        .unwrap_or_else(|| consult.consult_phase.clone());
    let hours = now.saturating_sub(consult.last_progress_at) / (60 * 60 * 1000);
    let text = stall_notice_text(&consult.consult_id, hours, &phase);
    let payload = json!({
        "parts": [{"type": "text", "text": text}],
        "consult_id": consult.consult_id,
        "phase": phase,
        "stalled_since_ms": consult.last_progress_at,
    });
    let notice_id = stall_notice_id(&consult.consult_id, consult.phase_epoch);
    let outcome = store
        .record_consult_stall_notice(consult, &notice_id, &payload.to_string(), now)
        .map_err(|error| error.to_string())?;
    if outcome.is_some() {
        tracing::info!(
            consult = %consult.consult_id,
            %phase,
            hours,
            "consult has made no progress and names no wait; owner notified"
        );
    }
    Ok(outcome.is_some())
}

#[cfg(test)]
#[path = "campaign_waits_tests.rs"]
mod tests;
