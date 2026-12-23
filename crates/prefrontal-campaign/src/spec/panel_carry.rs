//! Carrying a spec review panel from one round to the next.
//!
//! A seat that returns no verdict in a round is dropped for that round only: the
//! next round seats it again on the same route (model and variant). A seat is
//! retired for the rest of the campaign only when it was sent and returned no
//! verdict in two consecutive rounds, or when the campaign owner answered a
//! parked question about that seat by continuing without it. A round whose last
//! attempt Broca interrupted is not a miss: the substrate stopped the seat. The carried panel is
//! a pure function of stored rows (the current and previous panels, the attempts,
//! the verdicts, and the owner's answers), so a restart between rounds seats the
//! same slots.
//!
//! Slot positions are stable across rounds: a panel is a list with one entry per
//! roster slot, and a seat that is out is `None` rather than removed.

use std::collections::BTreeSet;

use prefrontal_core::consult::{ConsultPhase, LlmAttemptRecord, MemberVerdictRecord};
use serde::Serialize;

use prefrontal_base::routing_cooldown::PanelMember;

/// Why a seat left the panel for the rest of the campaign. Recorded on the
/// round's validation row under [`SEAT_RETIREMENTS_KEY`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SeatRetirement {
    pub slot: usize,
    pub route_key: String,
    /// `two_rounds_without_verdict` or `owner_continued_without_seat`.
    pub reason: &'static str,
    /// The rounds the reason covers, oldest first.
    pub rounds: Vec<i64>,
    /// The failure code of the seat's last attempt in each of those rounds, oldest
    /// first. Empty for an owner decision.
    pub failure_codes: Vec<String>,
}

/// Key of the retirement list in a spec round's `validation_json`.
pub const SEAT_RETIREMENTS_KEY: &str = "seat_retirements";

/// Key of the provider-refusal list in a spec round's `validation_json`.
pub const SEAT_REFUSALS_KEY: &str = "seat_refusals";

/// A seat whose provider refused the round's input on safety grounds. Recorded on the
/// round's validation row under [`SEAT_REFUSALS_KEY`] so the round says why the seat
/// changed model or went without a verdict.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SeatRefusal {
    pub slot: usize,
    /// The route the provider refused on.
    pub route_key: String,
    /// Why, in the provider's name ("Anthropic refused the input on safety grounds").
    pub reason: String,
    /// The route the slot was re-seated on for the round, or `None` when no runner-up
    /// was left and the seat was dropped for the round.
    pub reseated_on: Option<String>,
}

fn attempt_error(attempt: &LlmAttemptRecord) -> Option<serde_json::Value> {
    attempt
        .error_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok())
}

fn subject_route(subject_key: &str) -> &str {
    subject_key
        .split_once(':')
        .map_or(subject_key, |(_, route)| route)
}

fn replaces_subject(attempt: &LlmAttemptRecord) -> Option<String> {
    attempt
        .registry_context_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok())
        .and_then(|metadata| {
            metadata
                .get("replaces_subject")?
                .as_str()
                .map(str::to_owned)
        })
}

/// Every seat of `round` whose provider refused its input, with the route it was
/// re-seated on when a runner-up took the slot.
pub fn seat_refusals(attempts: &[LlmAttemptRecord], round: i64) -> Vec<SeatRefusal> {
    let round_attempts = attempts
        .iter()
        .filter(|attempt| attempt.phase == ConsultPhase::Fanout && attempt.round == round)
        .collect::<Vec<_>>();
    round_attempts
        .iter()
        .filter_map(|attempt| {
            let error = attempt_error(attempt)?;
            if error.get("code")?.as_str()? != prefrontal_base::llm_runner_consumer::PROVIDER_REFUSED {
                return None;
            }
            let slot = member_slot_index(&attempt.subject_key)?;
            let reseated_on = round_attempts
                .iter()
                .find(|other| replaces_subject(other).as_deref() == Some(&attempt.subject_key))
                .map(|other| subject_route(&other.subject_key).to_string());
            Some(SeatRefusal {
                slot,
                route_key: subject_route(&attempt.subject_key).to_string(),
                reason: {
                    let detail = error
                        .get("detail")
                        .and_then(serde_json::Value::as_str)
                        .unwrap_or("the provider refused the input on safety grounds");
                    prefrontal_base::llm_runner_consumer::provider_message::provider_message_from_error(
                        &error,
                    )
                    .map_or_else(
                        || detail.to_string(),
                        |message| format!("{detail}: {message}"),
                    )
                },
                reseated_on,
            })
        })
        .collect()
}

/// The member a slot was re-seated on in `round` after its provider refused the input:
/// the newest replacement attempt in the slot that carries its member. The next round
/// seats that member, since the refusing model would read much the same document.
fn refusal_replacement_member(
    attempts: &[LlmAttemptRecord],
    round: i64,
    slot: usize,
) -> Option<PanelMember> {
    let refused = slot_attempts(attempts, round, slot)
        .filter(|attempt| {
            attempt_error(attempt)
                .and_then(|error| error.get("code")?.as_str().map(str::to_owned))
                .as_deref()
                == Some(prefrontal_base::llm_runner_consumer::PROVIDER_REFUSED)
        })
        .map(|attempt| attempt.subject_key.clone())
        .collect::<BTreeSet<_>>();
    slot_attempts(attempts, round, slot)
        .filter(|attempt| {
            replaces_subject(attempt).is_some_and(|subject| refused.contains(&subject))
        })
        .max_by_key(|attempt| attempt.created_at)
        .and_then(|attempt| {
            let metadata = serde_json::from_str::<serde_json::Value>(
                attempt.registry_context_json.as_deref()?,
            )
            .ok()?;
            serde_json::from_value::<PanelMember>(metadata.get("member")?.clone()).ok()
        })
}

pub const RETIRED_TWO_ROUNDS_WITHOUT_VERDICT: &str = "two_rounds_without_verdict";
pub const RETIRED_BY_OWNER: &str = "owner_continued_without_seat";

#[derive(Debug, Clone, PartialEq)]
pub struct CarriedPanel {
    pub panel: Vec<Option<PanelMember>>,
    pub retirements: Vec<SeatRetirement>,
}

/// What one seat did in one round.
#[derive(Debug, Clone, PartialEq, Eq)]
enum SeatRound {
    Verdict,
    /// Sent at least once and ended the round without a verdict; carries the
    /// failure code of its last attempt.
    Missed(String),
    /// Never sent this round (for example skipped because routing refused its
    /// route at round start). Neither a verdict nor a miss.
    NotSent,
    /// Its last attempt this round was a run Broca interrupted (a Broca restart).
    /// The substrate stopped the seat, so this is neither a verdict nor a miss.
    Interrupted,
}

/// Parse the slot index out of a member subject key (`slot<N>:<route>`).
pub fn member_slot_index(subject_key: &str) -> Option<usize> {
    subject_key
        .strip_prefix("slot")?
        .split_once(':')?
        .0
        .parse()
        .ok()
}

fn slot_attempts<'a>(
    attempts: &'a [LlmAttemptRecord],
    round: i64,
    slot: usize,
) -> impl Iterator<Item = &'a LlmAttemptRecord> {
    attempts.iter().filter(move |attempt| {
        attempt.phase == ConsultPhase::Fanout
            && attempt.round == round
            && member_slot_index(&attempt.subject_key) == Some(slot)
    })
}

/// Whether a seat already returned a verdict in `round`.
pub fn slot_has_verdict(verdicts: &[MemberVerdictRecord], round: i64, slot: usize) -> bool {
    verdicts.iter().any(|verdict| {
        verdict.round == round && member_slot_index(&verdict.member_key) == Some(slot)
    })
}

/// The failure code recorded on an attempt, falling back to its state token when
/// the attempt carries no structured error.
fn attempt_failure_code(attempt: &LlmAttemptRecord) -> String {
    attempt
        .error_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok())
        .and_then(|error| error.get("code")?.as_str().map(str::to_owned))
        .filter(|code| !code.is_empty())
        .unwrap_or_else(|| attempt.state.token().to_string())
}

fn seat_round(
    attempts: &[LlmAttemptRecord],
    verdicts: &[MemberVerdictRecord],
    round: i64,
    slot: usize,
) -> SeatRound {
    if slot_has_verdict(verdicts, round, slot) {
        return SeatRound::Verdict;
    }
    let last = slot_attempts(attempts, round, slot)
        .max_by_key(|attempt| (attempt.attempt_n, attempt.created_at));
    match last {
        None => SeatRound::NotSent,
        Some(attempt) => {
            let code = attempt_failure_code(attempt);
            if prefrontal_base::worker_liveness::is_interrupted_run_code(&code) {
                SeatRound::Interrupted
            } else {
                SeatRound::Missed(code)
            }
        }
    }
}

/// Slots whose seat the owner let go: an answered owner-loop wall question about
/// one of the seat's attempts in `round` (a reply-decode refusal or a provider
/// retry-after wall), answered with the "continue with the seats available"
/// option. `ask_for` returns the wall ask for the request id.
pub fn owner_dropped_slots(
    attempts: &[LlmAttemptRecord],
    round: i64,
    ask_for: impl Fn(&str) -> Option<prefrontal_core::ask::AskRequest>,
) -> BTreeSet<usize> {
    attempts
        .iter()
        .filter(|attempt| attempt.phase == ConsultPhase::Fanout && attempt.round == round)
        .filter_map(|attempt| {
            let slot = member_slot_index(&attempt.subject_key)?;
            [
                format!("owner-loop-wall-{}", attempt.attempt_id),
                format!("owner-loop-wall-{}-decode", attempt.attempt_id),
            ]
            .iter()
            .filter_map(|ask_id| ask_for(ask_id))
            .any(|ask| answer_continues_without_seat(&ask))
            .then_some(slot)
        })
        .collect()
}

/// The owner questions raised when a seat's attempt hits a wall (a reply-decode
/// refusal or a provider retry-after) offer "continue with the seats available";
/// every other option (wait, refire, switch the synthesizer pin) keeps the seat.
/// The round-0 seating-shortfall question reads its answer the same way.
pub use prefrontal_core::campaign::owner_answer::answer_continues_without_seat;

/// Build the panel for round `round + 1` from round `round`'s panel.
///
/// `previous_panel` is the panel of round `round - 1` when one exists. A slot that
/// is `None` in the current panel stays `None`: it was retired or never seated.
pub fn carry_spec_panel(
    current: &[Option<PanelMember>],
    round: i64,
    previous_panel: Option<&[Option<PanelMember>]>,
    attempts: &[LlmAttemptRecord],
    verdicts: &[MemberVerdictRecord],
    owner_dropped: &BTreeSet<usize>,
) -> CarriedPanel {
    let mut retirements = Vec::new();
    let panel = current
        .iter()
        .enumerate()
        .map(|(slot, member)| {
            let seated = member.as_ref()?;
            let replacement = refusal_replacement_member(attempts, round, slot);
            let member = replacement.as_ref().unwrap_or(seated);
            if owner_dropped.contains(&slot) {
                retirements.push(SeatRetirement {
                    slot,
                    route_key: member.route_key.clone(),
                    reason: RETIRED_BY_OWNER,
                    rounds: vec![round],
                    failure_codes: Vec::new(),
                });
                return None;
            }
            let SeatRound::Missed(current_code) = seat_round(attempts, verdicts, round, slot)
            else {
                return Some(member.clone());
            };
            let seated_before = previous_panel
                .and_then(|panel| panel.get(slot))
                .is_some_and(Option::is_some);
            let previous = seated_before.then(|| seat_round(attempts, verdicts, round - 1, slot));
            match previous {
                Some(SeatRound::Missed(previous_code)) => {
                    retirements.push(SeatRetirement {
                        slot,
                        route_key: member.route_key.clone(),
                        reason: RETIRED_TWO_ROUNDS_WITHOUT_VERDICT,
                        rounds: vec![round - 1, round],
                        failure_codes: vec![previous_code, current_code],
                    });
                    None
                }
                _ => Some(member.clone()),
            }
        })
        .collect();
    CarriedPanel { panel, retirements }
}

/// Seats of round `round` that must ask routing before they are sent: seated in
/// the stored panel, not sent yet this round, and without a verdict in the round
/// before (a seat that answered last round continues without a new check). Round
/// 0 is excluded because its panel was just chosen by routing.
pub fn reseat_candidates(
    panel: &[Option<PanelMember>],
    round: i64,
    attempts: &[LlmAttemptRecord],
    verdicts: &[MemberVerdictRecord],
) -> Vec<(usize, PanelMember)> {
    if round <= 0 {
        return Vec::new();
    }
    panel
        .iter()
        .enumerate()
        .filter_map(|(slot, member)| Some((slot, member.as_ref()?)))
        .filter(|(slot, _)| slot_attempts(attempts, round, *slot).next().is_none())
        .filter(|(slot, _)| !slot_has_verdict(verdicts, round - 1, *slot))
        .map(|(slot, member)| (slot, member.clone()))
        .collect()
}

/// Match routing's admitted members back to candidate slots by capacity key.
/// Several slots may pin the same model, so each admitted member admits one slot.
/// Returns the refused slots.
pub fn refused_reseat_slots(
    candidates: &[(usize, PanelMember)],
    admitted_route_keys: &[String],
    capacity_of: impl Fn(&str) -> String,
) -> BTreeSet<usize> {
    let mut remaining = admitted_route_keys
        .iter()
        .map(|route_key| capacity_of(route_key))
        .collect::<Vec<_>>();
    candidates
        .iter()
        .filter_map(|(slot, member)| {
            let capacity = capacity_of(&member.route_key);
            match remaining.iter().position(|admitted| *admitted == capacity) {
                Some(index) => {
                    remaining.swap_remove(index);
                    None
                }
                None => Some(*slot),
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use prefrontal_core::consult::LlmAttemptState;
    use serde_json::json;

    fn seat(model: &str) -> Option<PanelMember> {
        Some(PanelMember {
            seat_variant: None,
            context_window: None,
            route_key: format!("p/{model}"),
            prompt_params: json!({"variant": "high"}),
            family: None,
            temperature: None,
            max_output_tokens: None,
        })
    }

    fn attempt(
        round: i64,
        slot: usize,
        state: LlmAttemptState,
        code: Option<&str>,
    ) -> LlmAttemptRecord {
        let subject = format!("slot{slot}:p/m{slot}");
        LlmAttemptRecord {
            attempt_id: format!("ct_x-fanout-r{round}-{subject}-1"),
            consult_id: "ct_x".into(),
            phase: ConsultPhase::Fanout,
            round,
            subject_key: subject,
            attempt_n: 1,
            phase_epoch: 0,
            input_evidence_watermark: 0,
            send_payload_json: String::new(),
            payload_digest: String::new(),
            registry_context_json: None,
            usage_json: None,
            session_id: String::new(),
            send_id: String::new(),
            state,
            next_action_at: 0,
            probe_attempts: 0,
            cancel_requested_at: None,
            cancel_grace_at: None,
            result_ref: None,
            rejected_text: None,
            error_json: code.map(|code| json!({"code": code}).to_string()),
            late_recovery_status: None,
            created_at: round * 1_000,
            sent_at: None,
            settled_at: None,
        }
    }

    fn verdict(round: i64, slot: usize) -> MemberVerdictRecord {
        MemberVerdictRecord {
            round,
            member_key: format!("slot{slot}:p/m{slot}"),
            attempt_id: String::new(),
            verdict_json: "{}".into(),
            based_on: 0,
            ingest_flags_json: "{}".into(),
        }
    }

    /// Round `round` where every slot in `answered` returned a verdict and every
    /// slot in `failed` was sent and failed with `code`.
    fn round_rows(
        round: i64,
        answered: &[usize],
        failed: &[(usize, &str)],
    ) -> (Vec<LlmAttemptRecord>, Vec<MemberVerdictRecord>) {
        let mut attempts = Vec::new();
        let mut verdicts = Vec::new();
        for slot in answered {
            attempts.push(attempt(round, *slot, LlmAttemptState::Replied, None));
            verdicts.push(verdict(round, *slot));
        }
        for (slot, code) in failed {
            attempts.push(attempt(round, *slot, LlmAttemptState::Failed, Some(code)));
        }
        (attempts, verdicts)
    }

    fn roster() -> Vec<Option<PanelMember>> {
        vec![seat("m0"), seat("m1"), seat("m2")]
    }

    /// A slot whose provider refused the input and was re-seated on a runner-up that
    /// answered carries the runner-up into the next round: the refusing model would read
    /// much the same document. Other slots keep their seats.
    #[test]
    fn a_slot_reseated_after_a_provider_refusal_carries_the_runner_up_forward() {
        let (mut attempts, mut verdicts) = round_rows(
            0,
            &[0, 2],
            &[(1, prefrontal_base::llm_runner_consumer::PROVIDER_REFUSED)],
        );
        let runner_up = PanelMember {
            seat_variant: None,
            context_window: None,
            route_key: "p/spare".into(),
            prompt_params: json!({"variant": "high"}),
            family: None,
            temperature: None,
            max_output_tokens: None,
        };
        let mut replacement = attempt(0, 1, LlmAttemptState::Replied, None);
        replacement.subject_key = "slot1:p/spare".into();
        replacement.created_at += 1;
        replacement.registry_context_json = Some(
            json!({"slot": 1, "member": runner_up, "replaces_subject": "slot1:p/m1"}).to_string(),
        );
        attempts.push(replacement);
        verdicts.push(MemberVerdictRecord {
            member_key: "slot1:p/spare".into(),
            ..verdict(0, 1)
        });
        let carried = carry_spec_panel(&roster(), 0, None, &attempts, &verdicts, &BTreeSet::new());
        assert_eq!(carried.panel, vec![seat("m0"), Some(runner_up), seat("m2")]);
        assert!(carried.retirements.is_empty(), "{:?}", carried.retirements);
        assert_eq!(
            seat_refusals(&attempts, 0),
            vec![SeatRefusal {
                slot: 1,
                route_key: "p/m1".into(),
                reason: "the provider refused the input on safety grounds".into(),
                reseated_on: Some("p/spare".into()),
            }]
        );
    }

    #[test]
    fn a_seat_that_fails_once_is_seated_again_next_round_on_the_same_route() {
        let (attempts, verdicts) = round_rows(
            0,
            &[0, 2],
            &[(1, "cancel_grace_terminal_without_result_superseded")],
        );
        let carried = carry_spec_panel(&roster(), 0, None, &attempts, &verdicts, &BTreeSet::new());
        assert_eq!(
            carried.panel,
            roster(),
            "the failed seat keeps its slot, model and variant"
        );
        assert!(carried.retirements.is_empty(), "{:?}", carried.retirements);

        // A later first miss (the seat answered the round before) also re-seats.
        let (mut attempts, mut verdicts) = round_rows(0, &[0, 1, 2], &[]);
        let (next_attempts, next_verdicts) = round_rows(1, &[0, 2], &[(1, "provider_error")]);
        attempts.extend(next_attempts);
        verdicts.extend(next_verdicts);
        let carried = carry_spec_panel(
            &roster(),
            1,
            Some(&roster()),
            &attempts,
            &verdicts,
            &BTreeSet::new(),
        );
        assert_eq!(carried.panel, roster());
    }

    #[test]
    fn two_consecutive_rounds_without_a_verdict_retire_the_seat_with_both_failure_codes() {
        let (mut attempts, mut verdicts) = round_rows(
            0,
            &[0, 2],
            &[(1, "cancel_grace_terminal_without_result_superseded")],
        );
        let (next_attempts, next_verdicts) = round_rows(1, &[0, 2], &[(1, "provider_error")]);
        attempts.extend(next_attempts);
        verdicts.extend(next_verdicts);
        let carried = carry_spec_panel(
            &roster(),
            1,
            Some(&roster()),
            &attempts,
            &verdicts,
            &BTreeSet::new(),
        );
        assert_eq!(carried.panel, vec![seat("m0"), None, seat("m2")]);
        assert_eq!(
            carried.retirements,
            vec![SeatRetirement {
                slot: 1,
                route_key: "p/m1".into(),
                reason: RETIRED_TWO_ROUNDS_WITHOUT_VERDICT,
                rounds: vec![0, 1],
                failure_codes: vec![
                    "cancel_grace_terminal_without_result_superseded".into(),
                    "provider_error".into()
                ],
            }]
        );

        // Once retired the seat stays out, and the retirement is not re-recorded.
        let (third_attempts, third_verdicts) = round_rows(2, &[0, 2], &[]);
        attempts.extend(third_attempts);
        verdicts.extend(third_verdicts);
        let later = carry_spec_panel(
            &carried.panel,
            2,
            Some(&roster()),
            &attempts,
            &verdicts,
            &BTreeSet::new(),
        );
        assert_eq!(later.panel, vec![seat("m0"), None, seat("m2")]);
        assert!(later.retirements.is_empty());
    }

    #[test]
    fn a_round_the_seat_was_not_sent_in_is_neither_a_verdict_nor_a_miss() {
        // Round 0: slot 1 failed. Round 1: routing refused its route, so it was never
        // sent. The carried panel keeps it; round 2 failing once more does not retire
        // it because round 1 was not a miss.
        let (mut attempts, mut verdicts) = round_rows(0, &[0, 2], &[(1, "provider_error")]);
        let (next_attempts, next_verdicts) = round_rows(1, &[0, 2], &[]);
        attempts.extend(next_attempts);
        verdicts.extend(next_verdicts);
        let carried = carry_spec_panel(
            &roster(),
            1,
            Some(&roster()),
            &attempts,
            &verdicts,
            &BTreeSet::new(),
        );
        assert_eq!(carried.panel, roster());
        let (third_attempts, third_verdicts) = round_rows(2, &[0, 2], &[(1, "provider_error")]);
        attempts.extend(third_attempts);
        verdicts.extend(third_verdicts);
        let carried = carry_spec_panel(
            &roster(),
            2,
            Some(&roster()),
            &attempts,
            &verdicts,
            &BTreeSet::new(),
        );
        assert_eq!(carried.panel, roster());
    }

    #[test]
    fn a_round_broca_interrupted_the_seat_in_is_not_a_miss() {
        // Round 0: slot 1's run was interrupted by a Broca restart. Round 1: it fails
        // for its own reason. One miss is not two, so the seat stays.
        let (mut attempts, mut verdicts) = round_rows(
            0,
            &[0, 2],
            &[(1, prefrontal_base::worker_liveness::RUN_INTERRUPTED)],
        );
        let (next_attempts, next_verdicts) = round_rows(1, &[0, 2], &[(1, "provider_error")]);
        attempts.extend(next_attempts);
        verdicts.extend(next_verdicts);
        let carried = carry_spec_panel(
            &roster(),
            1,
            Some(&roster()),
            &attempts,
            &verdicts,
            &BTreeSet::new(),
        );
        assert_eq!(carried.panel, roster());
        assert!(carried.retirements.is_empty(), "{:?}", carried.retirements);
    }

    #[test]
    fn a_seat_the_owner_continued_without_stays_out() {
        let (attempts, verdicts) = round_rows(0, &[0, 2], &[(1, "member_reply_schema")]);
        let failed_id = attempts
            .iter()
            .find(|attempt| attempt.subject_key.starts_with("slot1:"))
            .unwrap()
            .attempt_id
            .clone();
        let ask_for = |ask_id: &str, answer: &str| {
            (ask_id == format!("owner-loop-wall-{failed_id}-decode")).then(|| {
                serde_json::from_value(serde_json::json!({
                    "requestID": ask_id,
                    "purpose": "general",
                    "recipientKind": "parent_session",
                    "askerSessionID": "ct_test",
                    "question": "How should the parked campaign proceed?",
                    "options": [
                        {"label": "continue with the seats available"},
                        {"label": "wait for a compatible reply decoder"},
                    ],
                    "answerKind": "single",
                    "answer": answer,
                    "urgency": "high",
                    "blocking": true,
                    "askedAt": 0,
                }))
                .unwrap()
            })
        };
        let dropped = owner_dropped_slots(&attempts, 0, |id| {
            ask_for(id, "continue with the seats available")
        });
        assert_eq!(dropped, BTreeSet::from([1]));
        let waited = owner_dropped_slots(&attempts, 0, |id| {
            ask_for(id, "wait for a compatible reply decoder")
        });
        assert!(
            waited.is_empty(),
            "only the continue option lets the seat go"
        );

        let carried = carry_spec_panel(&roster(), 0, None, &attempts, &verdicts, &dropped);
        assert_eq!(carried.panel, vec![seat("m0"), None, seat("m2")]);
        assert_eq!(carried.retirements[0].reason, RETIRED_BY_OWNER);
    }

    #[test]
    fn the_carried_panel_is_a_function_of_stored_rows() {
        let (attempts, verdicts) = round_rows(0, &[0], &[(1, "a"), (2, "b")]);
        let first = carry_spec_panel(&roster(), 0, None, &attempts, &verdicts, &BTreeSet::new());
        let mut reversed = attempts.clone();
        reversed.reverse();
        let second = carry_spec_panel(&roster(), 0, None, &reversed, &verdicts, &BTreeSet::new());
        assert_eq!(first, second);
    }

    #[test]
    fn reseat_candidates_are_unsent_seats_without_a_verdict_last_round() {
        let (mut attempts, mut verdicts) = round_rows(0, &[0, 2], &[(1, "provider_error")]);
        // Round 1 has started: slot 0 is already sent.
        attempts.push(attempt(1, 0, LlmAttemptState::Sent, None));
        let candidates = reseat_candidates(&roster(), 1, &attempts, &verdicts);
        assert_eq!(
            candidates.iter().map(|(slot, _)| *slot).collect::<Vec<_>>(),
            vec![1]
        );
        assert!(reseat_candidates(&roster(), 0, &attempts, &verdicts).is_empty());
        verdicts.push(verdict(0, 1));
        assert!(reseat_candidates(&roster(), 1, &attempts, &verdicts).is_empty());
    }

    #[test]
    fn refused_slots_match_admitted_members_by_capacity_one_for_one() {
        let candidates = vec![
            (1, seat("m1").unwrap()),
            (3, seat("m1").unwrap()),
            (4, seat("m4").unwrap()),
        ];
        let capacity = |route: &str| route.split('/').take(2).collect::<Vec<_>>().join("/");
        let refused = refused_reseat_slots(&candidates, &["p/m1/high".to_string()], capacity);
        assert_eq!(refused, BTreeSet::from([3, 4]));
    }
}
