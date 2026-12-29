//! Who takes over a review seat whose model can't finish the round.

use super::*;

/// What becomes of the seat. Whether the round is still worth finishing without it
/// is the decision of the driver, because verdicts and specs need different numbers
/// of reviewers.
pub(crate) enum SeatReplacement {
    Replace(Box<PanelMember>),
    /// Nobody can take the seat now. The error says when routing can be asked again.
    /// The driver waits only if the round has no answer without this seat.
    Wait(String),
    Drop,
}

impl CampaignService {
    /// Replace the model of a failed seat: with the first admissible spare stored for
    /// the same phase of routing's selection, otherwise with the model that routing
    /// names against the panel's `record`.
    ///
    /// Routing is asked only if the failed model can't answer this prompt at all: it
    /// used up its output limit, its provider refused the input, or its account stays
    /// limited past the deadline (`account_wait_spent`). Any other failure can at most
    /// use a spare. `used` holds every route this consult seated or sent, so the same
    /// model never gets the prompt again. `families` are those of the other seats;
    /// routing checks its own answer against the families in the record.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn replace_failed_seat(
        &self,
        snapshot: &ConsultSnapshot,
        slot: usize,
        failed: &LlmAttemptRecord,
        account_wait_spent: bool,
        record: Option<Value>,
        used: &BTreeSet<String>,
        families: &BTreeSet<String>,
    ) -> Result<SeatReplacement, ManagerOpError> {
        let panel_round = snapshot
            .panel_round
            .as_ref()
            .ok_or_else(|| ManagerOpError::corrupt("fanout phase has no panel round"))?;
        let cost = super::super::spend_recovery::cost(&snapshot.consult, now_ms());
        let spares = phase_spares(
            &panel_round.runner_up_json,
            seat_phase(panel_round.selection_meta_json.as_deref(), slot),
        )
        .map_err(ManagerOpError::corrupt)?;
        let spare = if cost.is_some() {
            Ok(self.restricted_spare(&snapshot.consult, used, families))
        } else {
            self.first_uncooled_runner_up(&snapshot.consult, slot, &spares, |candidate| {
                spare_may_fill_seat(candidate, used, families)
            })
            .await
        };
        let ask_routing = account_wait_spent || seat_needs_another_model(failed);
        let replacement = match spare {
            Ok(Some(spare)) => Ok(Some(spare)),
            // While routing is away, asking it again right after can't help.
            Err(outage) if is_routing_outage(&outage) => Err(outage),
            none if ask_routing => {
                let context = failed
                    .registry_context_json
                    .as_deref()
                    .and_then(|raw| serde_json::from_str::<Value>(raw).ok());
                let routing_slot = context
                    .as_ref()
                    .and_then(|context| context["member"]["promptParams"]["panel_slot"].as_u64())
                    .unwrap_or(slot as u64);
                let routed = self
                    .routed_member_reseat(routing_slot, record, used, cost)
                    .await;
                finish_reseat(routed, none.err())
            }
            none => none,
        };
        match replacement {
            Ok(Some(member)) => Ok(SeatReplacement::Replace(Box::new(member))),
            Ok(None) => Ok(SeatReplacement::Drop),
            // A limit can last for days, so only this seat waits for its reset. An outage of
            // routing ends within minutes, and so does a wait for a free place on a busy
            // account. For a refused or exhausted seat those are errors, and the whole
            // round tries again soon.
            Err(error)
                if selection_wait_error(&error)
                    && (account_wait_spent
                        || (ask_routing
                            && !is_routing_outage(&error)
                            && concurrency_full_error_reset(&error).is_none())) =>
            {
                Ok(SeatReplacement::Wait(error))
            }
            Err(error) => Err(ManagerOpError::executor(error)),
        }
    }

    /// Ask routing to replace an exhausted seat against the record of its panel.
    /// Without a record or an admissible replacement, the seat is dropped.
    async fn routed_member_reseat(
        &self,
        slot: u64,
        record: Option<Value>,
        used: &BTreeSet<String>,
        cost: Option<cortexkit_role_routing::cost::Cost>,
    ) -> Result<Option<PanelMember>, String> {
        let Some(record) = record else {
            return Ok(None);
        };
        match self
            .ctx
            .route_cooldown_recorder
            .replace_panel(record, slot, used.iter().cloned().collect(), cost)
            .await
        {
            Ok((Some(mut member), record)) => {
                if record["request"]["cost"] == "nothing_extra" {
                    if !self.runner_honors_cost(&member.prompt_params).await {
                        if let Some(decision) =
                            member.prompt_params["replacementDecisionID"].as_str()
                        {
                            self.ctx
                                .route_cooldown_recorder
                                .cancel_route_decision(decision)
                                .await?;
                        }
                        return Ok(None);
                    }
                    member.prompt_params[super::super::spend_recovery::RESTRICTED_SEAT] =
                        json!(true);
                }
                Ok(Some(member))
            }
            Ok((None, record)) => finish_reseat(Ok(None), replacement_capacity_error(&record)),
            Err(error)
                if terminal_select_request_refusal(&error).is_some()
                    || selection_wait_error(&error) =>
            {
                Err(error)
            }
            Err(error) => {
                eprintln!("[{PREFRONTAL_MODULE_ID}] panel replacement failed: {error}");
                Ok(None)
            }
        }
    }
}

/// Whether the model of a failed seat would fail the same prompt again: it wrote up
/// to its output limit without an answer, or its provider refused the input.
pub(crate) fn seat_needs_another_model(failed: &LlmAttemptRecord) -> bool {
    crate::consult::panel_seating::output_exhausted(failed)
        || prefrontal_base::worker_liveness::attempt_error_is_provider_refused(
            failed.error_json.as_deref(),
        )
}
