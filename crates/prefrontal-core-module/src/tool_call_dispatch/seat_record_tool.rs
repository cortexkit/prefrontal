use cortexkit_role_tool_provider::catalog::CatalogTool;
use prefrontal_campaign::seat_record::{
    record_seat_item, seat_record_tool_declaration, SeatRecordRefusal, SeatRecordTool,
};
use serde_json::json;

use crate::{
    tool_error_result, tool_success_text, CoreState, HandlerOutcome, RouteContext, ToolCallEnvelope,
};

fn recording_tool(name: &str) -> Option<SeatRecordTool> {
    match name {
        "record_claim" => Some(SeatRecordTool::Claim),
        "record_finding" => Some(SeatRecordTool::Finding),
        _ => None,
    }
}

pub(crate) fn catalog_tool(name: &str) -> Option<CatalogTool> {
    let declaration = seat_record_tool_declaration(recording_tool(name)?);
    Some(
        prefrontal_base::sidekick_lane_plan::catalog_tool(&declaration, &[])
            .expect("a built-in seat recording declaration is a valid catalog tool")
            .with_version(prefrontal_base::forwarding_provider::owned_version(name)),
    )
}

pub(super) fn dispatch(
    state: &CoreState,
    route: &RouteContext,
    call: &ToolCallEnvelope,
) -> HandlerOutcome {
    let tool = recording_tool(&call.name).expect("seat recording dispatch arm");
    match record_seat_item(
        &state.store,
        &route.session,
        tool,
        &call.arguments,
        crate::now_ms() as i64,
    ) {
        Ok(Ok(ack)) => tool_success_text(
            format!(
                "Saved {}. {} recorded items now count toward your result (withdrawn ones don't).",
                ack.item_id, ack.live_count
            ),
            json!({ "item_id": ack.item_id, "live_count": ack.live_count }),
        ),
        Ok(Err(refusal)) => {
            let code = refusal.code();
            let text = refusal_text(&refusal);
            tool_error_result(code, text)
        }
        Err(error) => tool_error_result("seat_record_store_failed", error.to_string()),
    }
}

fn refusal_text(refusal: &SeatRecordRefusal) -> String {
    match refusal {
        SeatRecordRefusal::NotCallerAttempt => {
            "This session isn't a seat of a running review, so there is nowhere to record this."
        }
        SeatRecordRefusal::RecordingNotOffered => {
            "Recording isn't offered to this seat. Put everything in submit_result."
        }
        SeatRecordRefusal::WrongToolForSeat => {
            "This seat records with the other tool: record_claim on an Athena seat, record_finding on a spec reviewer."
        }
        SeatRecordRefusal::SendNotConfirmed => {
            "Not recorded yet: the review hasn't confirmed this seat's run. Your review isn't over; record the same item again with your next call."
        }
        SeatRecordRefusal::AttemptSettled => {
            "This seat's result is already in, so nothing more can be recorded."
        }
        SeatRecordRefusal::IdMissing => {
            "Give the item an id: a short name you can reuse to replace or withdraw it."
        }
        SeatRecordRefusal::ItemInvalid { field } => {
            return format!("The item's {field} is missing or not valid. Check the tool's schema and record it again.");
        }
        SeatRecordRefusal::ReasonMissing => {
            "Withdrawing needs a reason: say why the item no longer holds."
        }
        SeatRecordRefusal::ReasonWithoutWithdraw => {
            "A reason goes only with withdrawn: true. Leave it out to record the item."
        }
        SeatRecordRefusal::IdUnknown => {
            "Nothing is recorded under this id, so there is nothing to withdraw."
        }
        SeatRecordRefusal::ItemTooLarge => {
            "The item is over 8 KB. Shorten it, or split it into separate items."
        }
        SeatRecordRefusal::ReasonTooLarge => "The reason is over 1 KB. Shorten it.",
        // Withdrawn ids still count toward the 64-id cap, so the text must not
        // suggest withdrawing one to make room.
        SeatRecordRefusal::IdCapReached => {
            "This seat has recorded 64 items, the most it can; withdrawn items count too. Put anything further in submit_result."
        }
    }
    .to_owned()
}
