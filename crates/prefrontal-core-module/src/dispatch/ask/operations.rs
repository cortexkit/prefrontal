use super::{op, ManagementOperation, ManagementOperationKind};

pub fn operations() -> Vec<ManagementOperation> {
    use ManagementOperationKind::{Mutate, Query};
    vec![
        op("ask.record", Mutate),
        op("ask.get", Query),
        op("ask.attachment_content", Query),
        op("ask.request_clarification", Mutate),
        op("ask.append_context", Mutate),
        op("ask.get_active_for_task", Query),
        op("ask.get_current_for_task", Query),
        op("ask.list_pending_for_parent", Query),
        op("ask.list_answered_unconsumed", Query),
        op("ask.list_pending_for_user", Query),
        op("ask.list_pending_user_asks_for_proceed", Query),
        op("ask.list_reclaimable_user_asks", Query),
        op("ask.persist_answer", Mutate),
        op("ask.supervisor_answer", Mutate),
        op("ask.supervisor_escalate", Mutate),
        op(crate::ask_operator::KEEP_FOR_LATER, Mutate),
        op("ask.prompt_campaign", Mutate),
        op("ask.clear_answer", Mutate),
        op("ask.mark_consumed", Mutate),
        op("ask.mark_answer_delivered", Mutate),
        op("ask.clear_consumed", Mutate),
        op("ask.release_claim", Mutate),
        op("ask.mark_auto_proceeded", Mutate),
        op("ask.clear_auto_proceeded", Mutate),
        op("ask.reassign_owner", Mutate),
        op("ask.resolve_user_ask", Mutate),
        op("ask.resolve_user_ask_checked", Mutate),
        op("ask.update_user_ask", Mutate),
        op("ask.mark_canceled_for_task", Mutate),
        op("ask.mark_canceled_by_request_id", Mutate),
        op("ask.mark_renudged", Mutate),
    ]
}
