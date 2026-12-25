use super::{op, ManagementOperation, ManagementOperationKind};

pub fn operations() -> Vec<ManagementOperation> {
    use ManagementOperationKind::{Mutate, Query};
    vec![
        op("ask.record", Mutate),
        op("ask.get", Query),
        op("ask.attachment_content", Query),
        op("ask.request_clarification", Mutate),
        op("ask.list_pending_for_user", Query),
        op("ask.persist_answer", Mutate),
        op(crate::ask_operator::KEEP_FOR_LATER, Mutate),
        op("ask.resolve_user_ask", Mutate),
        op("ask.resolve_user_ask_checked", Mutate),
    ]
}
