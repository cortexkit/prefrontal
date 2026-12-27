use super::{mutate, query, Row};
use prefrontal_base::work_output_render::{OP_RENDER_PROMPT, OP_RENDER_WAIT};

pub(super) const ASK_GET_ACTIVE_FOR_TASK: Row = private(query("ask.get_active_for_task"));
pub(super) const ASK_PROMPT_CAMPAIGN: Row = private(mutate("ask.prompt_campaign"));
pub(super) const GATHER_CANCEL: Row = private(mutate(crate::OP_GATHER_CANCEL));
pub(super) const GATHER_WAIT_STATUS: Row = private(query(crate::OP_GATHER_WAIT_STATUS));
pub(super) const WORK_CAMPAIGN_VIEW: Row = private(query("work.campaign_view"));
pub(super) const WORK_CANCEL_CAMPAIGN_ITEM: Row = private(mutate("work.cancel_campaign_item"));
pub(super) const WORK_GET: Row = private(query("work.get"));
pub(super) const WORK_REARM_SLICE: Row = private(mutate("work.rearm_slice"));
pub(super) const WORK_RENDER_PROMPT: Row = private(query(OP_RENDER_PROMPT));
pub(super) const WORK_RENDER_WAIT: Row = private(query(OP_RENDER_WAIT));
pub(super) const WORK_SET_STATUS: Row = private(mutate("work.set_status"));
pub(super) const WORK_STAMP_MERGED: Row = private(mutate("work.stamp_merged"));
pub(super) const PEER_LIST_PEERS: Row = private(query("peer.list_peers"));
pub(super) const PEER_LIST_INBOX: Row = private(query("peer.list_inbox"));
pub(super) const PEER_COUNT_INBOX: Row = private(query("peer.count_inbox"));
pub(super) const PEER_GET_INBOX_MESSAGE: Row = private(query("peer.get_inbox_message"));
pub(super) const PEER_MARK_READ: Row = private(mutate("peer.mark_read"));
pub(super) const PEER_DISCARD_MESSAGE: Row = private(mutate("peer.discard_message"));
pub(super) const PEER_RENDER: Row = private(query(prefrontal_base::peer_render::OP_RENDER));
pub(super) const ASK_APPEND_CONTEXT: Row = private(mutate("ask.append_context"));
pub(super) const ASK_UPDATE_USER_ASK: Row = private(mutate("ask.update_user_ask"));
pub(super) const ASK_SUPERVISOR_ANSWER: Row = private(mutate("ask.supervisor_answer"));
pub(super) const ASK_SUPERVISOR_ESCALATE: Row = private(mutate("ask.supervisor_escalate"));
pub(super) const ASK_RENDER: Row = private(query(prefrontal_base::ask_render::OP_RENDER));

const fn private(row: Row) -> Row {
    Row {
        published: false,
        ..row
    }
}
