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

const fn private(row: Row) -> Row {
    Row {
        published: false,
        ..row
    }
}
