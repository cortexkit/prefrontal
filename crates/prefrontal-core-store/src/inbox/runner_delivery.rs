//! Runner timing shared by claim admission and construction of `session.send`
//! requests, so admission and the runner's delivery order use the same groups.

use cortexkit_role_agent_inbox::post::Attention;
use serde_json::Value;

use super::InboxItem;

/// The longest a low-urgency peer message waits for its target to be idle.
pub const MAX_LOW_DEFER_MS: i64 = 3_600_000;

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum Group {
    Quiet,
    ToolResult,
    NextStep,
}

impl Group {
    pub fn marker(self) -> &'static str {
        match self {
            Self::Quiet => "q",
            Self::ToolResult => "r",
            Self::NextStep => "h",
        }
    }
}

/// These families carry the person's words and must not share a runner send
/// with other items. An opted-in runner can then retain each notice whole.
pub fn carries_person_words(family: &str) -> bool {
    matches!(
        family,
        "user_answer"
            | "user_clarification"
            | "review"
            | "user_message"
            | super::voice_call::FAMILY
    )
}

/// Urgent worker notices retain their tool-result wire mode, but must not wait
/// for the ordinary idle-start window.
pub fn urgent_worker_notice(family: &str, source: &Value) -> bool {
    family == "worker_notice" && source["delivered_severity"] == "urgent"
}

/// A feed wake can start runner delivery for these items without a boundary.
/// Attention only changes the ordinary room-post mode, never next-step eligibility.
pub fn wakes_next_step(family: &str, source: &Value) -> bool {
    urgent_worker_notice(family, source)
        || group(family, source, Attention::Wake) == Some(Group::NextStep)
}

/// When a peer message was sent. Messages stored before the source recorded it
/// count from their inbox item.
pub fn peer_sent_at(item: &InboxItem) -> i64 {
    item.source["sent_at_ms"]
        .as_i64()
        .unwrap_or(item.created_at_ms)
}

pub fn low_wait_is_over(sent_at_ms: i64, now_ms: i64) -> bool {
    now_ms.saturating_sub(sent_at_ms) >= MAX_LOW_DEFER_MS
}

/// The group an item is delivered in when an attempt claims it at
/// `claimed_at_ms`. A turn can last for hours, so a low-urgency message that has
/// waited its hour goes with the next tool result, like a medium one. Admission
/// and the send both ask with the attempt's claim time, so they agree and a
/// repeated send keeps its place.
pub fn claimed_group(item: &InboxItem, claimed_at_ms: i64) -> Option<Group> {
    let group = group(&item.family, &item.source, item.notice.attention);
    if item.family == "peer_message"
        && group == Some(Group::Quiet)
        && low_wait_is_over(peer_sent_at(item), claimed_at_ms)
    {
        return Some(Group::ToolResult);
    }
    group
}

/// Classify item-producing families using their own source fields. A peer
/// message's age also counts, see [`claimed_group`]. Unknown module families keep the runner's ordinary queue behavior.
pub fn group(family: &str, source: &Value, attention: Attention) -> Option<Group> {
    Some(match family {
        // Blocking tool-permission head asks use ask_wake too. A worker's
        // sandbox-escape request holds its command the same way.
        "ask_wake"
        | "parent_question_reminder"
        | crate::worker_escape::INBOX_FAMILY
        | crate::restored::INBOX_FAMILY => Group::NextStep,
        // The person's own words (an answer, a clarification, review notes, a
        // message, what they said in a call) reach the receiving head at its next step. A runner that can
        // hand back a running tool call is asked to, as for the person's typed
        // chat, so a long command never holds what the person just wrote.
        family if carries_person_words(family) => Group::NextStep,
        "peer_message" => match source["urgency"].as_str().unwrap_or("medium") {
            "high" => Group::NextStep,
            "low" => Group::Quiet,
            _ => Group::ToolResult,
        },
        "room_post"
            if source["room_fold"]["urgent"] == true
                || source["room_fold"]["urgent_user_mention_seq"]
                    .as_i64()
                    .is_some_and(|seq| seq > 0) =>
        {
            Group::NextStep
        }
        // The room producer's wake decision incorporates addressing, mentions,
        // replies and cadence. Non-waking posts stay quiet.
        "room_post" if attention != Attention::Wake => Group::Quiet,
        crate::room_board_proposals::FAMILY | crate::replaced_computer::SUMMARY_FAMILY => {
            Group::Quiet
        }
        "room_post"
        | super::chat::FAMILY
        | "room_lifecycle"
        | "worker_queue"
        | "worker_scope_stop"
        | crate::worker_pause::operator_notice::FAMILY
        | "worker_completion"
        | "consult_completion"
        | "campaign_notice"
        | "sidekick_answer"
        | crate::awaited_work::delivery::AWAITED_WORK_RESULT
        | crate::store_set_back::INBOX_FAMILY
        | "ask_auto_resolved"
        | crate::ASK_KEPT_FOR_LATER_FAMILY
        | crate::ASK_OPENED_AGAIN_FAMILY
        | "stale_user_ask"
        | "parent_answer_to_worker"
        | "runner_head_refresh"
        | super::HEAD_TEAM_TRANSFER
        | "flow_digest"
        | crate::mail_notice::FAMILY
        | "flow_owner_notice"
        | "flow_template_expiry"
        | "external_event"
        | "schedule"
        | "owned_execution_stall"
        | crate::sidekick_progress::SPEND_PAUSE_INBOX_FAMILY
        | "follow_up_preflight_failure"
        | "worker_stall_notice"
        | "worker_notice"
        | "revival_notice"
        | "launch_refusal_notice"
        | "broca_worker_notice"
        | "worker_finalize_nudge"
        | "undelivered_notice_followup"
        | "board_correction_nudge"
        | "reasoning_stop_nudge"
        | "worktree_retention_notice"
        | "worktree_include_copy_notice"
        | crate::spend_limit_notices::INBOX_FAMILY
        | crate::unshipped_work_notices::INBOX_FAMILY
        | "spec_caller_notice" => Group::ToolResult,
        _ => return None,
    })
}
