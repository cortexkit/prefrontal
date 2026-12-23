//! Peer readiness is a quiet-period predicate, not a delay on the item.
//! The item keeps the accepted message facts and renders for the claimed mode.
use super::{
    render::RenderMode,
    scheduler::{FamilyReadiness, Readiness},
};
use crate::session_activity::{SessionActivity, SessionActivityTracker};

/// Room notices for registered agents use the same queue as peer_send. If the
/// recipient is not registered, queue the notice by session without an agent id.
pub fn enqueue_room_notice(
    store: &AlfonsoCoreStore,
    input: &prefrontal_core::peer_messages::types::EnqueueMessageInput,
    caller: &prefrontal_core::rooms::RoomIdentity,
) -> Result<(), String> {
    let harness = input.to_harness.as_deref().unwrap_or("opencode");
    let recipient = store
        .find_live_agent_id_by_residence_session(harness, &input.to_session_id)
        .map_err(|e| e.to_string())?;
    let Some(recipient) = recipient else {
        return store
            .enqueue_message_from_stamped_session(input, None)
            .map(|_| ())
            .map_err(|e| e.to_string());
    };
    enqueue_room_notice_for_agent(store, input, caller, &recipient, Some(&input.to_session_id))
}

pub(crate) fn enqueue_room_notice_for_agent(
    store: &AlfonsoCoreStore,
    input: &prefrontal_core::peer_messages::types::EnqueueMessageInput,
    caller: &prefrontal_core::rooms::RoomIdentity,
    recipient: &str,
    recipient_session: Option<&str>,
) -> Result<(), String> {
    let sender = store
        .find_live_agent_id_by_residence_session(&caller.harness, &caller.session_id)
        .map_err(|e| e.to_string())?;
    let id = input
        .send_id
        .as_deref()
        .ok_or("room notice lacks its event-scoped key")?;
    let urgency = match input.urgency {
        Some(prefrontal_core::peer_messages::types::PeerMessageUrgency::Low) => "low",
        Some(prefrontal_core::peer_messages::types::PeerMessageUrgency::High) => "high",
        _ => "normal",
    };
    crate::agent_registry_ops::queue_peer_delivery_with_session(
        store,
        recipient,
        id,
        Some(id),
        None,
        input.one_way,
        &input.from_name,
        sender.as_deref(),
        Some(caller),
        &input.body,
        urgency,
        recipient_session,
    )
    .map(|_| ())
    .map_err(|e| e.message)
}
use prefrontal_core_store::{inbox::InboxItem, AlfonsoCoreStore};
use serde_json::{Map, Value};
use std::sync::Arc;

pub const LOW_URGENCY_QUIET_MS: i64 = 60_000;
pub const MAX_LOW_DEFER_MS: i64 = 3_600_000;

pub fn peer_ready(urgency: &str, sent: i64, quiet_since: Option<i64>, now: i64) -> bool {
    urgency != "low"
        || now.saturating_sub(sent) >= MAX_LOW_DEFER_MS
        || quiet_since.is_some_and(|since| now.saturating_sub(since) >= LOW_URGENCY_QUIET_MS)
}

pub struct PeerReadiness {
    store: Arc<AlfonsoCoreStore>,
    activity: Arc<SessionActivityTracker>,
    other: super::family_b::PauseAwareReadiness,
}
impl PeerReadiness {
    pub fn new(store: Arc<AlfonsoCoreStore>, activity: Arc<SessionActivityTracker>) -> Self {
        Self {
            other: super::family_b::PauseAwareReadiness::new(Arc::clone(&store)),
            store,
            activity,
        }
    }
}
impl FamilyReadiness for PeerReadiness {
    fn readiness(&self, item: &InboxItem, now: i64) -> Readiness {
        let other = self.other.readiness(item, now);
        if other.is_not_ready() || item.family != "peer_message" {
            return other;
        }
        if let prefrontal_core_store::inbox::InboxTarget::Head(agent) = &item.target {
            if self
                .store
                .inbox_readiness_agent(agent)
                .ok()
                .flatten()
                .is_none()
            {
                return Readiness::NotReady;
            }
        }
        let quiet_since = self
            .store
            .inbox_target_residence(&item.target)
            .ok()
            .flatten()
            .and_then(|r| r.address["session"].as_str().map(str::to_owned))
            .and_then(|session| self.activity.get(&session))
            .and_then(|(activity, since)| (activity == SessionActivity::Idle).then_some(since));
        if peer_ready(
            item.source["urgency"].as_str().unwrap_or("medium"),
            item.source["sent_at_ms"]
                .as_i64()
                .unwrap_or(item.created_at_ms),
            quiet_since,
            now,
        ) {
            Readiness::Ready
        } else {
            let sent = item.source["sent_at_ms"]
                .as_i64()
                .unwrap_or(item.created_at_ms);
            let at = quiet_since
                .map(|since| since.saturating_add(LOW_URGENCY_QUIET_MS))
                .into_iter()
                .chain(Some(sent.saturating_add(MAX_LOW_DEFER_MS)))
                .min()
                .unwrap();
            Readiness::NotReadyUntil(at)
        }
    }
}

pub(super) fn message_text(message: &Value, mode: RenderMode) -> (String, bool) {
    let body = message["body"].as_str().unwrap_or("");
    if mode == RenderMode::Busy && message["urgency"] != "high" {
        let collapsed = body.split_whitespace().collect::<Vec<_>>().join(" ");
        let mut chars = collapsed.chars();
        let mut text = chars.by_ref().take(160).collect::<String>();
        let cut = chars.next().is_some() || message["truncated"] == true;
        if cut {
            text.push('…');
        }
        (text, cut)
    } else {
        let mut end = body.len().min(4096);
        while !body.is_char_boundary(end) {
            end -= 1;
        }
        let mut text = body[..end]
            .replace("\r\n", "\n")
            .replace('\r', "\n")
            .replace('\n', "\n  ");
        let cut = end < body.len() || message["truncated"] == true;
        if cut {
            text.push_str(&format!(
                "… ({} more bytes; read the full text)",
                message["body_bytes"]
                    .as_u64()
                    .unwrap_or(body.len() as u64)
                    .saturating_sub(end as u64)
            ));
        }
        (text, cut)
    }
}

pub fn render(
    id: &str,
    slots: &Map<String, Value>,
    mode: RenderMode,
    served: &dyn Fn(&str) -> bool,
) -> Option<String> {
    use crate::fetch_plan::head_text_tools::HeadText;
    if !prefrontal_core_store::inbox::PEER_TEMPLATES.contains(&id) {
        return None;
    }
    let mut out = String::from("## Peer messages\n");
    let mut reads = Vec::new();
    let mut reply = false;
    let mut busy_preview = false;
    for message in slots
        .get("messages")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        if let Some(attribution) = message.get("attribution").and_then(Value::as_str) {
            out.push_str(attribution);
            out.push('\n');
        }
        let sender = message["sender"].as_str().unwrap_or("external sender");
        let pmid = message["pmid"].as_str().unwrap_or("");
        let high = message["urgency"] == "high";
        let busy = mode == RenderMode::Busy && !high;
        let one_way = message["one_way"] == true;
        reply |= !one_way;
        let (text, cut) = message_text(message, mode);
        if let Some(sent) = message["sent_utc"].as_str() {
            out.push_str(&format!("Sent {sent} · "));
        }
        out.push_str(&format!(
            "{sender} ({pmid}{}{}): {text}\n",
            if high { ", urgent" } else { "" },
            if one_way { ", one-way" } else { "" }
        ));
        if cut {
            reads.push(format!("peer_inbox(action=\"read\", pmid={pmid})"));
            busy_preview |= busy;
        }
    }
    if let Some(links) = slots
        .get("inbox_links")
        .and_then(Value::as_str)
        .filter(|links| !links.is_empty())
    {
        out.push_str(links.trim_start_matches('\n'));
        out.push('\n');
    }
    if busy_preview {
        out.push_str(&HeadText::PeerRead.when_available(served, || {
            format!(
                "Read these at a stopping point: Full text: {}.",
                reads.join("; ")
            )
        }));
        if reply {
            out.push(' ');
        }
    }
    if reply {
        out.push_str(&HeadText::PeerReply.when_available(served, || {
            "Reply: peer_send(reply_to_pmid=<id>, message=\"…\").".into()
        }));
    }
    if !busy_preview && !reads.is_empty() {
        if reply {
            out.push(' ');
        }
        out.push_str(
            &HeadText::PeerRead
                .when_available(served, || format!("Full text: {}.", reads.join("; "))),
        );
    }
    out.push('\n');
    Some(out)
}
