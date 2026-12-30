//! Rendering of claimed inbox items into delivery bytes.
//!
//! A delivery groups notices by family inside one envelope. User answers and
//! clarifications retain their exact standalone bytes because Magic Context's
//! history compaction recognizes their headers.
//! Every sender-supplied
//! string that reaches the bytes goes through the inbox crate's `neutralize`
//! and reserves core's verification tags. Rendering reads only the claimed rows and
//! the fold snapshot, which the store keeps immutable while they are in flight.

use cortexkit_role_agent_inbox::post::{Attention, Content, Link};
use cortexkit_role_agent_inbox::{neutralize as neutralize_inbox, ENVELOPE_TAG};
use prefrontal_core_store::inbox::{
    voice_call, FoldPost, FoldSnapshot, InboxItem, InboxTarget, UnnamedUnconfirmed,
};
use serde_json::{Map, Value};
use std::collections::HashMap;

/// Verification frames are appended only after sender text has been neutralized.
pub fn neutralize(text: &str) -> String {
    prefrontal_core::attestation::neutralize_verification_tags(&neutralize_inbox(text))
}

/// Batching bound for one delivery. An anchor whose rendering alone exceeds
/// it is still sent, alone and untruncated.
pub const BATCH_BOUND_BYTES: usize = 16 * 1024;
/// Upper bound on the rendered unconfirmed-notice line, envelope included.
pub const NOTICE_LINE_MAX_BYTES: usize = 1024;
/// How many unconfirmed items the notice line names before "and N more".
pub const NOTICE_LINE_MAX_NAMES: usize = 8;
/// Placed between consecutive wrapped items; it counts toward the bound.
pub const ITEM_SEPARATOR: &str = "\n\n";

/// Template rendition chosen by the attempt's delivery mode: a steer into a
/// running turn renders `Busy`, an idle start or release renders `Idle`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RenderMode {
    Busy,
    Idle,
}

impl RenderMode {
    pub fn for_delivery_mode(delivery_mode: &str) -> Self {
        match delivery_mode {
            "steer" | "steer_idle_start" => Self::Busy,
            _ => Self::Idle,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RenderError {
    /// The item names a template core's render catalog does not have.
    UnknownTemplate(String),
    /// A link URL that is not `http` or `https`.
    LinkScheme { label: String },
    /// A room-fold item claimed without its snapshot of posts.
    MissingFoldSnapshot,
    /// Retention removed a delivered held result; it cannot be composed again.
    ResultNoLongerHeld,
}

/// Core's template catalog. Families register their templates here when they
/// move to the inbox; until then the catalog is empty and a template item
/// fails to render, which retires only that item as `undeliverable`.
pub trait TemplateCatalog: Send + Sync {
    /// Core-authored text for template `id`. Every string in `slots` has
    /// already been neutralized, because slot values are sender-supplied.
    fn render(&self, id: &str, slots: &Map<String, Value>, mode: RenderMode) -> Option<String>;

    fn render_for_delivery(
        &self,
        id: &str,
        slots: &Map<String, Value>,
        mode: RenderMode,
        _served: &dyn Fn(&str) -> bool,
    ) -> Option<String> {
        self.render(id, slots, mode)
    }
}

/// The catalog before any family has registered a template.
#[derive(Clone, Copy, Debug, Default)]
pub struct EmptyTemplateCatalog;

impl TemplateCatalog for EmptyTemplateCatalog {
    fn render(&self, _: &str, _: &Map<String, Value>, _: RenderMode) -> Option<String> {
        None
    }
}

fn neutralize_value(value: &Value) -> Value {
    match value {
        Value::String(text) => Value::String(neutralize(text)),
        Value::Array(values) => Value::Array(values.iter().map(neutralize_value).collect()),
        Value::Object(map) => Value::Object(neutralize_map(map)),
        other => other.clone(),
    }
}

fn neutralize_map(map: &Map<String, Value>) -> Map<String, Value> {
    map.iter()
        .map(|(key, value)| (neutralize(key), neutralize_value(value)))
        .collect()
}

fn envelope(inner: &str) -> String {
    format!("<{ENVELOPE_TAG}>\n{inner}\n</{ENVELOPE_TAG}>")
}

fn attention_word(attention: Attention) -> &'static str {
    match attention {
        Attention::Wake => "wake",
        Attention::Ride => "ride",
        Attention::Silent => "silent",
    }
}

/// The families whose attribution line keeps the full `via {source} ({family})`
/// form even though their source equals their family. Magic Context's historian
/// matches those exact headers to keep the user's answers and clarifications in
/// compacted history (pinned in test-vectors/ask-answer-notice-v1); any byte
/// change to these notices needs Magic Context's matchers changed first.
const FULL_ATTRIBUTION_FAMILIES: [&str; 2] = ["user_answer", "user_clarification"];

/// Whether `item` carries the user's own answer or clarification. The Fonso that a head
/// reports to can answer its question too; that notice has the same family, but its
/// principal is that Fonso, and it reads like any other notice.
fn is_user_reply(item: &InboxItem) -> bool {
    item.principal == "user" && FULL_ATTRIBUTION_FAMILIES.contains(&item.family.as_str())
}

/// Attribution comes from the attested columns the store recorded at insert,
/// never from the notice content. A producer that delegates to no named source
/// records its family as the delegated source, so the family is named once,
/// except for the user's answers and clarifications (see
/// `FULL_ATTRIBUTION_FAMILIES`).
fn attribution(item: &InboxItem) -> String {
    let attention = attention_word(item.notice.attention);
    let principal = neutralize(&item.principal);
    let family = neutralize(&item.family);
    if item.delegated_source == item.family && !is_user_reply(item) {
        format!("Inbox {attention} notice from {principal} ({family})")
    } else {
        let source = neutralize(&item.delegated_source);
        format!("Inbox {attention} notice from {principal} via {source} ({family})")
    }
}

fn link_url(link: &Link) -> Result<&str, RenderError> {
    let lower = link.url.to_ascii_lowercase();
    let rest = lower
        .strip_prefix("https://")
        .or_else(|| lower.strip_prefix("http://"));
    match rest {
        Some(rest) if !rest.is_empty() && !link.url.chars().any(char::is_whitespace) => {
            Ok(&link.url)
        }
        _ => Err(RenderError::LinkScheme {
            label: link.label.clone(),
        }),
    }
}

/// A fold post's text: its `text` member when it has one, else compact JSON.
fn post_text(body: &Value) -> String {
    match body {
        Value::String(text) => text.clone(),
        Value::Object(map) => match map.get("text") {
            Some(Value::String(text)) => text.clone(),
            _ => body.to_string(),
        },
        other => other.to_string(),
    }
}

fn render_fold_post(post: &FoldPost) -> String {
    let text = post_text(&post.body);
    let verified =
        prefrontal_core::attestation::render_stored_words(post.body.get("verifiedWords"));
    let Some(author) = post
        .author_name
        .as_ref()
        .or(post.author_session_id.as_ref())
    else {
        return format!("\n- {}{}", neutralize(&text), verified);
    };
    let reply = post.body["replyToSeq"]
        .as_i64()
        .map(|seq| format!(" reply to #{seq}"))
        .unwrap_or_default();
    // Indent continuation lines under the author instead of letting multiline
    // post bodies look like separate notices. Keep the full claimed text.
    format!(
        "\n  [#{}{reply}] {}{}: {}{}",
        post.seq,
        neutralize(author),
        if post.addressed { ", to you" } else { "" },
        neutralize(&text).replace('\n', "\n    "),
        verified,
    )
}

pub fn render_body(
    item: &InboxItem,
    fold: Option<&FoldSnapshot>,
    mode: RenderMode,
    templates: &dyn TemplateCatalog,
) -> Result<String, RenderError> {
    render_body_with_tools(item, fold, mode, templates, &|_| true)
}

fn delivery_slots(item: &InboxItem, slots: &Map<String, Value>) -> Map<String, Value> {
    let mut slots = neutralize_map(slots);
    if item.family == "peer_message" {
        // A runner can deliver a queued message after its correction. Attach the
        // original time before grouping, never the wake or retry time. A legacy
        // batch has only one admission time, not a send time for each message.
        if let Some(messages) = slots.get_mut("messages").and_then(Value::as_array_mut) {
            if let ([Value::Object(message)], Some(sent)) = (
                messages.as_mut_slice(),
                item.source["sent_at_ms"]
                    .as_i64()
                    .and_then(chrono::DateTime::from_timestamp_millis),
            ) {
                message.insert(
                    "sent_utc".into(),
                    Value::String(sent.to_rfc3339_opts(chrono::SecondsFormat::Millis, true)),
                );
            }
        }
    }
    slots
}

fn render_body_with_tools(
    item: &InboxItem,
    fold: Option<&FoldSnapshot>,
    mode: RenderMode,
    templates: &dyn TemplateCatalog,
    served: &dyn Fn(&str) -> bool,
) -> Result<String, RenderError> {
    if item.body_cleared {
        return Err(RenderError::ResultNoLongerHeld);
    }
    if item.principal == "core"
        && item.family == prefrontal_core_store::room_board_proposals::FAMILY
    {
        if let Some(text) = item.source["full_text"].as_str() {
            // The inbox entry is bounded, but the delivered notice lists every matched board item.
            return Ok(neutralize(text));
        }
    }
    if item.family == prefrontal_core_store::fed_handoff::INBOX_FAMILY {
        if let Content::Text(content) = &item.notice.content {
            let sender = item
                .notice
                .data
                .as_ref()
                .and_then(|data| data.get("sender"));
            let mut text =
                String::from("Forwarded from another computer, where this was queued for you.\n");
            if let Some(name) = sender.and_then(|sender| sender["name"].as_str()) {
                text.push_str(&neutralize(name));
                text.push('\n');
            }
            text.push_str(&neutralize(&content.text));
            return Ok(text);
        }
    }
    let mut body = match &item.notice.content {
        Content::Text(content) => {
            neutralize(&super::head_text::notice_body(item, &content.text, served))
        }
        Content::Template(content) => {
            let slots = delivery_slots(item, &content.template.slots);
            let text = templates
                .render_for_delivery(&content.template.id, &slots, mode, served)
                .ok_or_else(|| RenderError::UnknownTemplate(content.template.id.clone()))?;
            neutralize(&text)
        }
    };
    // Lifecycle notices share the fold identity for currentness, but contain
    // stored notice text and intentionally reserve no snapshot of posts.
    if item.family != "room_lifecycle" && item.source.get("room_fold").is_some() {
        let fold = fold.ok_or(RenderError::MissingFoldSnapshot)?;
        body.push('\n');
        if let Some(title) = &fold.room_title {
            body.push_str(&format!(
                "#{} ({})",
                neutralize(title),
                neutralize(&fold.fold.room_id),
            ));
        } else {
            body.push_str(&neutralize(&fold.fold.room_id));
        }
        for post in &fold.posts {
            body.push_str(&render_fold_post(post));
        }
        // A large room backlog is delivered once, as its newest posts plus this
        // pointer to the older range, which the reader can page with room_wait
        // instead of receiving every older post in its own delivery.
        // `since_seq` is inclusive: the page starts at that post. The wording
        // matches the room renderer's own "not shown" line, which agents
        // already know; the range holds no exact count, since counting it
        // would cost as much as the backlog.
        if fold.omitted_from_seq > 0 {
            let room_id = neutralize(&fold.fold.room_id);
            let (first, last) = (fold.omitted_from_seq, fold.omitted_through_seq);
            let hint = crate::fetch_plan::head_text_tools::HeadText::RoomBacklog.when_available(served, || format!(
                "Older unread posts (seq {first}-{last}) not shown; room_wait(room_id=\"{room_id}\", since_seq={first}) pages them."
            ));
            body.push('\n');
            body.push_str(&hint);
            if !fold.omitted_to_everyone.is_empty() {
                body.push_str(" Among them, to @all:");
                for post in &fold.omitted_to_everyone {
                    body.push_str(&render_fold_post(post));
                }
            }
        }
    }
    body.push_str(&render_links(
        item.notice.links.as_deref().unwrap_or_default(),
    )?);
    for line in super::photos::lines(item) {
        body.push('\n');
        body.push_str(&line);
    }
    Ok(body)
}

fn render_links(links: &[Link]) -> Result<String, RenderError> {
    let mut body = String::new();
    if !links.is_empty() {
        body.push_str("\nLinks:");
        for link in links {
            let url = link_url(link)?;
            body.push_str("\n- ");
            body.push_str(&neutralize(&link.label));
            body.push_str(": ");
            body.push_str(&neutralize(url));
        }
    }
    Ok(body)
}

/// Render one item for an inbox read. A user's own message is neutralized and
/// wrapped here; only its delivery as a user turn is verbatim and unwrapped.
pub fn render_item(
    item: &InboxItem,
    fold: Option<&FoldSnapshot>,
    mode: RenderMode,
    templates: &dyn TemplateCatalog,
) -> Result<String, RenderError> {
    if is_user_turn(item) {
        return Ok(envelope(&format!(
            "{}\n{}",
            attribution(item),
            render_body(item, fold, mode, templates)?
        )));
    }
    let prepared = PreparedItem::prepare(item, fold, mode, templates, None)?;
    Ok(
        String::from_utf8(assemble_delivery(&[&prepared], mode, templates, None, None))
            .expect("rendered inbox text is UTF-8"),
    )
}

/// An immutable claimed item prepared before delivery membership is finalized.
/// Retaining the slots lets a peer group use the same template once for all of
/// its messages, even if the store removes a member before the bytes commit.
pub struct PreparedItem {
    item: InboxItem,
    pub(super) body: String,
    pub(super) peer_template: Option<(String, Map<String, Value>)>,
    sender_name: Option<String>,
    carried_agent: Option<String>,
    verified_blocks: String,
    head_tools: Option<std::collections::BTreeSet<String>>,
}

impl PreparedItem {
    pub(super) fn attach_peer_attestations(
        &mut self,
        store: &prefrontal_core_store::AlfonsoCoreStore,
    ) -> Result<(), prefrontal_core_store::CoreStoreError> {
        self.verified_blocks.clear();
        if self.item.family == "peer_message" {
            for id in self.item.source["message_ids"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
            {
                let words = store.peer_verified_words(id)?;
                self.verified_blocks.push_str(
                    &prefrontal_core::attestation::render_peer_attestation(id, &words),
                );
            }
        }
        Ok(())
    }

    pub fn body_len(&self) -> usize {
        self.body.len() + self.verified_blocks.len()
    }

    pub fn prepare(
        item: &InboxItem,
        fold: Option<&FoldSnapshot>,
        mode: RenderMode,
        templates: &dyn TemplateCatalog,
        sender_name: Option<String>,
    ) -> Result<Self, RenderError> {
        Self::prepare_with_tools(item, fold, mode, templates, sender_name, None)
    }

    fn prepare_with_tools(
        item: &InboxItem,
        fold: Option<&FoldSnapshot>,
        mode: RenderMode,
        templates: &dyn TemplateCatalog,
        sender_name: Option<String>,
        head_tools: Option<std::collections::BTreeSet<String>>,
    ) -> Result<Self, RenderError> {
        let body = if is_user_turn(item) {
            render_user_turn(item)
        } else {
            render_body_with_tools(item, fold, mode, templates, &|tool| {
                head_tools.as_ref().is_none_or(|names| names.contains(tool))
            })?
        };
        let peer_template = match &item.notice.content {
            Content::Template(content)
                if item.family == "peer_message"
                    && prefrontal_core_store::inbox::PEER_TEMPLATES
                        .contains(&content.template.id.as_str()) =>
            {
                Some((
                    content.template.id.clone(),
                    delivery_slots(item, &content.template.slots),
                ))
            }
            _ => None,
        };
        Ok(Self {
            item: item.clone(),
            body,
            peer_template,
            sender_name,
            carried_agent: None,
            verified_blocks: String::new(),
            head_tools,
        })
    }
}

pub fn prepare_items(
    store: &prefrontal_core_store::AlfonsoCoreStore,
    items: &[InboxItem],
    folds: &[FoldSnapshot],
    mode: RenderMode,
    templates: &dyn TemplateCatalog,
) -> Result<
    HashMap<String, Option<PreparedItem>>,
    prefrontal_core_store::agent_registry::AgentRegistryError,
> {
    items
        .iter()
        .map(|item| {
            let sender = store.get_agent_row(&item.principal)?;
            let fold = folds.iter().find(|fold| fold.item_id == item.item_id);
            let head_tools = match &item.target {
                prefrontal_core_store::inbox::InboxTarget::Head(agent) => crate::fetch_plan::head_text_tools::accepted_tools(store, agent)
                    .unwrap_or_else(|error| {
                        tracing::warn!(agent, %error, "could not read head tools for an inbox notice");
                        Some(Default::default())
                    }),
                _ => None,
            };
            let mut prepared = PreparedItem::prepare_with_tools(
                item,
                fold,
                mode,
                templates,
                sender.as_ref().map(|agent| agent.name.clone()),
                head_tools,
            );
            if let Ok(prepared) = &mut prepared {
                prepared.attach_peer_attestations(store).map_err(|error| {
                    prefrontal_core_store::agent_registry::AgentRegistryError::Storage(
                        error.to_string(),
                    )
                })?;
                prepared.carried_agent = if item.family == "peer_message"
                    && item.source["message_ids"]
                        .as_array()
                        .is_some_and(|ids| ids.len() == 1)
                {
                    sender.map(|agent| agent.agent_id)
                } else if item.family == prefrontal_core_store::inbox::ROOM_POST {
                    if let Some(fold) = fold.filter(|fold| fold.posts.len() == 1) {
                        store
                            .inbox_room_post_author(&fold.fold.room_id, fold.posts[0].seq)
                            .map_err(|error| {
                                prefrontal_core_store::agent_registry::AgentRegistryError::Storage(
                                    error.to_string(),
                                )
                            })?
                    } else {
                        None
                    }
                } else {
                    None
                };
                if !prepared.verified_blocks.is_empty()
                    || fold.is_some_and(|fold| {
                        fold.posts.iter().any(|post| {
                            !prefrontal_core::attestation::render_stored_words(
                                post.body.get("verifiedWords"),
                            )
                            .is_empty()
                        })
                    })
                {
                    prepared.carried_agent = None;
                }
            }
            if let Err(error) = &prepared {
                tracing::error!(item_id = %item.item_id, ?error, "inbox item failed to render");
            }
            Ok((item.item_id.clone(), prepared.ok()))
        })
        .collect()
}

/// Mark the delivery built from `parts`, the items this send carries. A user's
/// own turn stays unmarked. A send of exactly one item carrying another agent's
/// words speaks for that agent. Anything else, including a send with a summary
/// line outside its items (`has_notice`), is left to be marked a notice. A single
/// inbox item can itself contain several peer messages or room posts.
pub fn mark_runner_delivery(request: &mut Value, parts: &[&PreparedItem], has_notice: bool) {
    if parts.iter().any(|part| is_user_turn(&part.item)) {
        request[crate::message_marks::USER_TURN] = Value::Bool(true);
    } else if !has_notice && parts.len() == 1 {
        if let Some(agent) = parts[0].carried_agent.as_deref() {
            crate::message_marks::agent_words(request, agent);
        }
    }
}

fn family_heading(family: &str) -> String {
    let heading = match family {
        "worker_queue" => "Queued workers",
        "worker_scope_stop" => "Worker command stops",
        "worker_completion" => "Worker completions",
        "consult_completion" => "Consult completions",
        "campaign_notice" => "Campaign notices",
        "sidekick_answer" => "Sidekick answers",
        "ask_auto_resolved" => "Questions closed automatically",
        prefrontal_core_store::ASK_KEPT_FOR_LATER_FAMILY => "Questions kept for later",
        prefrontal_core_store::ASK_OPENED_AGAIN_FAMILY => "Questions opened again",
        "ask_wake" => "Worker questions",
        // A sandbox-escape request is one of the head's workers asking it something.
        prefrontal_core_store::worker_escape::INBOX_FAMILY => "Worker questions",
        "parent_question_reminder" => "Worker question reminders",
        "parent_answer_to_worker" => "Answers from your lead",
        // The user's own answers stand alone, without a heading.
        "user_answer" => "Answers from the Fonso you report to",
        "review" => "Reviews",
        "peer_message" => "Peer messages",
        prefrontal_core_store::inbox::chat::FAMILY => "Chat messages",
        voice_call::FAMILY => voice_call::LABEL,
        "room_post" => "Room posts",
        "room_lifecycle" => "Room lifecycle",
        "runner_head_refresh" => "Plan updates",
        prefrontal_core_store::inbox::HEAD_TEAM_TRANSFER => "Reporting line",
        prefrontal_core_store::inbox::move_wait::FAMILY
        | prefrontal_core_store::inbox::safety_filter::FAMILY => "Your unfinished turn",
        "flow_digest" => "Flow digests",
        prefrontal_core_store::mail_notice::FAMILY => {
            prefrontal_core_store::mail_notice::NOTICE_LABEL
        }
        "flow_owner_notice" => "Automations",
        "module_notice" => "Module notices",
        "delegated_worker_control" => "Workers",
        "spend_limit_reached" => "Spending limits",
        "flow_template_expiry" => "Expired flow watches",
        "external_event" => "External events",
        "schedule" => "Scheduled notices",
        "follow_up_preflight_failure" => "Follow-up refusals",
        "worker_stall_notice" => "Worker stalls",
        "revival_notice" => "Worker revivals",
        "launch_refusal_notice" => "Launch refusals",
        "broca_worker_notice" => "Worker interruptions",
        "worker_finalize_nudge" => "Result reminders",
        "undelivered_notice_followup" => "Unconfirmed deliveries",
        "board_correction_nudge" => "Board reminders",
        "reasoning_stop_nudge" => "Continuation reminders",
        "worktree_retention_notice" => "Kept worktrees",
        "spec_caller_notice" => "Spec campaign notices",
        "wake_planner" => "Wake notices",
        prefrontal_core_store::unshipped_work_notices::INBOX_FAMILY => "Unreleased work",
        prefrontal_core_store::store_set_back::INBOX_FAMILY => "Results that may be missing",
        prefrontal_core_store::restored::INBOX_FAMILY => {
            prefrontal_core_store::restored::INBOX_TITLE
        }
        other => other,
    };
    format!("## {}", neutralize(heading))
}

pub(super) fn principal_label(principal: &str) -> &str {
    if principal == "core" {
        "prefrontal"
    } else {
        principal
    }
}

/// A flow's digest names the flow, not the service that runs it or the flow's id.
/// The quotes show where the flow's own words end.
pub(super) fn flow_label(item: &InboxItem) -> Option<String> {
    (item.family == "flow_digest").then(|| {
        let name = item.source["flow_name"].as_str().unwrap_or_else(|| {
            prefrontal_core_store::inbox::flow_name::from_id(&item.delegated_source)
        });
        format!("flow \"{}\"", neutralize(name).replace('"', "'"))
    })
}

fn short_attribution(prepared: &PreparedItem, dominant: Attention, peer: bool) -> Option<String> {
    let item = &prepared.item;
    if item.principal == "core" && item.delegated_source == item.family {
        return None;
    }
    // The heading says that these are the words of a call. The module that led
    // it only passes them on, so naming it as their sender would mislead.
    if item.family == voice_call::FAMILY {
        return None;
    }
    // Another module's notice names that module by its id, which is also its
    // delegated source; its `reserved:` principal label would only repeat it.
    let module = item.family == prefrontal_core_store::inbox::MODULE_NOTICE_FAMILY;
    let delegated = !module
        && item.delegated_source != item.family
        && !(peer && item.delegated_source == "peer");
    if peer && !delegated && item.notice.attention == dominant {
        return None;
    }
    let flow = flow_label(item);
    let sender = if let Some(flow) = &flow {
        flow.as_str()
    } else if module {
        item.delegated_source.as_str()
    } else {
        prepared
            .sender_name
            .as_deref()
            .unwrap_or_else(|| principal_label(&item.principal))
    };
    let mut line = format!("From {}", neutralize(sender));
    if delegated && flow.is_none() {
        line.push_str(&format!(" via {}", neutralize(&item.delegated_source)));
    }
    if item.notice.attention != dominant {
        line.push_str(&format!(", {}", attention_word(item.notice.attention)));
    }
    Some(line)
}

/// Compose the kept set using immutable bodies, the store's principal/source
/// columns and registry names. Group order follows first appearance; order
/// within each family follows delivery.
/// `prefix` is the release summary, without an envelope of its own.
pub fn assemble_delivery(
    items: &[&PreparedItem],
    mode: RenderMode,
    templates: &dyn TemplateCatalog,
    notice: Option<&str>,
    prefix: Option<&str>,
) -> Vec<u8> {
    assemble_delivery_with_summary(items, items, mode, templates, notice, prefix)
}

/// A release counts its summary-only members too, without rendering their
/// bodies or changing the classification recorded by the store.
pub fn assemble_delivery_with_summary(
    items: &[&PreparedItem],
    summary_items: &[&PreparedItem],
    mode: RenderMode,
    templates: &dyn TemplateCatalog,
    notice: Option<&str>,
    prefix: Option<&str>,
) -> Vec<u8> {
    if let Some(user) = items.iter().find(|item| is_user_turn(&item.item)) {
        return user.body.as_bytes().to_vec();
    }
    let mut groups: Vec<(&str, Vec<&PreparedItem>)> = Vec::new();
    let mut separate = Vec::new();
    let mut counts = [0usize; 3];
    for prepared in summary_items {
        if !is_user_reply(&prepared.item) {
            counts[match prepared.item.notice.attention {
                Attention::Wake => 0,
                Attention::Ride => 1,
                Attention::Silent => 2,
            }] += 1;
        }
    }
    for prepared in items {
        let item = &prepared.item;
        if is_user_reply(item) {
            separate.push(envelope(&format!(
                "{}\n{}",
                attribution(item),
                format!("{}{}", prepared.body, prepared.verified_blocks)
            )));
            continue;
        }
        match groups.iter_mut().find(|(family, _)| *family == item.family) {
            Some((_, members)) => members.push(prepared),
            None => groups.push((&item.family, vec![prepared])),
        }
    }
    let attentions = [Attention::Wake, Attention::Ride, Attention::Silent];
    let dominant = (0..3)
        .max_by_key(|index| (counts[*index], 3 - index))
        .unwrap();
    let total: usize = counts.iter().sum();
    let mut sections = Vec::new();
    if total > 0 {
        let breakdown = counts
            .iter()
            .zip(attentions)
            .filter(|(n, _)| **n > 0)
            .map(|(n, attention)| format!("{n} {}", attention_word(attention)))
            .collect::<Vec<_>>()
            .join(", ");
        sections.push(format!(
            "Inbox: {total} {} ({breakdown}).",
            if total == 1 { "notice" } else { "notices" }
        ));
    }
    sections.extend(prefix.map(str::to_owned));
    for (family, members) in groups {
        let mut entries = Vec::new();
        if family == "peer_message" && members.iter().all(|item| item.peer_template.is_some()) {
            let verified_blocks = members
                .iter()
                .map(|member| member.verified_blocks.as_str())
                .collect::<String>();
            let (id, mut slots) = members[0].peer_template.clone().unwrap();
            let mut messages = Vec::new();
            let links = members
                .iter()
                .flat_map(|member| member.item.notice.links.iter().flatten().cloned())
                .collect::<Vec<_>>();
            slots.insert(
                "inbox_links".into(),
                Value::String(render_links(&links).expect("prepared peer links")),
            );
            for member in &members {
                let item = &member.item;
                let (_, member_slots) = member.peer_template.as_ref().unwrap();
                for (index, message) in member_slots
                    .get("messages")
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                    .enumerate()
                {
                    let mut message = message.as_object().cloned().unwrap_or_default();
                    // A registered principal is named from the registry. An
                    // external sender has no registry row, so its message keeps
                    // the name it was recorded with; the raw principal is only
                    // the last fallback.
                    let recorded = message
                        .get("sender")
                        .and_then(Value::as_str)
                        .filter(|sender| !sender.is_empty())
                        .map(str::to_owned);
                    let sender = member
                        .sender_name
                        .clone()
                        .or(recorded)
                        .unwrap_or_else(|| principal_label(&item.principal).to_owned());
                    message.insert("sender".into(), Value::String(neutralize(&sender)));
                    // Normal peer producers record source `peer`. Name any
                    // other source, or non-dominant attention, on its item.
                    let context = if index == 0 {
                        short_attribution(member, attentions[dominant], true)
                    } else {
                        None
                    };
                    message.insert(
                        "attribution".into(),
                        context.map(Value::String).unwrap_or(Value::Null),
                    );
                    messages.push(Value::Object(message));
                }
            }
            slots.insert("messages".into(), Value::Array(messages));
            // Preparation already validated this catalog entry. No live store
            // reads are needed by the peer template when membership changes.
            entries.push(format!(
                "{}{}",
                neutralize(
                    &templates
                        .render_for_delivery(&id, &slots, mode, &|tool| members[0]
                            .head_tools
                            .as_ref()
                            .is_none_or(|names| names.contains(tool)))
                        .expect("prepared peer template"),
                )
                .trim_end_matches('\n')
                .to_owned(),
                verified_blocks
            ));
        } else {
            entries.push(family_heading(family));
            for member in members {
                if let Some(attribution) = short_attribution(member, attentions[dominant], false) {
                    entries.push(attribution);
                }
                let body = if family == "room_post" && member.item.source.get("room_fold").is_some()
                {
                    member
                        .body
                        .strip_prefix("Room posts\n")
                        .unwrap_or(&member.body)
                } else {
                    &member.body
                };
                entries.push(body.to_owned());
                if !member.verified_blocks.is_empty() {
                    entries.push(member.verified_blocks.clone());
                }
            }
        }
        sections.push(entries.join("\n"));
    }
    if let Some(notice) = notice {
        sections.push(envelope_body(notice).to_owned());
    }
    if !sections.is_empty() {
        separate.insert(0, envelope(&sections.join(ITEM_SEPARATOR)));
    }
    separate.join(ITEM_SEPARATOR).into_bytes()
}

/// Strip only an envelope owned by core, never a provider's content.
pub fn envelope_body(text: &str) -> &str {
    text.strip_prefix("<system-reminder>\n")
        .and_then(|text| text.strip_suffix("\n</system-reminder>"))
        .unwrap_or(text)
}

/// Whether an item is a user's own message (a phone or desktop send). It is
/// delivered verbatim and alone, as its own user turn.
pub fn is_user_turn(item: &InboxItem) -> bool {
    item.is_user_turn()
}

/// A user's own message as they wrote it: no envelope, no attribution line,
/// no rewriting. Attachments travel as file parts beside it.
pub fn render_user_turn(item: &InboxItem) -> String {
    match &item.notice.content {
        Content::Text(content) => content.text.clone(),
        Content::Template(content) => content
            .template
            .slots
            .get("text")
            .and_then(serde_json::Value::as_str)
            .unwrap_or_default()
            .to_owned(),
    }
}

/// The unconfirmed-notice line and the items it names. Only named items are
/// frozen by the bytes commit; the "and N more" remainder stays `unnamed`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NoticeLine {
    pub text: String,
    pub named: Vec<String>,
}

fn unconfirmed_name(item: &InboxItem) -> String {
    let at = chrono::DateTime::from_timestamp_millis(item.created_at_ms)
        .map(|time| time.format("%Y-%m-%dT%H:%M:%SZ").to_string())
        .unwrap_or_else(|| item.created_at_ms.to_string());
    format!(
        "{} at {at} ({})",
        neutralize(&item.delegated_source),
        item.item_id
    )
}

/// One line naming up to eight unconfirmed items, oldest first, within 1 KiB,
/// and how to read them by id. A worker has no inbox tool, so its line points
/// at its parent head.
pub fn notice_line(unnamed: &UnnamedUnconfirmed, target: &InboxTarget) -> Option<NoticeLine> {
    if unnamed.total == 0 {
        return None;
    }
    let pointer = match target {
        InboxTarget::Worker(_) => " Your parent head can read them.",
        InboxTarget::Head(_) => " Read one with inbox(action=\"read\", item_id=\"…\").",
    };
    let names = unnamed
        .items
        .iter()
        .take(NOTICE_LINE_MAX_NAMES)
        .map(|item| (item.item_id.clone(), unconfirmed_name(item)))
        .collect::<Vec<_>>();
    // Drop names from the end until the line fits; the dropped ones join the
    // "and N more" count and stay unnamed for a later delivery.
    for shown in (0..=names.len()).rev() {
        let more = unnamed.total - shown;
        let mut listed = names[..shown]
            .iter()
            .map(|(_, name)| name.as_str())
            .collect::<Vec<_>>()
            .join(", ");
        if more > 0 {
            if !listed.is_empty() {
                listed.push_str(", ");
            }
            listed.push_str(&format!("and {more} more"));
        }
        let text = envelope(&format!(
            "Earlier messages that may not have reached you: {listed}.{pointer}"
        ));
        if text.len() <= NOTICE_LINE_MAX_BYTES {
            return Some(NoticeLine {
                text,
                named: names[..shown].iter().map(|(id, _)| id.clone()).collect(),
            });
        }
    }
    None
}

/// Indices (in delivery order) of the kept set. `sizes[i]` is the rendered
/// length of member `i`, or `None` when it failed to render. The anchor is
/// always kept; other members join in delivery order while the total, with
/// separators and `reserved` bytes (the notice line), stays within the bound.
/// The first member that does not fit ends the batch, so a trimmed backlog
/// keeps its order across deliveries.
pub fn select_kept(sizes: &[Option<usize>], anchor: usize, reserved: usize) -> Vec<usize> {
    select_kept_with(sizes, anchor, |kept| {
        let count = kept.len() + usize::from(reserved > 0);
        reserved
            + kept
                .iter()
                .map(|index| sizes[*index].unwrap_or(0))
                .sum::<usize>()
            + count.saturating_sub(1) * ITEM_SEPARATOR.len()
    })
}

/// Keep the anchor first, then stop at the first overflow, measuring the
/// complete candidate delivery rather than additive per-item envelope sizes.
pub fn select_kept_with(
    sizes: &[Option<usize>],
    anchor: usize,
    measure: impl Fn(&[usize]) -> usize,
) -> Vec<usize> {
    select_kept_in_order_with(sizes, anchor, 0..sizes.len(), BATCH_BOUND_BYTES, measure)
}

/// Consider members in selection order, but measure and return them in their
/// original delivery order. This lets higher-priority items take the available
/// space without reordering the notices the agent reads.
pub(super) fn select_kept_in_order_with(
    sizes: &[Option<usize>],
    anchor: usize,
    order: impl IntoIterator<Item = usize>,
    byte_limit: usize,
    measure: impl Fn(&[usize]) -> usize,
) -> Vec<usize> {
    let mut kept = vec![anchor];
    for index in order {
        if index == anchor {
            continue;
        }
        if sizes[index].is_none() {
            continue;
        }
        let mut trial = kept.clone();
        trial.push(index);
        trial.sort_unstable();
        if measure(&trial) > byte_limit {
            break;
        }
        kept = trial;
    }
    kept.sort_unstable();
    kept
}

/// The delivery bytes: kept items in delivery order, then the notice line.
pub fn assemble(parts: &[&str], notice: Option<&str>) -> Vec<u8> {
    let mut all = parts.to_vec();
    all.extend(notice);
    all.join(ITEM_SEPARATOR).into_bytes()
}

#[cfg(any(test, feature = "test-support"))]
#[cfg_attr(not(test), allow(dead_code, unused_imports))]
#[path = "render_tests.rs"]
pub mod tests;
