//! Messages the agent sends to the user during a turn.

#[cfg(test)]
pub(crate) use prefrontal_base::say::diff;
pub(crate) use prefrontal_base::say::error;
pub(crate) use prefrontal_base::say::input;
pub(crate) use prefrontal_base::say::media;
pub(crate) use prefrontal_base::say::push;
pub use prefrontal_base::say::tool;
use prefrontal_core::held_memory::HeldBytes;

mod retraction;
mod voice_reply;

use std::collections::{HashMap, VecDeque};
use std::path::Path;
use std::sync::{Arc, Mutex};

use cortexkit_role_llm_runner::{capabilities::TAG_READ_HISTORY, read::TagWindow};
use cortexkit_role_tool_display::message::{
    MessageDeliver as Deliver, MessageLevel, MessageRecord,
};
use cortexkit_role_tool_display::DisplayWrite;
use prefrontal_core::attestation::VerifiedWords;
use prefrontal_core_store::head_reader::Purpose;
use prefrontal_core_store::runner_head::{RunnerHeadBinding, RunnerHeadBindingSummary};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use subc_protocol::scope::ScopeStamp;
use tokio::sync::OnceCell;

use self::error::SayError;
use self::input::{Input, Level};
use crate::attestation::{self, TagReadPort, TagReadReply, TagReadRequest, VerifiedUserMessage};
use crate::forwarding_provider::tool_display::{self, DisplayPort};
use crate::manager_runtime::ManagerRuntime;

pub struct Caller<'a> {
    pub scope: Option<&'a ScopeStamp>,
    pub call_key: &'a str,
    pub session: &'a str,
    pub harness: &'a str,
    pub runner: Option<&'a str>,
    pub project_id: Option<&'a str>,
    pub folder: Option<&'a Path>,
    pub display: Option<DisplayWrite>,
}

#[derive(Debug, Default, Clone)]
pub(crate) struct Calls(Arc<Mutex<HashMap<String, Arc<OnceCell<Value>>>>>);

impl Calls {
    pub(crate) fn held_memory(&self, report: &mut prefrontal_core::held_memory::HeldReport) {
        report.measured("say.calls", &self.0, |calls, meter| {
            let replies = calls.iter().map(|(id, cell)| {
                id.held_bytes(meter) + cell.get().map_or(0, |reply| reply.held_bytes(meter))
            });
            let replies: usize = replies.sum();
            let each = std::mem::size_of::<(String, OnceCell<Value>)>();
            (calls.len(), replies + calls.len() * each)
        });
    }
}

impl Calls {
    fn entry(&self, id: &str) -> Arc<OnceCell<Value>> {
        let mut cells = self.0.lock().unwrap_or_else(|error| error.into_inner());
        Arc::clone(cells.entry(id.into()).or_default())
    }

    fn retire(&self, id: &str) {
        self.0
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .remove(id);
    }
}

pub(crate) fn message_id(agent: &str, runner: Option<&str>, key: &str) -> String {
    let mut digest = Sha256::new();
    digest.update(agent.len().to_be_bytes());
    digest.update(agent);
    let runner = runner.unwrap_or_default();
    digest.update(runner.len().to_be_bytes());
    digest.update(runner);
    digest.update(key);
    format!("say:{:x}", digest.finalize())
}

pub(crate) fn sent(warning: Option<QuoteWarning>, linked_to_voice: bool) -> Value {
    let mut text = "sent".to_owned();
    if linked_to_voice {
        text.push_str(
            "\nQueued for the voice call this replies to; that doesn't confirm the call spoke it.",
        );
    }
    if let Some(warning) = &warning {
        text.push('\n');
        text.push_str(&warning.text());
    }
    crate::tool_result_pages::result(text, None, warning.map(|warning| warning.detail()))
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum QuoteWarning {
    ReplyUnverified { tag: i64 },
    ReplyNotPerson { tag: i64 },
    QuoteNeedsReply,
    QuoteMismatch { tag: i64 },
}

impl QuoteWarning {
    fn code(&self) -> &'static str {
        match self {
            Self::ReplyUnverified { .. } => "reply_unverified",
            Self::ReplyNotPerson { .. } => "reply_not_person",
            Self::QuoteNeedsReply => "quote_needs_reply",
            Self::QuoteMismatch { .. } => "quote_mismatch",
        }
    }

    fn text(&self) -> String {
        match self {
            Self::ReplyUnverified { tag } => format!("Sent, but not linked to message {tag}: that message couldn't be looked up, so no quote is shown."),
            Self::ReplyNotPerson { tag } => format!("Sent, but not linked: tag {tag} isn't a message the user typed, so no quote is shown."),
            Self::QuoteNeedsReply => "Sent without the quote: a quote needs reply_to naming the user's message.".to_owned(),
            Self::QuoteMismatch { tag } => format!("Sent and linked to message {tag}, without the quote: it doesn't match that message's words exactly."),
        }
    }

    fn detail(&self) -> Value {
        match self {
            Self::ReplyUnverified { tag }
            | Self::ReplyNotPerson { tag }
            | Self::QuoteMismatch { tag } => {
                json!({"warning": self.code(), "tag": tag})
            }
            Self::QuoteNeedsReply => json!({"warning": self.code()}),
        }
    }
}

#[derive(Debug)]
pub(crate) struct ReplyIdentity {
    pub(crate) mid: String,
    pub(crate) source_id: String,
    pub(crate) session: String,
}

#[derive(Clone)]
pub(crate) struct ReplyMessage {
    mid: String,
    source_id: String,
    text: Option<String>,
    voice_front: Option<String>,
}

const MAX_REPLY_TAGS: usize = 256;
const MAX_REPLY_TAG_BYTES: usize = 64 * 1024;

#[derive(Clone, PartialEq, Eq)]
struct ReplyChat {
    agent: String,
    session: String,
    harness: String,
    runner: String,
    scope_ref: String,
    scope_epoch: u64,
}

impl ReplyChat {
    fn matches_binding(&self, binding: &RunnerHeadBinding) -> bool {
        self.agent == binding.agent_id
            && self.session == binding.native_session
            && self.harness == binding.harness
            && self.runner == binding.runner_module
    }
}

#[derive(Clone, PartialEq, Eq)]
struct HistoryStamp {
    version: u64,
    incarnation: String,
}

impl From<cortexkit_role_llm_runner::read::HeadMeta> for HistoryStamp {
    fn from(head: cortexkit_role_llm_runner::read::HeadMeta) -> Self {
        Self {
            version: head.history_version,
            incarnation: head.incarnation,
        }
    }
}

struct ReplyTag {
    chat: ReplyChat,
    stamp: HistoryStamp,
    tag: u64,
    reply: ReplyMessage,
}

#[derive(Default)]
pub(crate) struct ReplyTags(Mutex<VecDeque<ReplyTag>>);

impl ReplyTags {
    pub(crate) fn held_memory(&self, report: &mut prefrontal_core::held_memory::HeldReport) {
        report.measured("say.reply_tags", &self.0, |tags, _| {
            (
                tags.len(),
                tags.capacity() * std::mem::size_of::<ReplyTag>(),
            )
        });
    }
}

impl ReplyTags {
    fn retain(&self, keep: impl FnMut(&ReplyTag) -> bool) {
        self.0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .retain(keep);
    }

    pub(crate) fn retain_live_bindings(&self, heads: &[RunnerHeadBindingSummary]) {
        self.retain(|entry| {
            heads.iter().any(|head| {
                entry.chat.agent == head.agent_id
                    && entry.chat.session == head.native_session
                    && entry.chat.harness == head.harness
                    && entry.chat.runner == head.runner_module
            })
        });
    }

    fn has_chat(&self, chat: &ReplyChat) -> bool {
        self.0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .any(|entry| &entry.chat == chat)
    }

    fn observe(
        &self,
        chat: &ReplyChat,
        stamp: HistoryStamp,
        tag: u64,
        observation: TagObservation<'_>,
    ) -> Option<ReplyMessage> {
        let mut entries = self.0.lock().unwrap_or_else(|e| e.into_inner());
        entries.retain(|entry| {
            entry.chat.agent != chat.agent || (&entry.chat == chat && entry.stamp == stamp)
        });
        let prior = entries
            .iter()
            .position(|entry| &entry.chat == chat && entry.tag == tag)
            .and_then(|index| entries.remove(index));
        match observation {
            TagObservation::UnknownTag => {
                let entry = prior?;
                let reply = entry.reply.clone();
                entries.push_back(entry);
                Some(reply)
            }
            TagObservation::Resolved(reply) => {
                let size = chat.agent.len()
                    + chat.session.len()
                    + chat.harness.len()
                    + chat.runner.len()
                    + chat.scope_ref.len()
                    + stamp.incarnation.len()
                    + reply.mid.len()
                    + reply.source_id.len()
                    + reply.text.as_ref().map_or(0, String::len);
                if size <= MAX_REPLY_TAG_BYTES {
                    if entries.len() == MAX_REPLY_TAGS {
                        entries.pop_front();
                    }
                    let mut reply = reply.clone();
                    // A prior read can restore display metadata, not route a reply to a voice call.
                    reply.voice_front = None;
                    entries.push_back(ReplyTag {
                        chat: chat.clone(),
                        stamp,
                        tag,
                        reply,
                    });
                }
                None
            }
        }
    }
}

enum TagObservation<'a> {
    UnknownTag,
    Resolved(&'a ReplyMessage),
}

impl ReplyMessage {
    pub(crate) fn person(message: VerifiedUserMessage) -> Option<Self> {
        let VerifiedUserMessage {
            mid,
            words: VerifiedWords::UserMessage {
                message_id, text, ..
            },
        } = message
        else {
            return None;
        };
        Some(Self {
            mid,
            source_id: message_id,
            text: Some(text),
            voice_front: None,
        })
    }

    fn handoff(reply: &TagReadReply, module: String, send_id: &str, profile: Option<&str>) -> Self {
        Self {
            mid: reply.entry.mid.clone(),
            source_id: send_id.to_owned(),
            text: attestation::answered_text(reply, profile),
            voice_front: Some(module),
        }
    }
}

fn handoff_stamp(reply: &TagReadReply) -> Option<(&str, &str)> {
    let entry = &reply.entry;
    if reply.host || entry.role.as_deref() != Some("user") {
        return None;
    }
    // The runner stamps a module hand-off's ID as send_id, not client_message_id.
    let send_id = entry
        .send_id
        .as_deref()
        .filter(|id| !id.trim().is_empty())?;
    Some((entry.sender.as_deref()?, send_id))
}

pub(crate) fn quote(
    tagged_message: Option<(i64, Result<ReplyMessage, QuoteWarning>)>,
    session: &str,
    quoted: Option<&str>,
) -> (Option<ReplyIdentity>, Option<String>, Option<QuoteWarning>) {
    let (tag, message) = match tagged_message {
        Some((tag, Ok(message))) => (tag, message),
        Some((_, Err(warning))) => return (None, None, Some(warning)),
        None => return (None, None, quoted.map(|_| QuoteWarning::QuoteNeedsReply)),
    };
    let identity = Some(ReplyIdentity {
        mid: message.mid,
        source_id: message.source_id,
        session: session.to_owned(),
    });
    match quoted {
        Some(quoted)
            if !quoted.is_empty() && message.text.is_some_and(|text| text.contains(quoted)) =>
        {
            (identity, Some(quoted.chars().take(280).collect()), None)
        }
        Some(_) => (identity, None, Some(QuoteWarning::QuoteMismatch { tag })),
        None => (identity, None, None),
    }
}

impl ManagerRuntime {
    pub async fn say_call(
        &self,
        caller: Caller<'_>,
        args: Value,
        now: i64,
        display_port: &dyn DisplayPort,
    ) -> Value {
        let Ok(agent) = crate::notify::head_agent(&self.store, caller.scope) else {
            return refused(SayError::NotAHead);
        };
        if caller.call_key.is_empty() {
            return refused(SayError::CallKeyRequired);
        }
        let id = message_id(&agent, caller.runner, caller.call_key);
        let cell = self.say_calls.entry(&id);
        cell.get_or_init(|| async {
            match self.store.say_tool_reply(&id) {
                Ok(Some(reply)) => {
                    return serde_json::from_str(&reply)
                        .unwrap_or_else(|_| refused(SayError::ReplyUnavailable))
                }
                Err(_) => {
                    // Nothing answered this call yet: a retry must read again.
                    self.say_calls.retire(&id);
                    return refused(SayError::ReplyUnavailable);
                }
                Ok(None) => {}
            }
            let reply = self
                .send_say(&caller, &agent, &id, args, now, display_port)
                .await;
            // A store that couldn't be read is not this call's answer. Keep
            // no reply for it, so a retry of the same call sends again.
            let unavailable = reply["errorCode"] == SayError::ReplyUnavailable.code();
            if unavailable
                || self
                    .store
                    .save_say_tool_reply(&id, &reply.to_string())
                    .is_ok()
            {
                self.say_calls.retire(&id);
            }
            reply
        })
        .await
        .clone()
    }

    async fn send_say(
        &self,
        caller: &Caller<'_>,
        agent: &str,
        id: &str,
        args: Value,
        now: i64,
        display_port: &dyn DisplayPort,
    ) -> Value {
        let input = match Input::parse(args) {
            Ok(input) => input,
            Err(error) => return refused(error),
        };
        match self.store.runner_head_is_probe(agent) {
            Ok(false) => {}
            Ok(true) => return refused(SayError::ProbeRefused),
            // A failed read says nothing about the head; the caller may retry.
            Err(_) => return refused(SayError::ReplyUnavailable),
        }
        let artifact_caller = crate::artifacts_v2::ArtifactCaller {
            agent_id: agent.to_owned(),
            project_id: caller.project_id.map(str::to_owned),
        };
        let media = match media::prepare_all(
            &self.store,
            &artifact_caller,
            &self.shared_projects_consumer(),
            caller.folder,
            input.media,
        )
        .await
        {
            Ok(media) => media,
            Err(error) => return refused(error),
        };
        let message = match input.reply_to {
            Some(tag) => Some((
                tag,
                self.lookup_say_reply(caller, agent, tag, input.quote.is_some())
                    .await,
            )),
            None => None,
        };
        let voice = message.as_ref().and_then(|(_, message)| {
            let reply = message.as_ref().ok()?;
            Some((
                reply.voice_front.clone()?,
                reply.mid.clone(),
                reply.source_id.clone(),
            ))
        });
        let (reply_to, quote, warning) = quote(message, caller.session, input.quote.as_deref());
        let media = match tokio::task::spawn_blocking({
            let store = self.store.clone();
            move || media::persist_all(&store, &artifact_caller, media)
        })
        .await
        {
            Ok(Ok(media)) => media,
            Ok(Err(error)) => return refused(error),
            Err(_) => return refused(SayError::MediaStoreFailed),
        };
        let deliver = match input.level {
            Level::Chat => None,
            Level::Info => Some(Deliver::None),
            Level::Attention | Level::Urgent => {
                let (deliver, _) = self
                    .presence_push_decision(id, "agent_message", agent, now, None)
                    .await;
                Some(match crate::presence::delivery_name(deliver) {
                    "desktop" => Deliver::Desktop,
                    "phone" => Deliver::Phone,
                    _ => Deliver::None,
                })
            }
        };
        debug_assert!(reply_to.as_ref().is_none_or(|reply| {
            !reply.source_id.is_empty() && reply.session == caller.session
        }));
        let mut display = MessageRecord::new(media, input.level.into());
        display.reply_to = reply_to.map(|reply| reply.mid);
        display.quote = quote;
        display.done = input.key.as_ref().map(|_| input.done);
        display.key = input.key;
        display.deliver = deliver;
        if write_display_record(display_port, caller.display.clone(), &display)
            .await
            .is_none()
        {
            tracing::warn!(
                call_key = caller.call_key,
                "say: message record not stored for the apps; they draw the message from the call's text without its quote or media"
            );
        }
        if display.level != MessageLevel::Chat || input.done {
            // A keyed update cannot overtake a banner that is being sealed.
            let _guard = self.ask_push_delivery_lock.lock().await;
            if self
                .deliver_say_notice(caller, agent, id, &input.text, &display, now)
                .is_err()
            {
                return refused(SayError::NoticeFailed);
            }
        }
        if let Some((module, mid, send_id)) = voice {
            let mut args = json!({
                "agent_id":agent, "session":caller.session, "send_id":send_id,
                "mid":mid, "call_key":caller.call_key, "text":input.text,
                "has_media":!display.media.is_empty(), "level":display.level,
            });
            // The voice front tells a progress note (keyed, not done) from the
            // final answer by say's own `key` and `done`, passed on as given.
            if let Some(key) = &display.key {
                args["key"] = json!(key);
                if display.done == Some(true) {
                    args["done"] = json!(true);
                }
            }
            let connection = self.connection_file().to_owned();
            tokio::spawn(voice_reply::deliver(connection, module, args));
            return sent(warning, true);
        }
        sent(warning, false)
    }

    async fn lookup_say_reply(
        &self,
        caller: &Caller<'_>,
        agent: &str,
        tag: i64,
        wants_quote: bool,
    ) -> Result<ReplyMessage, QuoteWarning> {
        let failed = |step, code: &str| {
            tracing::warn!(agent, tag, step, code, "say reply lookup failed");
            QuoteWarning::ReplyUnverified { tag }
        };
        let lookup_tag = u64::try_from(tag)
            .ok()
            .filter(|tag| *tag != 0)
            .ok_or_else(|| failed("validate_tag", "invalid_tag"))?;
        let read_binding = || {
            let binding = self
                .store
                .runner_head_binding(agent)
                .map_err(|_| failed("runner_head_binding", "runner_head_store"))?;
            self.say_reply_tags.retain(|entry| {
                entry.chat.agent != agent
                    || binding
                        .as_ref()
                        .is_some_and(|binding| entry.chat.matches_binding(binding))
            });
            binding.ok_or_else(|| failed("runner_head_binding", "runner_head_not_bound"))
        };
        let binding = read_binding()?;
        if binding.native_session != caller.session {
            return Err(failed("check_binding", "runner_head_session_mismatch"));
        }
        if binding.harness != caller.harness {
            return Err(failed("check_binding", "runner_head_harness_mismatch"));
        }
        let scope = caller
            .scope
            .ok_or_else(|| failed("check_binding", "runner_head_scope_missing"))?;
        let chat = ReplyChat {
            agent: binding.agent_id.clone(),
            session: binding.native_session.clone(),
            harness: binding.harness.clone(),
            runner: binding.runner_module.clone(),
            scope_ref: scope.scope_ref.clone(),
            scope_epoch: scope.scope_epoch,
        };
        self.say_reply_tags
            .retain(|entry| entry.chat.agent != agent || entry.chat == chat);
        let port = self
            .head_attestation_port(&binding)
            .await
            .map_err(|error| failed("head_attestation_port", &error.code))?;
        let request =
            attestation::tag_read_request(lookup_tag, Some(caller.call_key), port.description())
                .map_err(|error| failed("tag_read_request", &error.code))?;
        let history_window =
            crate::runner_head::declares_group(port.description(), TAG_READ_HISTORY);
        let quote_request = (history_window && wants_quote).then(|| request.clone());
        let request = if history_window {
            request.with_window(TagWindow::History)
        } else {
            request
        };
        let reply = match port.read_tag(request).await {
            Ok(reply) => reply,
            Err(error) if error.code == "unknown_tag" && self.say_reply_tags.has_chat(&chat) => {
                let stamp = port
                    .history_head()
                    .await
                    .map_err(|error| failed("session_head", &error.code))?;
                if !chat.matches_binding(&read_binding()?) {
                    return Err(failed("check_binding", "runner_head_binding_changed"));
                }
                crate::notify::head_agent(&self.store, caller.scope)
                    .map_err(|error| failed("check_scope", &error.code))?;
                let cached = self.say_reply_tags.observe(
                    &chat,
                    stamp.into(),
                    lookup_tag,
                    TagObservation::UnknownTag,
                );
                let warning = failed("read_tag", &error.code);
                let mut cached = cached.ok_or(warning)?;
                if history_window {
                    cached.text = self.say_quote_text(&port, quote_request, &cached).await;
                }
                return Ok(cached);
            }
            Err(error) => return Err(failed("read_tag", &error.code)),
        };
        // A live result supersedes the old meaning even if the new row is not quotable.
        self.say_reply_tags
            .retain(|entry| entry.chat != chat || entry.tag != lookup_tag);
        let mut resolved =
            self.resolve_say_message(&port, &reply)
                .await
                .map_err(|(step, code, not_person)| {
                    let unverified = failed(step, &code);
                    if not_person {
                        QuoteWarning::ReplyNotPerson { tag }
                    } else {
                        unverified
                    }
                })?;
        if history_window {
            // History can supply a link, but only words shown in the request can be quoted.
            resolved.text = self.say_quote_text(&port, quote_request, &resolved).await;
        }
        // The runner won't allow undo during this call, so session.head reports the
        // version in which the tag was resolved. Compaction can hide a tag without
        // changing that version.
        match port.history_head().await {
            Ok(head) => {
                self.say_reply_tags.observe(
                    &chat,
                    head.into(),
                    lookup_tag,
                    TagObservation::Resolved(&resolved),
                );
            }
            Err(error) => {
                failed("session_head", &error.code);
            }
        }
        Ok(resolved)
    }

    async fn say_quote_text(
        &self,
        port: &impl TagReadPort,
        request: Option<TagReadRequest>,
        linked: &ReplyMessage,
    ) -> Option<String> {
        let reply = port.read_tag(request?).await.ok()?;
        let quoted = self.resolve_say_message(port, &reply).await.ok()?;
        if quoted.mid != linked.mid || quoted.source_id != linked.source_id {
            return None;
        }
        quoted.text
    }

    async fn resolve_say_message(
        &self,
        port: &impl TagReadPort,
        reply: &TagReadReply,
    ) -> Result<ReplyMessage, (&'static str, String, bool)> {
        let mut voice_lookup_error = None;
        if let Some((sender, send_id)) = handoff_stamp(reply) {
            // A call ending removes the sender from the active plan, not from the runner's transcript.
            match self
                .daemon_catalog_modules()
                .await
                .map(|modules| crate::head_reader::resolve_module(&modules, Purpose::VoiceFront))
            {
                Ok(Ok(module)) if module == sender => {
                    return Ok(ReplyMessage::handoff(
                        reply,
                        module,
                        send_id,
                        port.serializer_profile(),
                    ));
                }
                Ok(_) => {}
                Err(error) => voice_lookup_error = Some(error.code),
            }
        }
        match attestation::verify_user_message(reply, port.plan(), port.serializer_profile()) {
            Ok(message) => ReplyMessage::person(message)
                .ok_or_else(|| ("verify_user_message", "attest_not_text".into(), true)),
            Err(error) => {
                let not_person = matches!(
                    error.code.as_str(),
                    "attest_not_person_message"
                        | "attest_host_written"
                        | "attest_marked_message"
                        | "attest_client_message_id_missing"
                        | "attest_not_text"
                );
                match voice_lookup_error.filter(|_| not_person) {
                    Some(code) => Err(("voice_catalog", code.into(), false)),
                    None => Err(("verify_user_message", error.code, not_person)),
                }
            }
        }
    }
}

async fn write_display_record(
    port: &dyn DisplayPort,
    write: Option<DisplayWrite>,
    record: &MessageRecord,
) -> Option<()> {
    let mut write = write?;
    // Message writes use the display contract's nested validator, not the flat tool-card schema.
    let Value::Object(body) = serde_json::to_value(record).ok()? else {
        return None;
    };
    write.body = body;
    tool_display::write_record(port, write).await
}

impl ManagerRuntime {
    fn deliver_say_notice(
        &self,
        caller: &Caller<'_>,
        agent: &str,
        id: &str,
        text: &str,
        display: &MessageRecord,
        now: i64,
    ) -> Result<(), ()> {
        use prefrontal_core_store::user_notice::{
            SayNotice, SayNoticeDelivery, UserNoticeContent, UserNoticeSender,
        };
        let sender = UserNoticeSender {
            kind: "agent",
            id: agent,
            subject_agent_id: Some(agent),
        };
        if display.done == Some(true) {
            let key = display.key.as_deref().ok_or(())?;
            self.queue_say_retraction(agent, key, id, text, now)
                .map_err(|_| ())?;
            return Ok(());
        }
        let severity = match display.level {
            MessageLevel::Chat => return Ok(()),
            MessageLevel::Info => "info",
            MessageLevel::Attention => "attention",
            MessageLevel::Urgent => "urgent",
            _ => return Err(()),
        };
        let runner = caller.runner.unwrap_or(caller.harness);
        let excerpt = push::excerpt(text);
        let message = SayNotice {
            call_key: caller.call_key.into(),
            runner: runner.into(),
            harness: caller.harness.into(),
            session_id: caller.session.into(),
            collapse_id: push::collapse_id(agent, runner, caller.call_key, display.key.as_deref()),
            excerpt: excerpt.clone(),
            deliver: match display.deliver {
                Some(Deliver::Desktop) => SayNoticeDelivery::Desktop,
                Some(Deliver::Phone) => SayNoticeDelivery::Phone,
                _ => SayNoticeDelivery::None,
            },
        };
        let content = UserNoticeContent {
            title: excerpt,
            body: Some(text.into()),
            severity: severity.into(),
            key: display.key.clone(),
            attachments: None,
        };
        let receipt = self
            .store
            .send_say_notice(&sender, id, content, &message, now)
            .map_err(|_| ())?
            .map_err(|_| ())?;
        let runtime = self.clone();
        tokio::spawn(async move {
            runtime.after_user_notice_send(receipt.id, now).await;
        });
        Ok(())
    }
}

use prefrontal_base::say::refused;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rewritten_say_history_discards_all_tags_for_that_chat() {
        let tags = ReplyTags::default();
        let chat = ReplyChat {
            agent: "head".into(),
            session: "session".into(),
            runner: "runner".into(),
            harness: "opencode2".into(),
            scope_ref: "scope".into(),
            scope_epoch: 1,
        };
        let other_chat = ReplyChat {
            agent: "other-head".into(),
            ..chat.clone()
        };
        let stamp = |version| HistoryStamp {
            version,
            incarnation: "incarnation".into(),
        };
        let reply = ReplyMessage {
            mid: "mid".into(),
            source_id: "source".into(),
            text: None,
            voice_front: None,
        };
        for (chat, tag) in [(&chat, 1), (&chat, 2), (&other_chat, 1)] {
            tags.observe(chat, stamp(1), tag, TagObservation::Resolved(&reply));
        }
        assert!(tags
            .observe(&chat, stamp(2), 1, TagObservation::UnknownTag)
            .is_none());
        assert!(!tags.has_chat(&chat));
        assert!(tags
            .observe(&other_chat, stamp(1), 1, TagObservation::UnknownTag)
            .is_some());
    }

    #[test]
    fn say_voice_handoff_keeps_the_runner_mid_and_module_send_id() {
        let mut entry = cortexkit_role_llm_runner::read::ReadMessage::new(
            1,
            "runner-mid",
            json!({"content":"Could you check?"}),
        )
        .with_role("user");
        entry.sender = Some("voice-provider".into());
        entry.client_message_id = Some("voice-client-send-id".into());
        entry.send_id = Some("runner-send-id".into());
        let row = TagReadReply::new(entry, 0);
        let (sender, send_id) = handoff_stamp(&row).unwrap();
        let reply = ReplyMessage::handoff(&row, sender.to_owned(), send_id, None);
        let (identity, _, warning) = quote(Some((2, Ok(reply))), "native-session", None);
        let identity = identity.unwrap();
        assert_eq!(identity.mid, "runner-mid");
        assert_eq!(identity.source_id, "runner-send-id");
        assert_eq!(identity.session, "native-session");
        assert!(warning.is_none());
    }
}
