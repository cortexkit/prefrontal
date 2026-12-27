use super::*;
use crate::inbox::render::PreparedItem;
use cortexkit_role_agent_inbox::post::Content;
use cortexkit_role_tool_display::WakeAgent;
use prefrontal_core::ask::form::AnswerSource;
use prefrontal_core::ask::store::AskStore;
use prefrontal_core::ask::types::AskRecipientKind;
use prefrontal_core_store::{
    inbox::{
        voice_call, BytesCommit, FoldSnapshot, InboxAttempt, InboxItem, InboxTarget,
        RUNNER_HEAD_ADAPTER,
    },
    AlfonsoCoreStore,
};
use serde_json::Map;
use std::collections::HashMap;

mod subject;

fn agent(store: &AlfonsoCoreStore, id: &str) -> WakeAgent {
    let mut agent = WakeAgent::new(id);
    agent.display_name = store.get_agent_row(id).ok().flatten().map(|row| row.name);
    agent
}

fn peer_agent(store: &AlfonsoCoreStore, recipient: &str, message: &str) -> Option<WakeAgent> {
    store
        .inbox_peer_sender(recipient, message)
        .ok()
        .flatten()
        .map(|sender| agent(store, &sender))
}

/// The chip label the apps show for a `notice` wake item. Every family core
/// delivers today has its own label; a family added later shows the shared
/// system label for its key prefix when one exists, and plain "Notice"
/// otherwise, so a new producer never shows an empty or internal name.
fn title(item: &InboxItem) -> String {
    let label = match item.family.as_str() {
        "ask_wake" | prefrontal_core_store::worker_escape::INBOX_FAMILY => "Question",
        "parent_question_reminder" => "Question reminder",
        "ask_auto_resolved" => "Question closed automatically",
        "user_answer" => "Your answer",
        prefrontal_core_store::ASK_KEPT_FOR_LATER_FAMILY => "Question kept for later",
        "user_clarification" => "Your clarification",
        "user_message" => "Your message",
        "parent_answer_to_worker" => "Answer from the head",
        "review" => "Review notes",
        "worker_queue" => "Worker queued",
        "worker_scope_stop" => "Worker stopped",
        "delegated_worker_control" => "Worker paused or resumed",
        "worker_notice" | "broca_worker_notice" | "worktree_include_copy_notice" => "Worker notice",
        "worker_stall_notice" | "owned_execution_stall" => "Stuck work",
        "worker_finalize_nudge" => "Reminder to finish",
        "revival_notice" => "Worker resumed",
        "launch_refusal_notice" => "Launch refused",
        "follow_up_preflight_failure" => "Follow-up not sent",
        "worktree_retention_notice" => "Checkout kept",
        "consult_completion" => "Athena result",
        "campaign_notice" | "spec_caller_notice" => "Spec campaign update",
        "room_lifecycle" => "Room update",
        "runner_head_refresh" => "Plan update",
        "flow_digest" => "Flow digest",
        "flow_owner_notice" => "Flow notice",
        "flow_template_expiry" => "Flow ending soon",
        "external_event" => "Outside event",
        "schedule" => "Scheduled wake",
        "wake_planner" => "Wake plan",
        "undelivered_notice_followup" => "Undelivered notice",
        "board_correction_nudge" => "Board reminder",
        "reasoning_stop_nudge" => "Reminder to continue",
        "module_notice" => "Module notice",
        prefrontal_core_store::inbox::chat::FAMILY => "Chat message",
        voice_call::FAMILY => voice_call::LABEL,
        prefrontal_core_store::spend_limit_notices::INBOX_FAMILY => "Spend limit",
        prefrontal_core_store::unshipped_work_notices::INBOX_FAMILY => "Unreleased work",
        prefrontal_core_store::store_set_back::INBOX_FAMILY => "A result may be missing",
        _ => {
            let prefix = item.source["key"]
                .as_str()
                .unwrap_or(&item.family)
                .split(':')
                .next()
                .unwrap_or(&item.family);
            return prefrontal_core_store::user_notice::system_notice_prefix_label(prefix)
                .map(|label| {
                    let mut chars = label.chars();
                    chars
                        .next()
                        .map(|first| first.to_uppercase().chain(chars).collect())
                        .unwrap_or_default()
                })
                .unwrap_or_else(|| "Notice".to_owned());
        }
    };
    label.to_owned()
}

fn make(item: &InboxItem, kind: &str, refs: Value, excerpt: String) -> WakeItem {
    WakeItem::new(
        kind,
        refs.as_object().expect("wake refs object").clone(),
        item.created_at_ms,
        excerpt,
    )
}

fn nonblank(value: &Value) -> Option<&str> {
    value.as_str().filter(|text| !text.trim().is_empty())
}

fn text_field<'a>(value: &'a Value, key: &str) -> Option<&'a str> {
    value.get(key).and_then(nonblank)
}

fn other_event_text<'a>(
    item: &'a InboxItem,
    slots: Option<&'a Map<String, Value>>,
) -> Option<&'a str> {
    if item.family == "worker_notice" {
        if let Some(title) = text_field(&item.source, "title") {
            return Some(title);
        }
        // Older pending notices predate the title field. Their producer put
        // the single-line title immediately under its fixed wake header.
        if let Content::Text(content) = &item.notice.content {
            let mut lines = content.text.lines();
            if lines.next().is_some_and(|header| {
                header.starts_with("Your worker on \"")
                    && header.ends_with(" notice. It needs no reply.")
            }) {
                return lines.next();
            }
        }
    }

    if let Some(answer) = text_field(&item.source["review_answer"], "answer") {
        return Some(answer);
    }
    let payload = slots.and_then(|slots| slots.get("payload"));
    for key in [
        "question", "answer", "message", "summary", "body", "title", "text",
    ] {
        if let Some(value) = slots
            .and_then(|slots| slots.get(key))
            .and_then(nonblank)
            .or_else(|| payload.and_then(|payload| text_field(payload, key)))
            .or_else(|| text_field(&item.source, key))
            .or_else(|| text_field(&item.source["payload"], key))
        {
            return Some(value);
        }
    }
    match &item.notice.content {
        Content::Text(content) => Some(&content.text),
        _ => None,
    }
}

fn ask_answer_record(store: &AlfonsoCoreStore, item: &InboxItem, text: &str) -> Option<WakeItem> {
    let by = match (
        item.family.as_str(),
        item.source["resolution_kind"].as_str(),
    ) {
        ("user_answer", None) => "person",
        ("ask_auto_resolved", Some("proceed")) => "default",
        _ => return None,
    };
    let id = item.source["key"].as_str()?;
    let revision = item.source["revision"].as_i64()?;
    let (ask, form) = store
        .inbox_ask_answer_at_revision(id, revision, item.source["round"].as_i64())
        .ok()??;
    if by == "person" && ask.recipient_kind == AskRecipientKind::Supervisor {
        // `by` knows only the person and the default, and the apps say "You answered" for the
        // first. So another Fonso's answer is a notice that names it.
        let name = ask
            .answered_by
            .as_deref()
            .and_then(|id| agent(store, id).display_name);
        let title = match name {
            Some(name) => format!("Answer from {name}"),
            None => "Answer from another Fonso".to_owned(),
        };
        return Some(make(
            item,
            "notice",
            json!({"family":item.family,"title":title}),
            excerpt(ask.answer.as_deref()?),
        ));
    }
    if ask.recipient_kind != AskRecipientKind::User
        || ask.canceled_at.is_some()
        || (by == "person" && (ask.answered_at.is_none() || ask.auto_proceeded_at.is_some()))
        || (by == "default" && (ask.answered_at.is_some() || ask.auto_proceeded_at.is_none()))
    {
        return None;
    }

    let (question, answer, round) = if let Some(form) = &form {
        let round = form.rounds.iter().find(|round| round.round == form.round)?;
        let answers = round.answers.as_ref()?;
        let entries = || round.questions.iter().filter_map(|q| answers.get(q.id()));
        if by == "default"
            && !entries()
                .any(|entry| entry.source == AnswerSource::Recommended && !entry.value.is_null())
        {
            return None;
        }
        let answered = entries()
            .filter(|entry| entry.source == AnswerSource::Person)
            .count();
        (
            form.title.as_str(),
            json!({"form":{"answered":answered,"total":round.questions.len()}}),
            (form.round > 1).then_some(form.round),
        )
    } else {
        let answer = if by == "person" {
            ask.answer.as_deref()?
        } else {
            ask.default_decision.as_deref()?
        };
        let answer = if ask
            .options
            .iter()
            .flatten()
            .any(|option| option.label == answer)
        {
            json!({"option":answer})
        } else {
            json!({"text":excerpt(answer)})
        };
        (ask.question.as_str(), answer, None)
    };
    let mut refs = json!({"ask":id,"question":excerpt(question),"answer":answer,"by":by});
    if let Some(round) = round {
        refs["round"] = json!(round);
    }
    let record = make(item, "ask_answer", refs, excerpt(text));
    // An unrepresentable answer (such as an overlong option label) keeps its
    // existing notice rather than invalidating the entire wake record.
    record.check_writer().ok()?;
    Some(record)
}

/// The refs come from the producer's structured identity, never from prompt parsing.
fn item_records(
    item: &InboxItem,
    fold: Option<&FoldSnapshot>,
    text: &str,
    counted_only: bool,
    resolve_agent: &impl Fn(&str) -> WakeAgent,
    peer_sender: &impl Fn(&str) -> Option<WakeAgent>,
    question: &impl Fn(&str) -> Option<(Option<String>, String)>,
) -> Result<Vec<WakeItem>, String> {
    let source = &item.source;
    let slots = match &item.notice.content {
        Content::Template(content) => Some(&content.template.slots),
        _ => None,
    };
    let make = |kind: &str, refs, specific: Option<&str>| {
        // Counted-only members did not disclose event text. Keep the exact
        // fallback bytes for ask answers as well; apps draw those from their refs.
        let summary = if counted_only
            || matches!(item.family.as_str(), "user_answer" | "ask_auto_resolved")
        {
            excerpt(text)
        } else {
            specific
                .and_then(display_excerpt)
                .or_else(|| other_event_text(item, slots).and_then(display_excerpt))
                .or_else(|| display_excerpt(text))
                .unwrap_or_default()
        };
        self::make(item, kind, refs, summary)
    };
    if item.family == "peer_message" {
        let messages = slots
            .and_then(|slots| slots.get("messages"))
            .and_then(Value::as_array)
            .ok_or("peer template has no messages")?;
        let recipient = source["recipient_agent_id"]
            .as_str()
            .ok_or("peer recipient missing")?;
        return messages
            .iter()
            .map(|message| {
                let id = message["pmid"].as_str().ok_or("peer id missing")?;
                let mut record = make("peer_message", json!({"id":id}), message["body"].as_str());
                // Each message can have a different sender, even inside one inbox member.
                // If its delivery/peer row is missing, leave from unset so writer validation
                // rejects the record rather than inventing an identity.
                record.from = peer_sender(id);
                record.to = Some(resolve_agent(recipient));
                Ok(record)
            })
            .collect();
    }
    if item.family == "room_post" {
        let fold = fold.ok_or("room post has no claimed fold")?;
        let first = fold.posts.first().ok_or("room fold is empty")?.seq;
        let last = fold.posts.last().ok_or("room fold is empty")?;
        let post = fold
            .posts
            .iter()
            .filter(|post| post.addressed)
            .max_by_key(|post| post.seq)
            .unwrap_or(last);
        let body = nonblank(&post.body).or_else(|| text_field(&post.body, "text"));
        let preview = body.map(|body| {
            match post
                .author_name
                .as_deref()
                .filter(|name| !name.trim().is_empty())
            {
                Some(author) => format!("{author}: {body}"),
                None => body.to_owned(),
            }
        });
        let refs = json!({"room":fold.fold.room_id,"first_seq":first,"last_seq":last.seq});
        // The agent may receive only a count for the fold; the app previews the selected post.
        let record = match preview.as_deref().and_then(display_excerpt) {
            Some(preview) => self::make(item, "room_post", refs, preview),
            None => make("room_post", refs, None),
        };
        return Ok(vec![record]);
    }
    let card = [source["consent_id"].as_str(), source["key"].as_str()]
        .into_iter()
        .flatten()
        .find(|id| id.starts_with("acc_") || id.starts_with("el_"));
    if let Some(id) = card {
        return Ok(vec![make("approval_card", json!({"id":id}), None)]);
    }
    let record = match item.family.as_str() {
        "ask_wake" | "parent_question_reminder" => {
            let ask = source["key"].as_str().ok_or("question ask id missing")?;
            let question = question(ask);
            let preview = question.as_ref().map(|(_, question)| question.as_str());
            match question.as_ref().and_then(|(task, _)| task.as_ref()) {
                Some(task) => make("worker_question", json!({"ask":ask,"task":task}), preview),
                None => make(
                    "notice",
                    json!({"family":item.family,"title":title(item)}),
                    preview,
                ),
            }
        }
        "worker_completion" => {
            let task = source["task_id"]
                .as_str()
                .ok_or("completion task missing")?;
            let mut refs = json!({"task":task});
            if let Some(run) = source.get("run").filter(|v| !v.is_null()) {
                refs["run"] = Value::String(
                    run.as_str()
                        .map(str::to_owned)
                        .unwrap_or_else(|| run.to_string()),
                );
            }
            let payload = slots
                .and_then(|slots| slots.get("payload"))
                .unwrap_or(&Value::Null);
            if let Some(id) = payload["source_work_item_id"].as_str() {
                refs["item"] = Value::String(id.into());
            }
            let title = text_field(payload, "source_work_item_title")
                .or_else(|| text_field(payload, "source_task_title"));
            let outcome = text_field(payload, "outcome").or_else(|| {
                // A non-null terminal_failure marks failure in older completion payloads.
                payload["source_task_id"].as_str().map(|_| {
                    if payload["terminal_failure"].is_null() {
                        "finished"
                    } else {
                        "failed"
                    }
                })
            });
            let preview = match (title, outcome) {
                (Some(title), Some(outcome)) => Some(format!("{title} — {outcome}")),
                (Some(text), None) | (None, Some(text)) => Some(text.to_owned()),
                (None, None) => None,
            };
            make("work_result", refs, preview.as_deref())
        }
        "sidekick_answer" => make(
            "sidekick_answer",
            json!({"id":source["key"].as_str().ok_or("sidekick id missing")?}),
            None,
        ),
        prefrontal_core_store::inbox::chat::FAMILY => {
            let mut refs = json!({"family":item.family,"title":title(item)});
            if let Some(source) = crate::inbox::chat::display_source(source) {
                refs["source"] = source;
            }
            make("notice", refs, None)
        }
        _ => make(
            "notice",
            json!({"family":item.family,"title":title(item)}),
            None,
        ),
    };
    Ok(vec![record])
}

fn destination(store: &AlfonsoCoreStore, attempt: &InboxAttempt) -> Option<(String, String)> {
    let session = prefrontal_core_store::address_value_session(&attempt.address)?.to_owned();
    // The record names the session as the runner knows it: a head's address
    // already holds the runner's session, a worker's holds core's bare task
    // session, which the runner opened under its wire name.
    let (runner, session) = match (&attempt.target, attempt.adapter.as_str()) {
        (InboxTarget::Head(id), RUNNER_HEAD_ADAPTER) => (
            store.runner_head_binding(id).ok().flatten()?.runner_module,
            session,
        ),
        (InboxTarget::Worker(task), crate::inbox::broca::BROCA_ADAPTER) => {
            let runner = if store.task_substrate(task).ok().flatten().as_deref()
                == Some("thalamus-opencode")
            {
                crate::llm_runner_consumer::THALAMUS_MODULE_ID.to_owned()
            } else {
                crate::llm_runner_consumer::MODULE_ID.to_owned()
            };
            (
                runner,
                crate::llm_runner_consumer::wrap_broca_session(&session),
            )
        }
        _ => return None,
    };
    Some((runner, session))
}

/// Freeze the complete envelope beside the final payload; retries never consult live facts again.
pub fn freeze(
    store: &AlfonsoCoreStore,
    attempt: &InboxAttempt,
    commit: &BytesCommit,
    members: &[InboxItem],
    prepared: &HashMap<String, Option<PreparedItem>>,
    folds: &[FoldSnapshot],
) -> Option<Vec<u8>> {
    let (runner, session) = destination(store, attempt)?;
    let build = || -> Result<Vec<u8>, String> {
        let payload = std::str::from_utf8(&commit.bytes).map_err(|e| e.to_string())?;
        let mut records = Vec::new();
        // The apps draw a pointed module card in place of the whole wake. So a
        // wake names a card only when that card's notice is the wake's one and
        // only item, with nothing omitted; any other wake draws as itself.
        let mut notice_records = Vec::new();
        for member in &commit.members {
            if !member.kept {
                continue;
            }
            let item = members
                .iter()
                .find(|i| i.item_id == member.item_id)
                .ok_or("kept member missing")?;
            if matches!(
                item.family.as_str(),
                prefrontal_core_store::awaited_work::delivery::AWAITED_WORK_RESULT
                    | voice_call::FAMILY
            ) {
                if let Some(pointer) = item
                    .notice
                    .data
                    .as_ref()
                    .and_then(|data| data.get("notice_record"))
                {
                    notice_records
                        .push(serde_json::from_value(pointer.clone()).map_err(|e| e.to_string())?);
                }
            }
            let prepared = prepared
                .get(&item.item_id)
                .and_then(Option::as_ref)
                .ok_or("kept rendering missing")?;
            let text = if member.counted_only {
                crate::inbox::release::counted_excerpt(payload, item)
                    .ok_or("counted member text missing")?
            } else if item.family == "room_post" {
                prepared
                    .body
                    .strip_prefix("Room posts\n")
                    .unwrap_or(&prepared.body)
            } else {
                &prepared.body
            };
            let fold = folds.iter().find(|f| f.item_id == item.item_id);
            let mut item_records = item_records(
                item,
                fold,
                text,
                member.counted_only,
                &|id| agent(store, id),
                &|id| {
                    peer_agent(
                        store,
                        item.source["recipient_agent_id"].as_str().unwrap_or(""),
                        id,
                    )
                },
                &|ask| {
                    AskStore::get(store, ask)
                        .ok()
                        .flatten()
                        .map(|ask| (ask.task_id, ask.question))
                },
            )?;
            if let [record] = item_records.as_mut_slice() {
                subject::attach(store, item, fold, record);
                // A counted-only member delivered a count, not the answer.
                if record.kind == "notice" && !member.counted_only {
                    if let Some(answer) = ask_answer_record(store, item, text) {
                        *record = answer;
                    }
                }
            }
            records.extend(item_records);
        }
        let mut record = bounded_record(records).map_err(|e| e.to_string())?;
        record.notice_record = if notice_records.len() == 1
            && record.items.len() == 1
            && record.omitted_items.is_none()
        {
            notice_records.pop()
        } else {
            None
        };
        record.check_writer().map_err(|e| format!("{e:?}"))?;
        let runner = display_principal(&subc_protocol::Principal::Reserved {
            module_id: runner.clone(),
        })
        .map_err(|e| e.to_string())?;
        let write = WakeWrite::new(runner, &session, &attempt.send_id, record);
        write
            .check(&Principal::Reserved {
                module_id: prefrontal_core::MODULE_ID.into(),
            })
            .map_err(|e| format!("{e:?}"))?;
        serde_jcs::to_vec(&write).map_err(|e| e.to_string())
    };
    match build() {
        Ok(bytes) => Some(bytes),
        Err(error) => {
            tracing::debug!(%error, "wake builder validation failed");
            warning("invalid_params", &session, &attempt.send_id);
            None
        }
    }
}

#[cfg(any(test, feature = "test-support"))]
#[cfg_attr(not(test), allow(dead_code, unused_imports))]
pub mod ask_answer_tests;
#[cfg(any(test, feature = "test-support"))]
#[cfg_attr(not(test), allow(dead_code, unused_imports))]
pub mod tests;
