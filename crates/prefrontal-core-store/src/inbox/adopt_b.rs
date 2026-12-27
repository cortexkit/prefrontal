//! Ask and user-input producers. The ask row is the authority for ownership,
//! revisions and DND exemptions; none of these are inferred from message text.

use cortexkit_role_agent_inbox::post::{Attention, Content};
use prefrontal_core::ask::types::{AskPurpose, AskRecipientKind, AskRequest};
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

use super::{
    adopt_a,
    item::{insert_tx_with_encoding, NoticeEncoding},
    CoreNotice, CoreNoticeOutcome, InboxContext, InboxTarget,
};
use crate::{AlfonsoCoreStore, CoreStoreError};

pub const GROUP_B_FAMILIES: &[&str] = &[
    "ask_auto_resolved",
    "ask_kept_for_later",
    "ask_wake",
    "parent_question_reminder",
    "user_answer",
    "user_clarification",
    "parent_answer_to_worker",
    "user_message",
];
pub const GROUP_B_TEMPLATES: &[&str] = &[
    "ask_auto_resolved.notice.v1",
    "ask_wake.question.v1",
    "parent_question_reminder.reminder.v1",
    "user_answer.answer.v1",
    "user_clarification.update.v1",
    "parent_answer_to_worker.answer.v1",
    "user_message.input.v1",
];
pub const ASK_AUTO_RESOLVED_DESCRIPTION: &str =
    "An ask was resolved without a person: its default applied on silence, or it timed out.";
pub const PROVIDER_CONSENT_GRACE_MS: i64 = 30_000;
pub const PROVIDER_CONSENT_MAX_AGE_MS: i64 = 24 * 60 * 60_000;

fn provider_resolution_at(ask: &AskRequest) -> Option<i64> {
    ask.answered_at
        .or(ask.canceled_at)
        .or(ask.auto_proceeded_at)
}

pub(crate) fn provider_consent_current(
    conn: &Connection,
    id: &str,
    revision: i64,
    at: i64,
) -> rusqlite::Result<bool> {
    conn.query_row("SELECT EXISTS(SELECT 1 FROM ask_requests WHERE request_id=?1 AND purpose='provider_consent'
        AND revision=?2 AND COALESCE(answered_at,canceled_at,auto_proceeded_at)=?3 AND consent_notified_at IS NULL)",params![id,revision,at],|r|r.get(0))
}

fn record_provider_consent_notice_conn(
    conn: &Connection,
    expected: &AskRequest,
    text: &str,
    now: i64,
) -> rusqlite::Result<Option<CoreNoticeOutcome>> {
    let Some(ask) = crate::ask::get_ask_conn(conn, &expected.request_id)? else {
        return Ok(None);
    };
    if ask.purpose != AskPurpose::ProviderConsent
        || ask.asker_session_id != expected.asker_session_id
        || ask.question != expected.question
        || ask.options != expected.options
        || ask.answer != expected.answer
        || provider_resolution_at(&ask) != provider_resolution_at(expected)
    {
        return Ok(None);
    }
    let Some(at) = provider_resolution_at(&ask) else {
        return Ok(None);
    };
    let (revision,notified,operator):(i64,Option<i64>,bool)=conn.query_row("SELECT revision,consent_notified_at,operator_dismissed FROM ask_requests WHERE request_id=?1",[&ask.request_id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?;
    if notified.is_some() {
        return Ok(None);
    }
    let old_id = format!("consent-notice-{}", ask.request_id);
    let old:Option<(String,String,Option<i64>,Option<i64>)>=conn.query_row("SELECT status,payload_json,host_queued_at,settled_at FROM effect_intent WHERE effect_id=?1",[&old_id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).optional()?;
    if let Some((status, _, _, settled)) = &old {
        if status == "completed" {
            conn.execute("UPDATE ask_requests SET consent_notified_at=COALESCE(consent_notified_at,?2) WHERE request_id=?1",params![ask.request_id,settled.unwrap_or(now)])?;
            conn.execute("UPDATE inbox_item SET state='retired',retired_reason='obsolete',terminal_at_ms=?2 WHERE state='pending'
                AND json_extract(source_json,'$.provider_consent_notice')=1 AND json_extract(source_json,'$.key')=?1",params![ask.request_id,now])?;
            return Ok(None);
        }
    }
    if old.is_none()
        && (ask.asked_at < now.saturating_sub(PROVIDER_CONSENT_MAX_AGE_MS)
            || (ask.canceled_at.is_none()
                && ask.auto_proceeded_at.is_none()
                && ask.consumed_at.is_none()
                && at > now.saturating_sub(PROVIDER_CONSENT_GRACE_MS)))
    {
        return Ok(None);
    }
    let Some(recipient) = target(conn, &ask, false)? else {
        return unresolved(conn, "user_answer", &ask.request_id, now).map(Some);
    };
    let logical = format!("provider_consent:{}:r{revision}:{at}", ask.request_id);
    let prior:Option<String>=conn.query_row("SELECT item_id FROM inbox_item WHERE json_extract(source_json,'$.provider_consent_notice')=1
        AND json_extract(source_json,'$.key')=?1 AND json_extract(source_json,'$.revision')=?2
        AND json_extract(source_json,'$.provider_consent_resolution_at')=?3 ORDER BY insert_seq DESC LIMIT 1",params![ask.request_id,revision,at],|r|r.get(0)).optional()?;
    if let Some(item_id) = prior {
        // The landing records the notice. If that mark is missing while the
        // item has landed, restore it from the item, so eligibility stops.
        conn.execute(
            "UPDATE ask_requests SET consent_notified_at=COALESCE(consent_notified_at,
                (SELECT terminal_at_ms FROM inbox_item WHERE item_id=?2 AND state='landed'))
            WHERE request_id=?1",
            params![ask.request_id, item_id],
        )?;
        if old.is_some() {
            let linked:bool=conn.query_row("SELECT EXISTS(SELECT 1 FROM inbox_item WHERE item_id=?1 AND
                (legacy_effect_id=?2 OR EXISTS(SELECT 1 FROM json_each(source_json,'$.legacy_effect_ids') WHERE value=?2)))",params![item_id,old_id],|r|r.get(0))?;
            if !linked {
                link_legacy_unit(conn, &item_id, &old_id, &logical)?;
            }
        }
        return Ok(Some(CoreNoticeOutcome::Inserted {
            item_id,
            target: recipient,
            excerpt: false,
        }));
    }
    let person = operator || ask.answered_by.is_some();
    let family = if person {
        "user_answer"
    } else {
        "ask_auto_resolved"
    };
    // A close nobody answered (the carrier's expiry) is a known core-authored
    // resolution and keeps its composed outcome text. Only an answer whose
    // resolver was never recorded is an unknown legacy outcome.
    let expired = !person && ask.answered_at.is_none() && ask.canceled_at.is_some();
    let unknown = !person && !expired;
    let unwrapped = text
        .strip_prefix("<system-reminder>\n")
        .and_then(|s| s.strip_suffix("\n</system-reminder>"))
        .unwrap_or(text);
    let body = if unknown {
        format!("{ASK_AUTO_RESOLVED_DESCRIPTION}\n\nYour consent request {} has a settled legacy outcome whose resolver was not recorded. This is not evidence of a person's answer.\nQuestion: {}\nRecorded outcome data: {}\nNext: check the tool's reply before deciding whether to retry.",ask.request_id,ask.question,serde_json::to_string(&ask.answer).expect("answer serializes"))
    } else if expired {
        format!("{ASK_AUTO_RESOLVED_DESCRIPTION}\n\n{unwrapped}")
    } else if operator {
        format!("Your consent request {} was dismissed by the user.\nQuestion: {}\nNothing was allowed by the dismissal; check the tool's reply before retrying.",ask.request_id,ask.question)
    } else {
        unwrapped.to_owned()
    };
    let mut source = json!({"key":ask.request_id,"revision":revision,"provider_consent_notice":true,"provider_consent_resolution_at":at,
        "resolution_kind":if unknown{Some("unknown_legacy")}else if expired{Some("expired")}else{None},"full_text":body,
        "currentness":{"kind":"provider_consent_notice","request_id":ask.request_id,"revision":revision,"at":at}});
    if old.is_some() {
        source["legacy_unit"] = json!(old_id);
        source["legacy_logical_unit"] = json!(logical);
        source["legacy_effect_ids"] = json!([old_id]);
    }
    let result = insert_notice(
        conn,
        family,
        format!("{family}:{logical}"),
        &recipient,
        body,
        source,
        None,
        now,
    )?;
    if let CoreNoticeOutcome::Inserted { ref item_id, .. } = result {
        if old.is_some() {
            conn.execute(
                "UPDATE inbox_item SET legacy_effect_id=?2 WHERE item_id=?1",
                params![item_id, old_id],
            )?;
        }
    }
    Ok(Some(result))
}

pub(crate) fn unresolved(
    conn: &Connection,
    family: &str,
    key: &str,
    now: i64,
) -> rusqlite::Result<CoreNoticeOutcome> {
    tracing::error!(
        family,
        key,
        "the notice has no unambiguous inbox target; its source still commits"
    );
    conn.execute(
        "INSERT INTO inbox_alarm(kind,created_at_ms) VALUES(?1,?2)",
        params![format!("{family}_parent_not_found"), now],
    )?;
    Ok(CoreNoticeOutcome::Unresolved {
        reason: "parent_not_found",
    })
}

pub(crate) fn insert_notice(
    conn: &Connection,
    family: &'static str,
    key: String,
    target: &InboxTarget,
    text: String,
    mut source: Value,
    replace_key: Option<String>,
    now: i64,
) -> rusqlite::Result<CoreNoticeOutcome> {
    if source.get("full_text").is_none() {
        source["full_text"] = json!(text);
    }
    let full_hash = full_source_hash(&source["full_text"], &source["file_parts"])?;
    let prepared = prepare_notice(family, key, text, source, replace_key, full_hash);
    insert_prepared_notice(conn, family, target, prepared, now, None)
}

fn full_source_hash(text: &Value, files: &Value) -> rusqlite::Result<String> {
    Ok(format!(
        "{:x}",
        Sha256::digest(
            serde_jcs::to_vec(&json!({"text":text,"files":files}))
                .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?
        )
    ))
}

struct PreparedNotice {
    wire: cortexkit_role_agent_inbox::post::Notice,
    excerpt: bool,
    context: InboxContext,
    template: Option<&'static str>,
    parent_principal: Option<String>,
}

fn prepare_notice(
    family: &'static str,
    key: String,
    text: String,
    source: Value,
    replace_key: Option<String>,
    full_hash: String,
) -> PreparedNotice {
    let permission_body = source.get("permission_body").map(|body| {
        let fields = [
            "outcome",
            "answered_by",
            "note",
            "requester",
            "choice_id",
            "choice_label",
        ]
        .into_iter()
        .filter_map(|key| {
            body["fields"]
                .get(key)
                .map(|value| (key.to_owned(), value.clone()))
        })
        .collect::<Map<_, _>>();
        json!({"elicitation_id":body["elicitation_id"],"purpose":body["purpose"],"fields":fields})
    });
    let mut slots = Map::new();
    if let Some(body) = permission_body.as_ref() {
        slots.insert("permission_body".into(), body.clone());
    }
    let review_answer = source
        .get("review_answer")
        .and_then(Value::as_object)
        .filter(|_| family == "user_answer")
        .cloned();
    if let Some(review_answer) = review_answer.as_ref() {
        slots.extend(review_answer.clone());
    }
    if family == "user_message" {
        slots.insert(
            "attachment_names".into(),
            json!(source["file_parts"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|part| part["filename"].as_str())
                .collect::<Vec<_>>()),
        );
    }
    let notice = CoreNotice {
        family,
        idempotency_key: key,
        text,
        read_more: "inbox action read with this item's item_id".into(),
        source: source.clone(),
        template: if family == "user_message" {
            Some("user_message.input.v1")
        } else if review_answer.is_some() {
            Some("user_answer.answer.v1")
        } else {
            permission_body.as_ref().map(|_| {
                if family == "ask_auto_resolved" {
                    "ask_auto_resolved.notice.v1"
                } else {
                    "user_answer.answer.v1"
                }
            })
        },
        slots,
        replace_key: None,
        attention: Attention::Wake,
    };
    let mut data = Map::from_iter([("full_source_hash".into(), json!(full_hash))]);
    if let Some(files) = source.get("file_parts") {
        data.insert("file_parts".into(), files.clone());
    }
    let (mut wire, mut excerpt) = adopt_a::bounded_notice_with_data(&notice, Some(data));
    wire.replace_key = replace_key;
    // Leave room for the replacement key in the compact JSON size limit.
    if cortexkit_role_agent_inbox::post::check_notice_len(&wire).is_err() {
        excerpt = true;
        if let cortexkit_role_agent_inbox::post::Content::Text(content) = &mut wire.content {
            let mut keep = content.text.len().saturating_sub(512);
            while !content.text.is_char_boundary(keep) {
                keep -= 1;
            }
            content.text.truncate(keep);
            content
                .text
                .push_str("\n[Read the full source with ask.get or work(show).]");
        }
    }
    let parent_principal = source["parent_principal"].as_str().map(str::to_owned);
    let legacy_adoption = source["legacy_unit"].is_string();
    let supervisor = source["supervisor_agent_id"].as_str().map(str::to_owned);
    let context = if let Some(supervisor) = supervisor.filter(|_| family == "user_answer") {
        InboxContext::supervisor_answer(&supervisor, source)
    } else if matches!(
        family,
        "user_answer" | "user_clarification" | "user_message"
    ) {
        InboxContext::user_input(family, source)
    } else if family == "parent_answer_to_worker" {
        InboxContext::parent_answer(
            parent_principal.as_deref().unwrap_or("legacy-parent"),
            source,
        )
    } else {
        InboxContext::core(family, Attention::Wake).with_source(source, false)
    };
    let context = if legacy_adoption {
        context.for_legacy_adoption()
    } else {
        context
    };
    PreparedNotice {
        wire,
        excerpt,
        context,
        template: notice.template,
        parent_principal,
    }
}

fn insert_prepared_notice(
    conn: &Connection,
    family: &'static str,
    target: &InboxTarget,
    prepared: PreparedNotice,
    now: i64,
    encoding: Option<NoticeEncoding>,
) -> rusqlite::Result<CoreNoticeOutcome> {
    let PreparedNotice {
        wire,
        excerpt,
        context,
        template,
        parent_principal,
    } = prepared;
    let principals = [
        "core",
        "user",
        parent_principal.as_deref().unwrap_or("legacy-parent"),
    ];
    let template = template.map(|id| super::InboxTemplate {
        id,
        principals: &principals,
    });
    match insert_tx_with_encoding(
        conn,
        &context,
        target,
        &wire,
        template.as_slice(),
        now,
        encoding,
    )? {
        Ok((reply, crossed_limit)) => {
            if crossed_limit {
                conn.execute(
                    "INSERT INTO inbox_alarm(kind,created_at_ms) VALUES(?1,?2)",
                    params![format!("{family}_pending_over_limit"), now],
                )?;
            }
            Ok(CoreNoticeOutcome::Inserted {
                item_id: reply.item_id.unwrap_or_default(),
                target: target.clone(),
                excerpt,
            })
        }
        Err(refusal) => {
            let code = refusal.code.as_str().to_owned();
            // A core status about a finished worker's ask is no longer useful.
            // Refusing it is normal during the boot sweep, not a delivery fault.
            if family == "ask_auto_resolved" && code == "target_terminal" {
                return Ok(CoreNoticeOutcome::Refused { code });
            }
            let (target_kind, target_id) = super::target_parts(target);
            let first = conn.execute(
                "INSERT OR IGNORE INTO inbox_ask_notice_refusal(target_kind,target_id,family) VALUES(?1,?2,?3)",
                params![target_kind, target_id, family],
            )? > 0;
            if first {
                tracing::error!(
                    family,
                    code,
                    target_kind,
                    target_id,
                    "inbox refused an ask notice; its producer still commits"
                );
            }
            conn.execute(
                "INSERT INTO inbox_alarm(kind,item_id,created_at_ms) VALUES(?1,NULL,?2)",
                params![format!("{family}_refused_{code}"), now],
            )?;
            Ok(CoreNoticeOutcome::Refused { code })
        }
    }
}

/// Cingulate's authenticated notice handler calls this only after validating
/// the asking scope. The receipt is the source; its prose is not authority.
pub(crate) fn record_permission_result_conn(
    conn: &Connection,
    id: &str,
    purpose: &str,
    body: &str,
    now: i64,
    adopting: bool,
) -> rusqlite::Result<Option<CoreNoticeOutcome>> {
    if !matches!(purpose, "settled" | "consent_answered") {
        return Ok(None);
    }
    // User-card lifecycle settlements only retract phone banners. The separate
    // consent_answered notice still carries the card's result to its agent.
    if id.starts_with("el_") && purpose == "settled" {
        conn.execute(
            "UPDATE tool_permission_notice SET delivered=1 WHERE elicitation_id=?1 AND purpose=?2
             AND round=COALESCE(json_extract(?3,'$.round'),0)",
            params![id, purpose, body],
        )?;
        return Ok(None);
    }
    let value: Value = serde_json::from_str(body)
        .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
    let scope = value["asker"]["scope_ref"].as_str().unwrap_or("");
    let epoch = value["asker"]["scope_epoch"].as_u64().unwrap_or(0);
    let seat: Option<Option<String>> = conn
        .query_row(
            "SELECT attempt_session FROM session_scope
             WHERE scope_ref=?1 AND kind='worker' AND task_id IS NULL",
            [scope],
            |row| row.get(0),
        )
        .optional()?;
    if let Some(attempt_session) = seat {
        // An in-time permission answer returns through the seat's blocked call;
        // later scope grants apply to subsequent calls. Do not inject a new
        // message into the consult runtime's frozen turns, even on recovery
        // after the seat's scope has ended or advanced to another epoch.
        let retired = conn.execute(
            "UPDATE tool_permission_notice SET delivered=1
             WHERE elicitation_id=?1 AND purpose=?2 AND delivered=0
             AND round=COALESCE(json_extract(?3,'$.round'),0)",
            params![id, purpose, body],
        )?;
        if retired > 0 {
            tracing::info!(
                action = "retire_seat_permission_result",
                elicitation_id = id,
                purpose,
                asker_scope_ref = scope,
                asker_attempt_session = ?attempt_session,
                "A model seat's permission result was recorded without an inbox message; the seat's waiting call or its scope grant carries the answer"
            );
        }
        return Ok(None);
    }
    let row: Option<(String, Option<String>, Option<String>)> = conn
        .query_row(
            "SELECT kind,agent_id,task_id FROM session_scope s
             WHERE scope_ref=?1 AND scope_epoch=?2 AND removed_at IS NULL
               AND (s.task_id IS NULL OR EXISTS(SELECT 1 FROM manager_task t
                 WHERE t.background_task_id=s.task_id AND t.finalized_at IS NULL
                   AND COALESCE(t.task_state,t.status_snapshot)
                       IN ('running','starting','detached_running','detached_pending')))",
            params![scope, crate::sql_int::bind(epoch)?],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?;
    let recipient = match row {
        Some((kind, Some(agent), _)) if kind == "head" => InboxTarget::Head(agent),
        Some((kind, _, Some(task))) if kind == "worker" => InboxTarget::Worker(task),
        undeliverable => {
            // No session can receive this result at the recorded epoch. Clear
            // the receipt so recovery stops retrying it and retention can
            // prune any retired inbox item it was pinning.
            let retired = conn.execute(
                "UPDATE tool_permission_notice SET delivered=1
                 WHERE elicitation_id=?1 AND purpose=?2 AND delivered=0
                 AND round=COALESCE(json_extract(?3,'$.round'),0)",
                params![id, purpose, body],
            )?;
            if retired > 0 {
                let kind = undeliverable.as_ref().map(|(kind, _, _)| kind.as_str());
                tracing::info!(
                    action = "retire_permission_result",
                    reason = if kind.is_some() {
                        "asker_scope_has_no_inbox_target"
                    } else {
                        "asker_scope_not_live_at_recorded_epoch"
                    },
                    elicitation_id = id,
                    purpose,
                    round = value["round"].as_u64().unwrap_or(0),
                    asker_scope_ref = scope,
                    asker_scope_epoch = epoch,
                    asker_scope_kind = ?kind,
                    "Recorded a permission result without delivery because the asker's scope has no inbox target at the recorded epoch"
                );
            }
            return Ok(None);
        }
    };
    let exempt = (purpose == "consent_answered" && value["fields"]["outcome"] == "answered")
        || value["fields"]["answered_by"] == "user";
    let parent_answer = matches!(recipient, InboxTarget::Worker(_))
        && matches!(
            value["fields"]["answered_by"].as_str(),
            Some("head" | "parent")
        );
    let family = if exempt {
        "user_answer"
    } else if parent_answer {
        "parent_answer_to_worker"
    } else {
        "ask_auto_resolved"
    };
    let parent_principal = if parent_answer {
        if let InboxTarget::Worker(task) = &recipient {
            let session: Option<String> = conn
                .query_row(
                    "SELECT parent_session_id FROM manager_task WHERE background_task_id=?1",
                    [task],
                    |r| r.get(0),
                )
                .optional()?
                .flatten();
            match session
                .map(|session| super::resolve_session_target_tx(conn, Some(task), &session))
                .transpose()?
            {
                Some(Ok(InboxTarget::Head(id) | InboxTarget::Worker(id))) => Some(id),
                _ => None,
            }
        } else {
            None
        }
    } else {
        None
    };
    if purpose == "consent_answered" {
        if let Some(item) = super::adopt_b_consent::unit(conn, "cingulate", id, &recipient)? {
            super::adopt_b_consent::link_permission(
                conn,
                &item,
                id,
                purpose,
                value["round"].as_u64().unwrap_or(0),
            )?;
            return Ok(Some(CoreNoticeOutcome::Inserted {
                item_id: item.item_id,
                target: recipient,
                excerpt: false,
            }));
        }
    }
    insert_notice(conn, family, format!("permission:{purpose}:{id}"), &recipient, String::new(), json!({"key":id,"permission_purpose":purpose,"permission_body":value,"parent_principal":parent_principal.unwrap_or_else(||format!("parent-scope:{scope}")),
        "legacy_unit":if adopting{Some(format!("permission:{purpose}:{id}"))}else{None},
        "consent_provider":if purpose=="consent_answered"{Some("cingulate")}else{None},"consent_id":if purpose=="consent_answered"{Some(id)}else{None},
        "currentness":{"kind":"permission_result","elicitation_id":id,"purpose":purpose,"scope_ref":scope,"scope_epoch":epoch}}), None, now).map(Some)
}

pub(crate) fn permission_current(
    conn: &Connection,
    id: &str,
    purpose: &str,
    scope: &str,
    epoch: u64,
    round: u64,
) -> rusqlite::Result<bool> {
    conn.query_row("SELECT EXISTS(SELECT 1 FROM tool_permission_notice n JOIN session_scope s ON s.scope_ref=?3
        WHERE n.elicitation_id=?1 AND n.purpose=?2 AND n.round=?5 AND n.delivered=0 AND s.scope_epoch=?4 AND s.removed_at IS NULL)",params![id,purpose,scope,crate::sql_int::bind(epoch)?,crate::sql_int::bind(round)?],|r|r.get(0))
}

pub(crate) fn legacy_outcome(
    conn: &Connection,
    item: &super::InboxItem,
) -> rusqlite::Result<super::AdoptionOutcome> {
    use super::AdoptionOutcome::{Delivered, Other, RetiredWithoutPresentation};
    let ids = item.source["legacy_effect_ids"]
        .as_array()
        .map(|ids| {
            ids.iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect::<Vec<_>>()
        })
        .unwrap_or_else(|| item.legacy_effect_id.iter().cloned().collect());
    if ids.is_empty() {
        return Ok(Other);
    }
    let mut all_unsent = true;
    for id in ids {
        let row:Option<(String,Option<String>,Option<i64>,Option<i64>)>=conn.query_row("SELECT status,error_code,settled_at,next_reconcile_at FROM effect_intent WHERE effect_id=?1",[&id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).optional()?;
        if row
            .as_ref()
            .is_some_and(|(status, _, _, _)| status != "completed")
            && legacy_queue_owned(conn, &id)?
        {
            all_unsent = false;
            continue;
        }
        if row.as_ref().is_some_and(|(status,_,_,_)|status=="not_sent") && conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM effect_intent WHERE effect_id=?1 AND (host_queued_at IS NOT NULL
              OR json_type(CASE WHEN json_valid(payload_json) THEN payload_json ELSE '{}' END,'$.plugin_turn_delivery') IS NOT NULL
              OR json_type(CASE WHEN json_valid(payload_json) THEN payload_json ELSE '{}' END,'$.plugin_delivery_generation') IS NOT NULL))",
            [&id],|r|r.get::<_,bool>(0))? {all_unsent=false;continue;}
        match row {
            Some((status, _, _, _)) if status == "completed" => return Ok(Delivered),
            Some((status, _, Some(_), None)) if status == "not_sent" => {}
            Some((status, error, _, _))
                if matches!(status.as_str(), "terminal" | "superseded")
                    && error.as_deref() != Some("undelivered_reconcile_exhausted") => {}
            _ => all_unsent = false,
        }
    }
    Ok(if all_unsent {
        RetiredWithoutPresentation
    } else {
        Other
    })
}

/// Whether a manager task's substrate run state (`COALESCE(t.substrate_run_scan_json,t.substrate_run_json)`) lists
/// send `?1` as queued, unknown or a pending steer. It reads the JSON of the
/// one or two tasks the queries below found by key, never a table's worth.
macro_rules! task_queues_send {
    () => {
        "(EXISTS(SELECT 1 FROM json_each(CASE WHEN json_valid(COALESCE(t.substrate_run_scan_json,t.substrate_run_json)) THEN COALESCE(t.substrate_run_scan_json,t.substrate_run_json) ELSE '{}' END,'$.queued_send_ids') q WHERE q.value=?1)
          OR EXISTS(SELECT 1 FROM json_each(CASE WHEN json_valid(COALESCE(t.substrate_run_scan_json,t.substrate_run_json)) THEN COALESCE(t.substrate_run_scan_json,t.substrate_run_json) ELSE '{}' END,'$.unknown_send_ids') q WHERE q.value=?1)
          OR EXISTS(SELECT 1 FROM json_tree(CASE WHEN json_valid(COALESCE(t.substrate_run_scan_json,t.substrate_run_json)) THEN COALESCE(t.substrate_run_scan_json,t.substrate_run_json) ELSE '{}' END,'$.pending_steers') q
              WHERE q.key IN ('effect_id','send_id') AND q.value=?1))"
    };
}

/// Whether legacy intent `?1` is queued in the worker run of its task or of
/// its target session. Two key lookups (task id, session id) instead of one
/// join on either, which no index serves.
pub(crate) const LEGACY_QUEUE_OWNED_SQL: &str = concat!(
    "SELECT EXISTS(SELECT 1 FROM effect_intent e JOIN manager_task t ON t.background_task_id=e.task_id
        WHERE e.effect_id=?1 AND ",
    task_queues_send!(),
    ") OR EXISTS(SELECT 1 FROM effect_intent e JOIN manager_task t ON t.session_id=e.target_session
        WHERE e.effect_id=?1 AND ",
    task_queues_send!(),
    ")"
);

fn legacy_queue_owned(conn: &Connection, effect: &str) -> rusqlite::Result<bool> {
    conn.query_row(LEGACY_QUEUE_OWNED_SQL, [effect], |r| r.get(0))
}

fn link_legacy_unit(
    conn: &Connection,
    item: &str,
    effect: &str,
    logical: &str,
) -> rusqlite::Result<()> {
    conn.execute("UPDATE inbox_item SET source_json=json_insert(source_json,'$.legacy_effect_ids',json('[]'),
        '$.legacy_logical_unit',?3,'$.legacy_unit',?2) WHERE item_id=?1",params![item,effect,logical])?;
    conn.execute("UPDATE inbox_item SET source_json=json_insert(source_json,'$.legacy_effect_ids[#]',?2),
        legacy_effect_id=CASE WHEN state IN ('pending','retired') THEN ?2 ELSE COALESCE(legacy_effect_id,?2) END,
        retired_reason=CASE WHEN state IN ('pending','retired') THEN NULL ELSE retired_reason END,
        terminal_at_ms=CASE WHEN state IN ('pending','retired') THEN NULL ELSE terminal_at_ms END,
        notice_state=CASE WHEN state IN ('pending','retired') THEN 'named' ELSE notice_state END,
        state=CASE WHEN state IN ('pending','retired') THEN 'unconfirmed' ELSE state END WHERE item_id=?1",params![item,effect])?;
    Ok(())
}

fn return_adopted(tx: &Transaction<'_>, id: &str, now: i64) -> rusqlite::Result<()> {
    let item = super::load_item(tx, id)?.ok_or(rusqlite::Error::QueryReturnedNoRows)?;
    let (kind, target) = super::target_parts(&item.target);
    // Import order is old-to-new. Only an older imported pending edition may
    // be replaced here; a native inbox edition predates this import but is newer.
    tx.execute("UPDATE inbox_item SET state='retired',retired_reason='replaced',terminal_at_ms=?8
        WHERE item_id<>?1 AND principal=?2 AND delegated_source=?3 AND target_kind=?4 AND target_id=?5
        AND replace_key=?6 AND insert_seq<?7 AND state='pending'
        AND (legacy_effect_id IS NOT NULL OR json_extract(source_json,'$.legacy_unit') IS NOT NULL)",
        params![id,item.principal,item.delegated_source,kind,target,item.notice.replace_key,item.insert_seq,now])?;
    super::attempt::unsent(tx, &item, &super::ReturnCause::Unblocked, now)
}

fn recover_permission(
    tx: &Transaction<'_>,
    id: &str,
    purpose: &str,
    body: &str,
    now: i64,
) -> rusqlite::Result<(Option<CoreNoticeOutcome>, bool)> {
    let result = record_permission_result_conn(tx, id, purpose, body, now, true)?;
    let Some(CoreNoticeOutcome::Inserted { item_id, .. }) = &result else {
        return Ok((result, false));
    };
    let item = super::load_item(tx, item_id)?.ok_or(rusqlite::Error::QueryReturnedNoRows)?;
    if item.state != cortexkit_role_agent_inbox::read::ItemState::Unconfirmed
        || item.legacy_effect_id.is_some()
        || !item.source["legacy_unit"].is_string()
    {
        if matches!(
            item.state,
            cortexkit_role_agent_inbox::read::ItemState::Retired
                | cortexkit_role_agent_inbox::read::ItemState::Landed
        ) {
            tx.execute("UPDATE tool_permission_notice SET delivered=1 WHERE elicitation_id=?1 AND purpose=?2 AND round=COALESCE(json_extract(?3,'$.round'),0)",params![id,purpose,body])?;
        }
        return Ok((result, false));
    }
    let effect = if purpose == "consent_answered" {
        format!("consent-answered-{id}")
    } else {
        format!("tool-permission-settled-{id}")
    };
    let exists: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM effect_intent WHERE effect_id=?1)",
        [&effect],
        |r| r.get(0),
    )?;
    if exists {
        let value: Value = serde_json::from_str(body)
            .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
        let expected: Option<(String, String, String)> = tx
            .query_row(
                "SELECT kind,harness,bound_session FROM session_scope WHERE scope_ref=?1",
                [value["asker"]["scope_ref"].as_str().unwrap_or("")],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()?;
        let expected = expected.and_then(|(kind, harness, session)| {
            if kind == "head" {
                session
                    .strip_prefix(&format!("{harness}:"))
                    .map(str::to_owned)
            } else {
                Some(session)
            }
        });
        tx.execute("UPDATE inbox_item SET legacy_effect_id=?2,source_json=json_set(source_json,'$.legacy_effect_ids',json_array(?2),'$.legacy_target_session',?3)
            WHERE item_id=?1",params![item_id,effect,expected])?;
    } else {
        return_adopted(tx, item_id, now)?;
    }
    Ok((result, true))
}

pub(crate) fn target(
    conn: &Connection,
    ask: &AskRequest,
    parent: bool,
) -> rusqlite::Result<Option<InboxTarget>> {
    if !parent && ask.recipient_kind.is_head_ask() {
        let bound: Option<String> = conn.query_row(
            "SELECT head_agent_id FROM ask_requests WHERE request_id=?1",
            [&ask.request_id],
            |r| r.get(0),
        )?;
        if let Some(head) = bound {
            let valid: bool = conn.query_row(
                &format!(
                    "SELECT EXISTS(SELECT 1 FROM agent WHERE agent_id=?1 AND {})",
                    super::HEAD_ROLE_SQL
                ),
                [&head],
                |r| r.get(0),
            )?;
            return Ok(valid.then_some(InboxTarget::Head(head)));
        }
    }
    let session = if parent {
        ask.parent_session_id.as_deref()
    } else {
        Some(ask.asker_session_id.as_str())
    };
    let Some(session) = session else {
        return Ok(None);
    };
    // For an answer, the task is the recipient, not a child whose parent is
    // being resolved. A consult-owned ask has no worker task to deliver to.
    if !parent && ask.recipient_kind == AskRecipientKind::ParentSession {
        return Ok(conn.query_row(
            "SELECT background_task_id FROM manager_task WHERE background_task_id=?1 AND session_id=?2",
            params![ask.task_id, session], |r| r.get::<_, String>(0),
        ).optional()?.map(InboxTarget::Worker));
    }
    Ok(super::resolve_session_target_tx(
        conn,
        if parent { ask.task_id.as_deref() } else { None },
        session,
    )?
    .ok())
}

pub(crate) fn record_ask_wake_conn(
    conn: &Connection,
    ask: &AskRequest,
    now: i64,
    reminder: bool,
) -> rusqlite::Result<Option<CoreNoticeOutcome>> {
    record_ask_wake_with_body_conn(conn, ask, now, reminder, None)
}

pub(crate) fn ask_wake_work_item(
    conn: &Connection,
    task_id: Option<&str>,
) -> rusqlite::Result<Option<String>> {
    conn.query_row("SELECT work_item_id FROM work_item_executions WHERE background_task_id=?1 AND adoption_state IS NULL ORDER BY created_at,id LIMIT 1",
        [task_id],|r|r.get(0)).optional()
}

pub(crate) fn record_ask_wake_with_body_conn(
    conn: &Connection,
    ask: &AskRequest,
    now: i64,
    reminder: bool,
    prepared: Option<PreparedAskWake>,
) -> rusqlite::Result<Option<CoreNoticeOutcome>> {
    if ask.recipient_kind != AskRecipientKind::ParentSession
        || ask.answered_at.is_some()
        || ask.canceled_at.is_some()
        || ask.auto_proceeded_at.is_some()
        || ask.consumed_at.is_some()
        || (ask.purpose == AskPurpose::ToolPermission
            // The card of a Fonso's own tool call waits for the person and has no parent to wake.
            && (!ask.blocking || (ask.parent_session_id.is_none() && ask.task_id.is_none())))
    {
        return Ok(None);
    }
    let Some(target) = target(conn, ask, true)? else {
        return unresolved(conn, "ask_wake", &ask.request_id, now).map(Some);
    };
    let state = crate::ask::ask_reminder_state_conn(conn, &ask.request_id)?.unwrap();
    let explained: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM inbox_item WHERE family='ask_wake'
        AND json_extract(source_json,'$.key')=?1 AND json_extract(source_json,'$.revision')=?2
        AND json_extract(source_json,'$.permission_unanswerable')=1) OR EXISTS(SELECT 1 FROM effect_intent WHERE effect_id='permission-unanswerable-'||?1 AND status IN ('completed','sent_pending','outcome_unknown','waiting_on_run'))",
        params![ask.request_id, state.revision],
        |r| r.get(0),
    )?;
    if explained {
        return Ok(None);
    }
    let thread = if prepared.is_some() {
        debug_assert!(!reminder && state.revision == 1);
        Vec::new()
    } else {
        crate::ask::ask_extras_conn(conn, &ask.request_id)?
            .unwrap_or_default()
            .thread
    };
    let thread_revision = thread.len();
    let occupied:Option<String>=conn.query_row("SELECT item_id FROM inbox_item WHERE json_extract(source_json,'$.key')=?1
        AND json_extract(source_json,'$.revision')=?2 AND state IN ('pending','in_flight','unconfirmed')
        AND COALESCE(json_extract(source_json,'$.currentness.thread_revision'),0)=?4
        AND family=CASE WHEN ?3 THEN 'ask_wake' ELSE 'parent_question_reminder' END ORDER BY insert_seq LIMIT 1",
        params![ask.request_id,state.revision,reminder,crate::sql_int::bind(thread_revision)?],|r|r.get(0)).optional()?;
    if let Some(item_id) = occupied {
        return Ok(Some(CoreNoticeOutcome::Inserted {
            item_id,
            target,
            excerpt: false,
        }));
    }
    let legacy_owns: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM inbox_item WHERE legacy_effect_id IS NOT NULL
        AND json_extract(source_json,'$.key')=?1 AND state='unconfirmed'
         AND json_extract(source_json,'$.revision')=?2 AND COALESCE(json_extract(source_json,'$.currentness.thread_revision'),0)=?3)",
        params![ask.request_id, state.revision,crate::sql_int::bind(thread_revision)?],
        |r| r.get(0),
    )?;
    if legacy_owns {
        return Ok(None);
    }
    let family = if reminder {
        "parent_question_reminder"
    } else {
        "ask_wake"
    };
    if let Some(prepared) = prepared {
        return insert_prepared_notice(
            conn,
            family,
            &target,
            prepared.notice,
            now,
            Some(prepared.encoding),
        )
        .map(Some);
    }
    let work = ask_wake_work_item(conn, ask.task_id.as_deref())?;
    let thread_text = thread
        .last()
        .map(|entry| {
            format!(
                "\n\nAdditional clarification from the asker:\n{}",
                entry.text
            )
        })
        .unwrap_or_default();
    let notice = WorkerQuestion::from(ask).prepare_wake_notice(
        work.as_deref(),
        state.revision,
        thread_revision,
        &thread_text,
        reminder.then_some(now),
    )?;
    insert_prepared_notice(conn, family, &target, notice, now, None).map(Some)
}

pub(crate) struct WorkerQuestion<'a> {
    pub(crate) request_id: &'a str,
    pub(crate) task_id: Option<&'a str>,
    pub(crate) purpose: AskPurpose,
    pub(crate) question: &'a str,
    pub(crate) context: Option<&'a str>,
    pub(crate) why_it_matters: Option<&'a str>,
    pub(crate) options: &'a Option<Vec<prefrontal_core::ask::types::AskOption>>,
    pub(crate) default_decision: Option<&'a str>,
    pub(crate) refs: Option<&'a [String]>,
    pub(crate) scope: Option<&'a str>,
}

impl<'a> From<&'a AskRequest> for WorkerQuestion<'a> {
    fn from(ask: &'a AskRequest) -> Self {
        Self {
            request_id: &ask.request_id,
            task_id: ask.task_id.as_deref(),
            purpose: ask.purpose,
            question: &ask.question,
            context: ask.context.as_deref(),
            why_it_matters: ask.why_it_matters.as_deref(),
            options: &ask.options,
            default_decision: ask.default_decision.as_deref(),
            refs: ask.refs.as_deref(),
            scope: ask.scope.as_deref(),
        }
    }
}

pub(crate) struct PreparedAskWake {
    notice: PreparedNotice,
    encoding: NoticeEncoding,
}

#[cfg(test)]
thread_local! {
    pub(crate) static ASK_WAKE_PREPARATION_WRITER_HELD: std::cell::RefCell<Vec<bool>> = const { std::cell::RefCell::new(Vec::new()) };
}

impl WorkerQuestion<'_> {
    pub(crate) fn prepare_initial_wake(
        &self,
        work: Option<&str>,
    ) -> rusqlite::Result<PreparedAskWake> {
        let notice = self.prepare_wake_notice(work, 1, 0, "", None)?;
        let encoding = NoticeEncoding::new(&notice.context, &notice.wire)?;
        Ok(PreparedAskWake { notice, encoding })
    }

    fn prepare_wake_notice(
        &self,
        work: Option<&str>,
        revision: i64,
        thread_revision: usize,
        thread_text: &str,
        reminder_at: Option<i64>,
    ) -> rusqlite::Result<PreparedNotice> {
        #[cfg(test)]
        ASK_WAKE_PREPARATION_WRITER_HELD.with(|holds| {
            holds
                .borrow_mut()
                .push(crate::access_timing::AccessTiming::writer_is_held());
        });
        let id = self.request_id;
        let family = if reminder_at.is_some() {
            "parent_question_reminder"
        } else {
            "ask_wake"
        };
        let edition = reminder_at.map(|now| format!(":{now}")).unwrap_or_default();
        let framing = crate::effects::ask_framing_key(
            revision,
            self.question,
            self.options,
            self.default_decision,
        );
        let key = format!("{family}:{id}:r{revision}:thread{thread_revision}:{framing}{edition}");
        let action = work.or(self.task_id).unwrap_or(self.request_id);
        let text = render_worker_question_body(self, action, thread_text, reminder_at.is_some());
        let full_text = Value::String(format!("{text}\n\nFull original ask data:\n{}", serde_json::to_string_pretty(&json!({
            "question":self.question,"context":self.context,"why_it_matters":self.why_it_matters,"options":self.options,
            "default_decision":self.default_decision,"refs":self.refs,"scope":self.scope})).expect("ask content serializes")));
        let full_hash = full_source_hash(&full_text, &Value::Null)?;
        let mut source = json!({"key":id, "revision":revision, "framing_key":framing, "full_text":null,
            "currentness":{"kind":"ask", "request_id":id, "revision":revision, "thread_revision":thread_revision, "answered":false}});
        source["full_text"] = full_text;
        Ok(prepare_notice(
            family,
            key,
            text,
            source,
            Some(format!("{family}:{id}")),
            full_hash,
        ))
    }
}

/// The question a producer composes, rendered from an ask that exists only in memory.
#[cfg(any(test, feature = "test-support"))]
pub fn render_worker_question(
    ask: &AskRequest,
    action: &str,
    thread_text: &str,
    reminder: bool,
) -> String {
    render_worker_question_body(&WorkerQuestion::from(ask), action, thread_text, reminder)
}

fn render_worker_question_body(
    ask: &WorkerQuestion<'_>,
    action: &str,
    thread_text: &str,
    reminder: bool,
) -> String {
    const DECISION_CHARS: usize = 3_000;
    let options = ask.options.as_deref().unwrap_or_default();
    let option_chars = options
        .iter()
        .map(|option| option.label.chars().count())
        .sum::<usize>();
    let context_budget = DECISION_CHARS.saturating_sub(
        ask.question.chars().count()
            + option_chars
            + ask.why_it_matters.unwrap_or_default().chars().count(),
    );
    let mut details = String::new();
    if !options.is_empty() {
        details.push_str(&format!(
            "\nOptions: {}",
            options
                .iter()
                .map(|option| format!("{:?}", option.label))
                .collect::<Vec<_>>()
                .join(", ")
        ));
    }
    if let Some(context) = ask.context {
        let omitted = context.chars().count().saturating_sub(context_budget);
        if omitted == 0 {
            details.push_str(&format!("\nContext: {context}"));
        } else {
            let excerpt = context.chars().take(context_budget).collect::<String>();
            details.push_str(&format!(
                "\nContext: {excerpt}... [{omitted} more characters of context; the full ask has them]"
            ));
        }
    }
    for (label, value) in [
        ("Default decision", ask.default_decision),
        ("Why it matters", ask.why_it_matters),
    ] {
        if let Some(value) = value {
            details.push_str(&format!("\n{label}: {value}"));
        }
    }
    let text = if ask.purpose == AskPurpose::ToolPermission {
        format!("Request `{}`:\n{}", ask.request_id, ask.question)
    } else {
        // A worker's question is answered by its own id: text to the worker's
        // id is a message to it.
        let answer = if ask.task_id.is_some_and(|task| task.starts_with("bg_")) {
            ask.request_id
        } else {
            action
        };
        // A question that already names its answer call on this target gets
        // no second, differently worded call beside it (the legacy reminder's
        // rule): for an unlaunched slice the footer's id would not work.
        let footer = if ask
            .question
            .contains(&format!("work(action=\"prompt\", id=\"{answer}\""))
        {
            String::new()
        } else {
            format!("\n\nReply with work(action=\"prompt\", id=\"{answer}\", prompt=\"<your answer>\").\nFull ask: work(action=\"show\", id=\"{action}\")")
        };
        format!(
            "Background task `{}` asks (request `{}`):\n\n{}{details}{thread_text}{footer}",
            ask.task_id.unwrap_or(""),
            ask.request_id,
            ask.question
        )
    };
    if reminder && ask.task_id.is_some() {
        format!("{text}\nTo hold it on purpose, pause it: work(action=\"pause\", id=\"{action}\"); answer and resume when ready.")
    } else {
        text
    }
}

pub(crate) fn record_ask_answer_conn(
    conn: &Connection,
    ask: &AskRequest,
    now: i64,
) -> rusqlite::Result<Option<CoreNoticeOutcome>> {
    if crate::held_worker_ask::settle_conn(conn, &ask.request_id, now)? {
        return Ok(None);
    }
    if matches!(
        ask.purpose,
        AskPurpose::CampaignApproval
            | AskPurpose::ProviderConsent
            | AskPurpose::FlowInstallPolicy
            | AskPurpose::HireDecision
    ) {
        return Ok(None);
    }
    if ask.recipient_kind == AskRecipientKind::ParentSession
        && conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM consult WHERE consult_id=?1)",
            [&ask.asker_session_id],
            |r| r.get::<_, bool>(0),
        )?
    {
        // A consult reads its answer in its own stored drive state, not through an agent turn.
        return Ok(None);
    }
    if ask.answered_at.is_none() || ask.canceled_at.is_some() {
        return Ok(None);
    }
    let (revision, round, delivered, retired): (i64, i64, Option<i64>, bool) = conn.query_row(
        "SELECT revision,COALESCE(form_round,1),delivered_at,inbox_answer_retired_reason IS NOT NULL FROM ask_requests WHERE request_id=?1",
        [&ask.request_id],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
    )?;
    if delivered.is_some() || retired {
        return Ok(None);
    }
    let family = if ask.recipient_kind.is_head_ask() {
        "user_answer"
    } else {
        "parent_answer_to_worker"
    };
    let existing:Option<String>=conn.query_row("SELECT item_id FROM inbox_item WHERE family=?1 AND json_extract(source_json,'$.key')=?2
        AND json_extract(source_json,'$.revision')=?3 AND COALESCE(json_extract(source_json,'$.round'),1)=?4 ORDER BY insert_seq DESC LIMIT 1",
        params![family,ask.request_id,revision,round],|r|r.get(0)).optional()?;
    if let Some(item_id) = existing {
        let item = super::load_item(conn, &item_id)?.ok_or(rusqlite::Error::QueryReturnedNoRows)?;
        return Ok(Some(CoreNoticeOutcome::Inserted {
            item_id,
            target: item.target,
            excerpt: false,
        }));
    }
    // An item already posted for this round stands even after the asker's
    // session was replaced, so it is found before the recipient is resolved.
    let Some(target) = target(conn, ask, false)? else {
        return unresolved(conn, "user_answer", &ask.request_id, now).map(Some);
    };
    let text = if let (AskRecipientKind::Supervisor, Some(supervisor)) =
        (ask.recipient_kind, ask.answered_by.as_deref())
    {
        let name: Option<String> = conn
            .query_row(
                "SELECT name FROM agent_identity_replica_agent WHERE agent_id=?1",
                [supervisor],
                |row| row.get(0),
            )
            .optional()?;
        let sender = name.map_or_else(
            || supervisor.to_owned(),
            |name| format!("{name} ({supervisor})"),
        );
        render_supervisor_answer(ask, &sender)
    } else {
        render_ask_answer(ask)
    };
    // An ask filed by a review request is answered with the review's verdict
    // and notes; the module renders that from the review as stored.
    let review: Option<String> = if ask.recipient_kind == AskRecipientKind::User {
        conn.query_row(
            "SELECT review_id FROM review WHERE ask_request_id=?1",
            [&ask.request_id],
            |r| r.get(0),
        )
        .optional()?
    } else {
        None
    };
    let run: Option<i64> = match &target {
        InboxTarget::Worker(task) => conn.query_row("SELECT COALESCE(started_at,time_created) FROM manager_task WHERE background_task_id=?1",[task],|r|r.get(0)).optional()?,
        _ => None,
    };
    let parent_principal: Option<String> = conn.query_row("SELECT agent_id FROM agent WHERE json_extract(residence_address_json,'$.session')=?1 AND terminal_reason IS NULL LIMIT 1",
        [&ask.parent_session_id], |r|r.get(0)).optional()?;
    let mut source = json!({"key":ask.request_id, "revision":revision,"round":round,"run":run,
        "parent_principal":parent_principal.or_else(||ask.answered_by.clone()).or_else(||ask.parent_session_id.clone()),
        "currentness":{"kind":"ask", "request_id":ask.request_id,"revision":revision,"round":round,"answered":true,
            "task_id": if run.is_some() { ask.task_id.clone() } else { None }, "worker_run":run}});
    if ask.recipient_kind == AskRecipientKind::Supervisor {
        source["supervisor_agent_id"] = json!(ask.answered_by.as_deref().unwrap_or("supervisor"));
    }
    let photos = crate::ask::response_photos::answer_artifact_ids_conn(conn, &ask.request_id)?;
    if !photos.is_empty() {
        source["file_parts"] = ask_photo_parts(conn, &photos)?;
    }
    if let Some(review) = review {
        source["review_answer"] = json!({"review":review,"request_id":ask.request_id,"question":ask.question,"answer":ask.answer});
    }
    insert_notice(
        conn,
        family,
        format!(
            "{family}:{}:r{revision}:round{round}:run{}",
            ask.request_id,
            run.unwrap_or(0)
        ),
        &target,
        text,
        source,
        None,
        now,
    )
    .map(Some)
}

/// Compose an answer independently of its delivery transaction.
pub fn render_ask_answer(ask: &AskRequest) -> String {
    if ask.recipient_kind == AskRecipientKind::Supervisor {
        render_supervisor_answer(ask, ask.answered_by.as_deref().unwrap_or_default())
    } else if ask.recipient_kind == AskRecipientKind::User {
        format!("The user answered your parked question {}.\nQuestion: {}\nAnswer: {}\nThis ask is now closed; no dismiss is needed. Continue accordingly.",
            ask.request_id,ask.question,ask.answer.as_deref().unwrap_or("(no text)"))
    } else {
        format!(
            "Answer to your earlier question {} (\"{}\"):\n{}",
            ask.request_id,
            ask.question,
            ask.answer.as_deref().unwrap_or("(no text)")
        )
    }
}

fn render_supervisor_answer(ask: &AskRequest, sender: &str) -> String {
    format!(
        "{sender}, the Fonso you report to, answered your question {}.\nQuestion: {}\nAnswer: {}\nThis ask is now closed; no dismiss is needed. Continue accordingly.",
        ask.request_id,
        ask.question,
        ask.answer.as_deref().unwrap_or("(no text)")
    )
}

/// Non-answer resolutions share the ask's producer transaction, but only an
/// authenticated operator dismissal is user input. Silence defaults are held.
pub(crate) fn record_ask_resolution_conn(
    conn: &Connection,
    ask: &AskRequest,
    kind: &str,
    answer: Option<&str>,
    now: i64,
) -> rusqlite::Result<Option<CoreNoticeOutcome>> {
    if matches!(
        ask.purpose,
        AskPurpose::CampaignApproval
            | AskPurpose::ProviderConsent
            | AskPurpose::FlowInstallPolicy
            | AskPurpose::HireDecision
    ) {
        return Ok(None);
    }
    let (revision,round,operator):(i64,i64,bool)=conn.query_row("SELECT revision,COALESCE(form_round,1),operator_dismissed FROM ask_requests WHERE request_id=?1",
        [&ask.request_id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?;
    let valid = match kind {
        "dismissed" => operator && ask.canceled_at.is_some(),
        "proceed" => ask.auto_proceeded_at.is_some(),
        "canceled" => {
            ask.recipient_kind == AskRecipientKind::ParentSession && ask.canceled_at.is_some()
        }
        _ => false,
    };
    if !valid {
        return Ok(None);
    }
    crate::effects::retire_ask_reminders_for_resolved_ask_conn(conn, &ask.request_id, now)?;
    let family = if kind == "dismissed" {
        "user_answer"
    } else {
        "ask_auto_resolved"
    };
    let Some(target) = target(conn, ask, false)? else {
        return unresolved(conn, family, &ask.request_id, now).map(Some);
    };
    // A parent's pause cancels the worker's open questions. The worker reads this
    // notice when it resumes, alongside the resume instruction that carries any
    // ruling, so it must not tell the worker to proceed on its own judgment.
    let canceled_by_pause = kind == "canceled"
        && match ask.task_id.as_deref() {
            Some(task) => conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM manager_task_pause WHERE background_task_id=?1 AND resumed_at IS NULL)",
                [task],
                |r| r.get::<_, bool>(0),
            )?,
            None => false,
        };
    let text=match kind {
        "canceled" if canceled_by_pause=>format!("Your question was withdrawn because your parent paused you. Act on the instruction that resumes you: it carries any answer or ruling you were waiting for.\n\n{}",ask.question),
        "dismissed"=>format!("Question: {}\nThe user dismissed this question without choosing an option. Nothing was decided; ask again with current context if it still needs a ruling.",ask.question),
        // The question closes the notice, so the head knows which ask
        // proceeded, as the legacy proceed wake said.
        "proceed"=>format!("{} got no answer within the window, so proceed with these defaults now.\n{}\nQuestion: {}",ask.request_id,
            answer.or(ask.default_decision.as_deref()).unwrap_or("Use your best judgment; no default was recorded."),ask.question),
        _=>format!("Your parked question was cancelled because the task is shutting down or no answer arrived within the window. Proceed with your best judgment or the stated default.\n\n{}",ask.question),
    };
    let text = if family == "ask_auto_resolved" {
        format!("{ASK_AUTO_RESOLVED_DESCRIPTION}\n\n{text}")
    } else {
        text
    };
    let stamp = if kind == "proceed" {
        ask.auto_proceeded_at
    } else {
        ask.canceled_at
    }
    .unwrap_or(now);
    insert_notice(conn, family, format!("{family}:{kind}:{}:r{revision}:round{round}:{stamp}",ask.request_id), &target, text, json!({"key":ask.request_id,"revision":revision,"round":round,"resolution_kind":kind,"core_resolution":kind!="dismissed",
        "currentness":{"kind":"ask_resolution","request_id":ask.request_id,"revision":revision,"resolution":kind}}), None, now).map(Some)
}

pub(crate) fn resolution_current(
    conn: &Connection,
    id: &str,
    revision: i64,
    kind: &str,
) -> rusqlite::Result<bool> {
    conn.query_row("SELECT EXISTS(SELECT 1 FROM ask_requests WHERE request_id=?1 AND revision=?2 AND
        CASE ?3 WHEN 'dismissed' THEN operator_dismissed=1 AND canceled_at IS NOT NULL
            WHEN 'proceed' THEN auto_proceeded_at IS NOT NULL WHEN 'canceled' THEN canceled_at IS NOT NULL ELSE 0 END)",params![id,revision,kind],|r|r.get(0))
}

fn ask_photo_parts(conn: &Connection, ids: &[String]) -> rusqlite::Result<Value> {
    ids.iter()
        .map(|id| {
            let artifact = crate::artifact::artifact_in_connection(conn, id)?
                .ok_or(rusqlite::Error::QueryReturnedNoRows)?;
            Ok(
                json!({"type":"file","artifact_id":id,"attachment_id":artifact.staged_from,
            "mime":artifact.mime,"filename":artifact.title}),
            )
        })
        .collect::<rusqlite::Result<Vec<_>>>()
        .map(Value::Array)
}

pub(crate) fn record_clarification_conn(
    conn: &Connection,
    ask: &AskRequest,
    index: usize,
    text: &str,
    now: i64,
) -> rusqlite::Result<Option<CoreNoticeOutcome>> {
    if ask.recipient_kind != AskRecipientKind::User {
        return Ok(None);
    }
    let Some(target) = target(conn, ask, false)? else {
        return unresolved(conn, "user_clarification", &ask.request_id, now).map(Some);
    };
    let revision: i64 = conn.query_row(
        "SELECT revision FROM ask_requests WHERE request_id=?1",
        [&ask.request_id],
        |r| r.get(0),
    )?;
    let photos = crate::ask::ask_extras_conn(conn, &ask.request_id)?
        .and_then(|extras| {
            extras
                .thread
                .get(index)
                .and_then(|entry| entry.artifact_ids.clone())
        })
        .unwrap_or_default();
    let mut source = json!({"key":ask.request_id, "thread_index":index,
        "currentness":{"kind":"ask_clarification","request_id":ask.request_id,"revision":revision,"index":index}});
    if !photos.is_empty() {
        source["file_parts"] = ask_photo_parts(conn, &photos)?;
    }
    insert_notice(conn, "user_clarification", format!("user_clarification:{}:{index}", ask.request_id), &target, format!("The user requested clarification for ask {}.\nUser request: {}\nRespond by calling exactly:\nask(action=\"append\", id=\"{}\", text=\"...\")",
        ask.request_id,serde_json::to_string(text).expect("a string serializes"),ask.request_id), source, None, now).map(Some)
}

#[cfg(any(test, feature = "test-support"))]
pub(crate) fn record_user_message_conn(
    conn: &Connection,
    key: &str,
    client_id: Option<&str>,
    session: &str,
    payload: &str,
    now: i64,
) -> rusqlite::Result<CoreNoticeOutcome> {
    let target = super::resolve_session_target_tx(conn, None, session)?;
    let Ok(target) = target else {
        return Ok(CoreNoticeOutcome::Unresolved {
            reason: "parent_not_found",
        });
    };
    let payload_value: Value = serde_json::from_str(payload).unwrap_or(Value::Null);
    let text = payload_value["_inbox_user_text"]
        .as_str()
        .map(str::to_owned)
        .unwrap_or_else(|| {
            payload_value["parts"]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|part| part["type"] == "text")
                .filter_map(|part| part["text"].as_str())
                .collect::<String>()
        });
    let files = payload_value["parts"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|part| part["type"] == "file")
        .cloned()
        .collect::<Vec<_>>();
    let idempotency_key = client_id
        .map(|id| format!("user_message:phone:{id}"))
        .unwrap_or_else(|| format!("user_message:{key}"));
    insert_notice(
        conn,
        "user_message",
        idempotency_key,
        &target,
        text,
        json!({"key":key,"session":session,"client_message_id":client_id,"phone_claim_at_ms":client_id.map(|_|now),"file_parts":files}),
        None,
        now,
    )
}

pub(crate) fn ask_current(
    conn: &Connection,
    id: &str,
    revision: i64,
    answered: bool,
    round: Option<i64>,
) -> rusqlite::Result<bool> {
    if !answered {
        let Some(ask) = crate::ask::get_ask_conn(conn, id)? else {
            return Ok(false);
        };
        if ask.recipient_kind != AskRecipientKind::Supervisor
            && !crate::effects::reminder_ask_pending_conn(
                conn,
                id,
                ask.parent_session_id.as_deref(),
            )?
        {
            return Ok(false);
        }
    }
    conn.query_row("SELECT EXISTS(SELECT 1 FROM ask_requests WHERE request_id=?1 AND revision=?2
        AND canceled_at IS NULL AND auto_proceeded_at IS NULL AND (?4 IS NULL OR COALESCE(form_round,1)=?4)
        AND CASE WHEN ?3 THEN answered_at IS NOT NULL AND consumed_at IS NULL AND delivered_at IS NULL
                 ELSE answered_at IS NULL AND consumed_at IS NULL END)", params![id, revision, answered,round], |r| r.get(0))
}

pub(crate) fn clarification_current(
    conn: &Connection,
    id: &str,
    index: usize,
    recipient: &InboxTarget,
) -> rusqlite::Result<bool> {
    let Some(ask) = crate::ask::get_ask_conn(conn, id)? else {
        return Ok(false);
    };
    if ask.recipient_kind != AskRecipientKind::User
        || target(conn, &ask, false)?.as_ref() != Some(recipient)
    {
        return Ok(false);
    }
    Ok(crate::ask::ask_extras_conn(conn, id)?
        .unwrap_or_default()
        .thread
        .get(index)
        .is_some_and(|entry| entry.who == "user"))
}

impl AlfonsoCoreStore {
    pub fn inbox_is_spec_convergence_ask(&self, ask: &str) -> Result<bool, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM ask_requests WHERE request_id=?1 AND spec_round IS NOT NULL)",
                [ask],
                |row| row.get(0),
            )
        })
    }

    /// Retire unrepresented historical answers before either recovery or the
    /// periodic delivery pass offers them to the inbox.
    pub fn inbox_retire_undeliverable_ask_answers(
        &self,
        now: i64,
    ) -> Result<usize, CoreStoreError> {
        let ids = self.with_read(retire_answer_candidates)?;
        self.retire_ask_answer_ids(&ids, now)
    }

    fn retire_ask_answer_ids(&self, ids: &[String], now: i64) -> Result<usize, CoreStoreError> {
        if ids.is_empty() {
            return Ok(0);
        }
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction_with_behavior(
                conn,
                TransactionBehavior::Immediate,
            )?;
            let mut changed = 0;
            {
                let mut update = tx.prepare(&retire_answer_update_sql(true))?;
                // A worker may resume or an inbox producer may represent its answer
                // after discovery. Recheck the whole predicate under the writer.
                for id in ids.iter().take(RETIRE_ANSWER_BATCH) {
                    changed += update.execute(params![now, id])?;
                }
            }
            tx.commit_input()?;
            Ok(changed)
        })
    }

    /// The message coordinator calls this while holding the ask's delivery
    /// gate, after any live tool waiter has released it.
    pub fn inbox_arm_ask_message(&self, id: &str, now: i64) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            let tx=Transaction::new_unchecked(conn,TransactionBehavior::Immediate)?;
            if let Some(ask)=crate::ask::get_ask_conn(&tx,id)? {
                if ask.consumed_at.is_none() {
                    if let Some(CoreNoticeOutcome::Inserted{item_id,..})=record_ask_answer_conn(&tx,&ask,now)? {
                        tx.execute("UPDATE inbox_item SET source_json=json_set(source_json,'$.message_delivery_owned',json('true'))
                            WHERE item_id=?1 AND state='pending'",[item_id])?;
                    }
                }
            }
            tx.commit()?;Ok(())
        })
    }
    /// Test fixture: bind a task's existing session to a worker scope.
    #[cfg(any(test, feature = "test-support"))]
    pub fn register_inbox_test_worker_scope(
        &self,
        task: &str,
        scope: &str,
        harness: &str,
        epoch: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn|conn.execute("INSERT INTO session_scope(scope_ref,kind,scope_epoch,harness,task_id,bound_session,created_at,updated_at)
            SELECT ?2,'worker',?4,?3,background_task_id,session_id,1,1 FROM manager_task WHERE background_task_id=?1
            AND session_id IS NOT NULL AND NOT EXISTS(SELECT 1 FROM session_scope WHERE kind='worker' AND task_id=?1)",params![task,scope,harness,epoch]).map(|_|()))
    }

    pub fn inbox_record_permission_result(
        &self,
        id: &str,
        purpose: &str,
        body: &str,
        now: i64,
    ) -> Result<Option<CoreNoticeOutcome>, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction_with_behavior(
                conn,
                TransactionBehavior::Immediate,
            )?;
            let (result, _) = recover_permission(&tx, id, purpose, body, now)?;
            adopt_a::reconcile_adopted_tx(&tx, now)?;
            tx.commit_input()?;
            Ok(result)
        })
    }
    /// Atomically choose the live tool reply or the durable inbox path. A
    /// claimed or uncertain message already owns presentation, even after a
    /// restart; a winning tool reply retires only never-sent pending editions.
    pub fn inbox_take_ask_tool_answer(
        &self,
        id: &str,
        expected_revision: Option<i64>,
        now: i64,
    ) -> Result<Option<String>, CoreStoreError> {
        self.with_conn(|conn| {
            let tx=crate::board_generations::transaction_with_behavior(conn,TransactionBehavior::Immediate)?;
            let owner:bool=tx.query_row(ASK_TOOL_ANSWER_OWNED_SQL,[id],|r|r.get(0))?;
            if owner {return Ok(None);}
            let answer:Option<String>=tx.query_row("SELECT COALESCE(answer,default_decision,'Proceed with your best judgment.') FROM ask_requests
                WHERE request_id=?1 AND (?2 IS NULL OR revision=?2) AND consumed_at IS NULL AND canceled_at IS NULL
                AND (answered_at IS NOT NULL OR auto_proceeded_at IS NOT NULL)",params![id,expected_revision],|r|r.get(0)).optional()?;
            if answer.is_none() {return Ok(None);}
            tx.execute("UPDATE ask_requests SET consumed_at=?2,delivered_at=?2,claimed_at=NULL,claimed_by=NULL,
                resolution_at=COALESCE(resolution_at,?2),resolution=CASE WHEN answered_at IS NOT NULL THEN 'answered_delivered' ELSE resolution END WHERE request_id=?1",params![id,now])?;
            tx.execute("UPDATE inbox_item SET state='retired',retired_reason='obsolete',terminal_at_ms=?2 WHERE family='parent_answer_to_worker'
                AND json_extract(source_json,'$.key')=?1 AND state='pending'",params![id,now])?;
            tx.commit_input()?;Ok(answer)
        })
    }
    /// The head that gets the answer to `ask`, if it asked the person itself. A head can have
    /// moved to another session since. An ask of a worker or of a policy has no such head.
    pub fn inbox_user_ask_head(&self, ask: &AskRequest) -> Result<Option<String>, CoreStoreError> {
        self.with_read(|conn| {
            let Some(InboxTarget::Head(agent)) = target(conn, ask, false)? else {
                return Ok(None);
            };
            let own = crate::ask::head_owns_user_ask_in(conn, &ask.request_id, Some(&agent))?;
            Ok(own.then_some(agent))
        })
    }
    /// The clocks of an open question at `now`. `asleep` holds when the computer slept, from
    /// start to end.
    pub fn inbox_ask_clock(
        &self,
        id: &str,
        now: i64,
        asleep: &[(i64, i64)],
    ) -> Result<AskInboxClock, CoreStoreError> {
        let load = |conn: &Connection| -> rusqlite::Result<_> {
            let ask =
                crate::ask::get_ask_conn(conn, id)?.ok_or(rusqlite::Error::QueryReturnedNoRows)?;
            let state = crate::ask::ask_reminder_state_conn(conn, id)?.unwrap();
            let recipient = target(conn, &ask, true)?;
            Ok((ask, state, recipient))
        };
        if let Some(clock) = self.with_read(|conn| {
            let (ask, state, recipient) = load(conn)?;
            if matches!(recipient, Some(InboxTarget::Head(_)))
                && super::claim::dnd_expiry_due(conn, now)?
            {
                return Ok(None);
            }
            ask_clock_after_expiry(conn, &ask, &state, recipient.as_ref(), now, asleep).map(Some)
        })? {
            return Ok(clock);
        }

        // Expiry can create inbox releases. Recheck the target and run the
        // existing expiry rules before reading its clock in the same transaction.
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Deferred)?;
            let (ask, state, recipient) = load(&tx)?;
            if matches!(recipient, Some(InboxTarget::Head(_))) {
                super::claim::expire_dnd(&tx, now)?;
            }
            let clock = ask_clock_after_expiry(&tx, &ask, &state, recipient.as_ref(), now, asleep)?;
            tx.commit()?;
            Ok(clock)
        })
    }

    /// The last moment up to `now` at which the parent that has to answer the question couldn't
    /// work: it waited for an account, its deliveries were held, or its provider or runner was
    /// out of reach. `None` when nothing of that is on record. A hold for less than five minutes
    /// leaves no trace once it's over.
    pub fn ask_parent_held_until(&self, id: &str, now: i64) -> Result<Option<i64>, CoreStoreError> {
        self.with_read(|conn| {
            let Some(ask) = crate::ask::get_ask_conn(conn, id)? else {
                return Ok(None);
            };
            let Some(InboxTarget::Head(agent)) = target(conn, &ask, true)? else {
                return Ok(None);
            };
            conn.query_row(
                HEAD_HELD_UNTIL_SQL,
                params![
                    agent,
                    now,
                    super::account_continuation::FAMILY,
                    crate::user_notice::system::head_delivery_refusals_key(&agent)
                ],
                |row| row.get(0),
            )
        })
    }

    pub fn inbox_record_ask_wake(
        &self,
        id: &str,
        now: i64,
        reminder: bool,
    ) -> Result<Option<CoreNoticeOutcome>, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            let result = match crate::ask::get_ask_conn(&tx, id)? {
                Some(ask) => record_ask_wake_conn(&tx, &ask, now, reminder)?,
                None => None,
            };
            tx.commit()?;
            Ok(result)
        })
    }

    /// Eligibility, captured resolution validation and publication are one
    /// transaction. This late FYI never claims or consumes the carrier's answer.
    pub fn inbox_record_provider_consent_notice(
        &self,
        expected: &AskRequest,
        text: &str,
        now: i64,
    ) -> Result<Option<CoreNoticeOutcome>, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction_with_behavior(
                conn,
                TransactionBehavior::Immediate,
            )?;
            let result = record_provider_consent_notice_conn(&tx, expected, text, now)?;
            tx.commit_input()?;
            Ok(result)
        })
    }

    /// A permission-routing explanation is durable even after its presentation,
    /// so forgetting a runtime's refusal cache cannot restart its reminders.
    pub fn inbox_permission_explanation_recorded(
        &self,
        id: &str,
        revision: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM inbox_item WHERE family='ask_wake'
            AND json_extract(source_json,'$.key')=?1 AND json_extract(source_json,'$.revision')=?2
            AND json_extract(source_json,'$.permission_unanswerable')=1) OR EXISTS(SELECT 1 FROM effect_intent WHERE effect_id='permission-unanswerable-'||?1 AND status IN ('completed','sent_pending','outcome_unknown','waiting_on_run'))",
                params![id, revision],
                |r| r.get(0),
            )
        })
    }

    pub fn inbox_record_ask_answer(
        &self,
        id: &str,
        now: i64,
    ) -> Result<Option<CoreNoticeOutcome>, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            let result = match crate::ask::get_ask_conn(&tx, id)? {
                Some(ask) => record_ask_answer_conn(&tx, &ask, now)?,
                None => None,
            };
            tx.commit()?;
            Ok(result)
        })
    }

    /// Seed a user message for tests of delivery after acceptance.
    #[cfg(any(test, feature = "test-support"))]
    pub fn inbox_record_user_message(
        &self,
        key: &str,
        session: &str,
        payload: &str,
        now: i64,
    ) -> Result<CoreNoticeOutcome, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            let result = record_user_message_conn(&tx, key, None, session, payload, now)?;
            tx.commit()?;
            Ok(result)
        })
    }
}

#[derive(Clone, Debug)]
pub struct AskInboxClock {
    /// Effective age since the ask was filed (DND intervals excluded).
    pub age_ms: i64,
    /// Effective age since the parent first had the question presented, or
    /// `None` while it never has. The computer's sleep is excluded, too.
    pub delivered_age_ms: Option<i64>,
    pub due: bool,
    pub held: bool,
}

/// Until when a head (`?1`) couldn't work, `?2` (now) while it still can't. In order: the message
/// (`?3`) that continues it after a wait for an account or an outage of its provider; refused
/// deliveries, and the notice (`?4`) that says when they ended; an outage of its runner; Sleep, a
/// move or do-not-disturb.
const HEAD_HELD_UNTIL_SQL: &str = "SELECT max(until) FROM (
    SELECT CASE WHEN state IN ('pending','in_flight') THEN ?2 ELSE terminal_at_ms END AS until
        FROM inbox_item WHERE target_kind='head' AND target_id=?1 AND family=?3
    UNION ALL SELECT ?2 FROM runner_head_delivery_refusals WHERE agent_id=?1
        AND (host_refused=1 OR agent_refusals>0 OR account_epoch IS NOT NULL
            OR creating_plan_identity IS NOT NULL)
    UNION ALL SELECT resolved_at FROM user_notice
        WHERE sender_kind='system' AND sender_id='system' AND key=?4
    UNION ALL SELECT COALESCE(resolved_at,?2) FROM user_notice
        WHERE sender_kind='system' AND sender_id='system' AND outage_heads_json IS NOT NULL
            AND EXISTS(SELECT 1 FROM json_each(outage_heads_json) WHERE value=?1)
    UNION ALL SELECT COALESCE(ended_at_ms,?2) FROM inbox_dnd_interval WHERE agent_id=?1)";

fn ask_clock_after_expiry(
    conn: &Connection,
    ask: &AskRequest,
    state: &crate::ask::AskReminderState,
    recipient: Option<&InboxTarget>,
    now: i64,
    asleep: &[(i64, i64)],
) -> rusqlite::Result<AskInboxClock> {
    let age = |since| match recipient {
        Some(InboxTarget::Head(agent)) => {
            super::dnd::effective_age_after_expiry(conn, agent, since, now)
        }
        _ => Ok(now.saturating_sub(since).max(0)),
    };
    let age_ms = age(ask.asked_at)?;
    // The await deadline only runs after the parent has seen the question, and only while it
    // could answer. A sleep often lies inside a DND episode, so the two are joined.
    let delivered_age_ms = match state.parent_delivered_at {
        None => None,
        Some(since) => {
            let mut away = asleep.to_vec();
            if let Some(InboxTarget::Head(agent)) = recipient {
                away.extend(super::dnd::dnd_spans(conn, agent, since, now)?);
            }
            Some(super::dnd::age_outside(away, since, now))
        }
    };
    let since_reminder = age(state.last_reminded_at.unwrap_or(ask.asked_at))?;
    // The count includes the original question. The first two reminder gaps
    // are 20 minutes, then they double up to four hours.
    let interval_ms = if ask.recipient_kind == AskRecipientKind::ParentSession {
        (20 * 60_000_i64)
            .saturating_mul(1_i64 << state.count.saturating_sub(2).clamp(0, 4))
            .min(4 * 60 * 60_000)
    } else {
        state.interval_ms()
    };
    let held = match recipient {
        Some(recipient) => super::claim::dnd_active(conn, recipient)?,
        None => false,
    };
    let id = &ask.request_id;
    let thread_revision = crate::ask::ask_extras_conn(conn, id)?
        .unwrap_or_default()
        .thread
        .len();
    let outstanding: bool = conn.prepare_cached(
        "SELECT EXISTS(SELECT 1 FROM inbox_item WHERE family IN ('ask_wake','parent_question_reminder')
            AND json_extract(source_json,'$.key')=?1 AND json_extract(source_json,'$.revision')=?2
            AND COALESCE(json_extract(source_json,'$.currentness.thread_revision'),0)=?3
            AND state IN ('pending','in_flight','unconfirmed'))",
    )?.query_row(params![id, state.revision, crate::sql_int::bind(thread_revision)?], |row| row.get(0))?;
    Ok(AskInboxClock {
        age_ms,
        delivered_age_ms,
        held,
        due: !outstanding && (state.count == 0 || since_reminder >= interval_ms),
    })
}

/// Rows adopted per write transaction, so a backlog never holds the store's
/// write lock for a whole adoption step.
const ADOPTION_CHUNK: usize = 200;

/// Legacy ask-family intents the effect path had not finished. Unsettled
/// intents are found through the status index; a completed consent notice or
/// permission-guidance intent is read through an `effect_id` range, and a
/// completed consent notice whose ask already records the notice is done.
/// An intent some item already adopted (its `legacy_effect_id`, or one of
/// its `legacy_effect_ids`) is skipped. The unary `+` keeps the planner off
/// the status index for the completed arms, whose rows are mostly history.
pub(crate) const LEGACY_EFFECTS_SQL: &str = "SELECT e.effect_id,e.target_session,e.payload_json,e.status,e.host_queued_at,e.created_at
    FROM effect_intent e
    WHERE e.status IN ('sent_pending','outcome_unknown','not_sent','waiting_on_run')
      AND (e.effect_id LIKE 'ask-wake-%' OR e.effect_id LIKE 'renudge-%' OR e.effect_id LIKE 'ask-answer-%' OR e.effect_id LIKE 'parent-answer-%'
        OR e.effect_id LIKE 'consent-notice-%' OR e.effect_id LIKE 'permission-unanswerable-%'
        OR e.effect_id LIKE 'ask-clarify-%' OR e.effect_id LIKE 'enqueue-user-%'
        OR e.effect_id LIKE 'ask-proceed-%' OR e.effect_id LIKE 'ask-cancel-%'
        OR json_type(CASE WHEN json_valid(e.payload_json) THEN e.payload_json ELSE '{}' END,'$.ask_reminder')='object')
      AND NOT EXISTS(SELECT 1 FROM inbox_item i WHERE i.legacy_effect_id=e.effect_id)
      AND NOT EXISTS(SELECT 1 FROM inbox_legacy_effect l WHERE l.effect_id=e.effect_id)
    UNION ALL
    SELECT e.effect_id,e.target_session,e.payload_json,e.status,e.host_queued_at,e.created_at
    FROM effect_intent e
    WHERE +e.status='completed' AND e.effect_id>='consent-notice-' AND e.effect_id<'consent-notice.'
      AND NOT EXISTS(SELECT 1 FROM ask_requests a WHERE a.request_id=substr(e.effect_id,16)
          AND a.consent_notified_at IS NOT NULL)
      AND NOT EXISTS(SELECT 1 FROM inbox_item i WHERE i.legacy_effect_id=e.effect_id)
      AND NOT EXISTS(SELECT 1 FROM inbox_legacy_effect l WHERE l.effect_id=e.effect_id)
    UNION ALL
    SELECT e.effect_id,e.target_session,e.payload_json,e.status,e.host_queued_at,e.created_at
    FROM effect_intent e
    WHERE +e.status='completed' AND e.effect_id>='permission-unanswerable-' AND e.effect_id<'permission-unanswerable.'
      AND NOT EXISTS(SELECT 1 FROM inbox_item i WHERE i.legacy_effect_id=e.effect_id)
      AND NOT EXISTS(SELECT 1 FROM inbox_legacy_effect l WHERE l.effect_id=e.effect_id)
    ORDER BY 6,1";

/// Effect-id prefixes an ask id follows in a legacy intent id.
const ASK_EFFECT_PREFIXES: [&str; 7] = [
    "ask-answer-",
    "parent-answer-",
    "permission-unanswerable-",
    "consent-notice-",
    "ask-clarify-",
    "ask-proceed-",
    "ask-cancel-",
];

/// The ask a legacy intent id names. Ask ids can contain `-`, so the
/// candidates are the whole id after its family prefix and every prefix of
/// it that ends before a `-`. They are looked up by primary key, and the
/// longest id the intent id's shape allows wins.
fn legacy_effect_ask(conn: &Connection, effect: &str) -> rusqlite::Result<Option<String>> {
    let mut candidates = Vec::new();
    for prefix in ASK_EFFECT_PREFIXES {
        if let Some(rest) = effect.strip_prefix(prefix) {
            candidates.push(rest.to_owned());
            candidates.extend(rest.match_indices('-').map(|(at, _)| rest[..at].to_owned()));
        }
    }
    if candidates.is_empty() {
        return Ok(None);
    }
    let slots = (0..candidates.len())
        .map(|index| format!("?{}", index + 2))
        .collect::<Vec<_>>()
        .join(",");
    let sql = format!(
        "SELECT request_id FROM ask_requests WHERE request_id IN ({slots}) AND (
        ?1='ask-answer-'||request_id OR ?1 LIKE 'ask-answer-'||request_id||'-%'
        OR ?1='parent-answer-'||request_id OR ?1 LIKE 'parent-answer-'||request_id||'-%'
        OR ?1='permission-unanswerable-'||request_id OR ?1='consent-notice-'||request_id
        OR ?1 LIKE 'ask-clarify-'||request_id||'-%'
        OR ?1='ask-proceed-'||request_id OR ?1 LIKE 'ask-proceed-'||request_id||'-r%'
        OR ?1='ask-cancel-'||request_id)
        ORDER BY length(request_id) DESC LIMIT 1"
    );
    let values = std::iter::once(effect.to_owned()).chain(candidates);
    conn.query_row(&sql, rusqlite::params_from_iter(values), |r| r.get(0))
        .optional()
}

/// One row of [`LEGACY_EFFECTS_SQL`]: effect id, target session, payload,
/// status and host-queued time.
type LegacyEffectRow = (String, Option<String>, String, String, Option<i64>);

/// Adopt one unfinished legacy ask-family intent. A source in host or plugin
/// custody stays owned by its legacy intent.
fn adopt_legacy_effect(
    tx: &Transaction<'_>,
    row: &LegacyEffectRow,
    now: i64,
    report: &mut super::AdoptionReport,
) -> rusqlite::Result<()> {
    let (effect, session, payload, status, queued) = row;
    let queued = *queued;
    if let Some(id) = effect.strip_prefix("consent-notice-") {
        if let Some(ask) = crate::ask::get_ask_conn(tx, id)? {
            let result = record_provider_consent_notice_conn(
                tx,
                &ask,
                &super::legacy_payload_text(payload),
                now,
            )?;
            if matches!(result, Some(CoreNoticeOutcome::Inserted { .. })) {
                report.adopted += 1;
            }
            let frozen: Value = serde_json::from_str(payload).unwrap_or(Value::Null);
            if status == "not_sent"
                && queued.is_none()
                && frozen["plugin_turn_delivery"].is_null()
                && !frozen["plugin_delivery_generation"].is_number()
                && !legacy_queue_owned(tx, effect)?
            {
                tx.execute("UPDATE effect_intent SET status='superseded',settled_at=?2,next_reconcile_at=NULL,terminal_reason='inbox_adopted' WHERE effect_id=?1",params![effect,now])?;
            }
            return Ok(());
        }
    }
    let Some(session) = session else {
        report.unresolved += 1;
        return Ok(());
    };
    let Ok(recipient) = super::resolve_session_target_tx(tx, None, session)? else {
        report.unresolved += 1;
        return Ok(());
    };
    let value: Value = serde_json::from_str(payload).unwrap_or(Value::Null);
    let guidance = effect.starts_with("permission-unanswerable-");
    let family = if effect.starts_with("ask-proceed-")
        || effect.starts_with("ask-cancel-")
        || effect.starts_with("consent-notice-")
    {
        "ask_auto_resolved"
    } else if effect.starts_with("ask-wake-") || guidance {
        "ask_wake"
    } else if value["ask_reminder"].is_object() || effect.starts_with("renudge-") {
        "parent_question_reminder"
    } else if effect.starts_with("ask-clarify-") {
        "user_clarification"
    } else if effect.starts_with("enqueue-user-") {
        "user_message"
    } else if matches!(recipient, InboxTarget::Worker(_)) {
        "parent_answer_to_worker"
    } else {
        "user_answer"
    };
    let mut units: Vec<String> = value["ask_reminder"]["asks"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|m| m["ask_id"].as_str().map(str::to_owned))
        .collect();
    if units.is_empty() {
        let ask_id = legacy_effect_ask(tx, effect)?;
        units.push(
            value["ask_id"]
                .as_str()
                .map(str::to_owned)
                .or(ask_id)
                .unwrap_or_else(|| effect.clone()),
        );
    }
    let custody = status != "not_sent"
        || queued.is_some()
        || !value["plugin_turn_delivery"].is_null()
        || legacy_queue_owned(tx, effect)?
        || value["plugin_delivery_generation"].is_number();
    let mut represented = true;
    for unit in units {
        let ask = crate::ask::get_ask_conn(tx, &unit)?;
        let marker = value["ask_reminder"]["asks"]
            .as_array()
            .and_then(|markers| markers.iter().find(|marker| marker["ask_id"] == unit));
        let revision = value["ask_revision"]
            .as_i64()
            .or_else(|| marker.and_then(|marker| marker["revision"].as_i64().filter(|r| *r > 0)))
            .or(crate::ask::ask_reminder_state_conn(tx, &unit)?.map(|state| state.revision));
        let round = effect
            .rsplit_once("-r")
            .and_then(|(_, round)| round.parse::<i64>().ok())
            .unwrap_or(1);
        let logical_unit = if guidance {
            format!("permission_guidance:{unit}:r{}", revision.unwrap_or(0))
        } else if matches!(
            family,
            "ask_wake" | "user_answer" | "parent_answer_to_worker"
        ) {
            format!("{unit}:r{}:round{round}", revision.unwrap_or(0))
        } else {
            format!("{effect}:{unit}")
        };
        let key = format!("{family}:legacy:{logical_unit}");
        let exempt = family == "user_message"
            || (matches!(family, "user_answer" | "user_clarification")
                && ask
                    .as_ref()
                    .is_some_and(|ask| ask.recipient_kind == AskRecipientKind::User)
                && ask
                    .as_ref()
                    .map(|ask| target(tx, ask, false))
                    .transpose()?
                    .flatten()
                    .as_ref()
                    == Some(&recipient));
        if matches!(family, "user_answer" | "user_clarification") && !exempt {
            report.unresolved += 1;
            represented = false;
            continue;
        }
        let (target_kind, target_id) = super::target_parts(&recipient);
        let prior: Option<String> = tx
            .query_row(
                LEGACY_PRIOR_UNIT_SQL,
                params![
                    family,
                    logical_unit,
                    matches!(family, "user_answer" | "parent_answer_to_worker"),
                    unit,
                    revision.unwrap_or(0),
                    round,
                    target_kind,
                    target_id,
                    guidance
                ],
                |r| r.get(0),
            )
            .optional()?;
        if let Some(item_id) = prior {
            link_legacy_unit(tx, &item_id, effect, &logical_unit)?;
            if guidance {
                tx.execute("UPDATE inbox_item SET state='retired',retired_reason='obsolete',terminal_at_ms=?2
                    WHERE family IN ('ask_wake','parent_question_reminder') AND state='pending'
                    AND json_extract(source_json,'$.key')=?1 AND json_extract(source_json,'$.revision')=?3
                    AND COALESCE(json_extract(source_json,'$.permission_unanswerable'),0)!=1",params![unit,now,revision])?;
            }
            if !custody {
                tx.execute("UPDATE effect_intent SET status='superseded',settled_at=?2,next_reconcile_at=NULL,terminal_reason='inbox_adopted' WHERE effect_id=?1",params![effect,now])?;
            }
            continue;
        }
        let parent_principal = if let Some(ask) = ask.as_ref() {
            ask.parent_session_id.clone()
        } else if let InboxTarget::Worker(task) = &recipient {
            tx.query_row(
                "SELECT parent_session_id FROM manager_task WHERE background_task_id=?1",
                [task],
                |r| r.get(0),
            )
            .optional()?
            .flatten()
        } else {
            None
        };
        let resolution_kind = if family == "ask_auto_resolved" {
            Some(if effect.starts_with("ask-proceed-") {
                "proceed"
            } else {
                "canceled"
            })
        } else {
            None
        };
        let mut source = json!({"key":unit,"session":session,"legacy_unit":effect,"legacy_logical_unit":logical_unit,"legacy_effect_ids":[effect],
            "revision":revision,"round":round,"resolution_kind":resolution_kind,"parent_principal":parent_principal});
        if guidance {
            source["permission_unanswerable"] = json!(true);
        }
        if let Some(revision) = revision.filter(|_| family != "user_message") {
            source["currentness"] = if let Some(kind) = resolution_kind {
                json!({"kind":"ask_resolution","request_id":unit,"revision":revision,"resolution":kind})
            } else if family == "user_clarification" {
                let index = effect
                    .rsplit('-')
                    .next()
                    .and_then(|index| index.parse::<usize>().ok())
                    .unwrap_or(0);
                source["thread_index"] = json!(index);
                json!({"kind":"ask_clarification","request_id":unit,"revision":revision,"index":index})
            } else {
                json!({"kind":"ask","request_id":unit,"revision":revision,"round":round,"answered":matches!(family,"user_answer"|"parent_answer_to_worker")})
            };
        } else if family != "user_message" {
            source["currentness"] = json!({"kind":"unavailable_legacy_ask"});
        }
        if matches!(family, "ask_wake" | "parent_question_reminder") && ask.is_some() {
            source["currentness"]["thread_revision"] =
                json!(crate::ask::ask_extras_conn(tx, &unit)?
                    .unwrap_or_default()
                    .thread
                    .len());
        }
        if family == "user_message" {
            source["file_parts"] = json!(value["parts"]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|part| part["type"] == "file")
                .cloned()
                .collect::<Vec<_>>());
        }
        let text = if family == "ask_auto_resolved" {
            format!(
                "{ASK_AUTO_RESOLVED_DESCRIPTION}\n\n{}",
                super::legacy_payload_text(payload)
            )
        } else {
            super::legacy_payload_text(payload)
        };
        let result = insert_notice(
            tx,
            family,
            key,
            &recipient,
            text,
            source,
            matches!(family, "ask_wake" | "parent_question_reminder")
                .then(|| format!("{family}:{unit}")),
            now,
        )?;
        if let CoreNoticeOutcome::Inserted { item_id, .. } = result {
            tx.execute(
                "UPDATE inbox_item SET legacy_effect_id=?2 WHERE item_id=?1",
                params![item_id, effect],
            )?;
            if !custody {
                return_adopted(tx, &item_id, now)?;
            }
            report.adopted += 1;
        } else {
            represented = false;
        }
        if guidance {
            tx.execute("UPDATE inbox_item SET state='retired',retired_reason='obsolete',terminal_at_ms=?2
                WHERE family IN ('ask_wake','parent_question_reminder') AND state='pending'
                  AND json_extract(source_json,'$.key')=?1 AND json_extract(source_json,'$.revision')=?3
                  AND COALESCE(json_extract(source_json,'$.permission_unanswerable'),0)!=1",params![unit,now,revision])?;
        }
    }
    if !custody && represented {
        tx.execute(
            "UPDATE effect_intent SET status='superseded',settled_at=?2,next_reconcile_at=NULL,
            terminal_reason='inbox_adopted' WHERE effect_id=?1",
            params![effect, now],
        )?;
    }
    Ok(())
}

/// An item already standing for one legacy logical unit on this target.
pub(crate) const LEGACY_PRIOR_UNIT_SQL: &str = "SELECT item_id FROM inbox_item WHERE family=?1 AND target_kind=?7 AND target_id=?8 AND
    (json_extract(source_json,'$.legacy_logical_unit')=?2 OR
     (?3 AND json_extract(source_json,'$.key')=?4 AND json_extract(source_json,'$.revision')=?5 AND COALESCE(json_extract(source_json,'$.round'),1)=?6)
     OR (?9 AND json_extract(source_json,'$.key')=?4 AND json_extract(source_json,'$.revision')=?5 AND json_extract(source_json,'$.permission_unanswerable')=1))
     ORDER BY insert_seq DESC LIMIT 1";

/// Asks no producer has finished: not resolved and not yet handed over.
pub(crate) const OPEN_ASKS_SQL: &str = "SELECT * FROM ask_requests a WHERE canceled_at IS NULL
    AND auto_proceeded_at IS NULL AND consumed_at IS NULL AND delivered_at IS NULL
    AND inbox_answer_retired_reason IS NULL
    ORDER BY asked_at, request_id";

/// Historical answers with no inbox item cannot restart a finished worker.
/// Fresh answers already admitted by their producer retain their follow-up item.
const RETIRE_ANSWER_BATCH: usize = 200;
pub(crate) const RETIRE_ANSWER_PREDICATE: &str = "canceled_at IS NULL AND auto_proceeded_at IS NULL AND consumed_at IS NULL AND delivered_at IS NULL
    AND inbox_answer_retired_reason IS NULL AND answered_at IS NOT NULL AND recipient_kind='parent_session'
    AND NOT EXISTS(SELECT 1 FROM consult c WHERE c.consult_id=ask_requests.asker_session_id)
    AND NOT EXISTS(SELECT 1 FROM inbox_item i WHERE json_extract(i.source_json,'$.key')=+ask_requests.request_id
        AND i.family IN ('user_answer','parent_answer_to_worker'))
    AND (NOT EXISTS(SELECT 1 FROM manager_task t WHERE t.background_task_id=ask_requests.task_id)
        OR EXISTS(SELECT 1 FROM manager_task t WHERE t.background_task_id=ask_requests.task_id
             AND COALESCE(t.task_state,t.status_snapshot,'') IN ('completed','error','cancelled','interrupt')))";

fn retire_answer_candidates(conn: &Connection) -> rusqlite::Result<Vec<String>> {
    conn.prepare(&format!(
        "SELECT request_id FROM ask_requests INDEXED BY ask_requests_inbox_open
         WHERE {RETIRE_ANSWER_PREDICATE} ORDER BY asked_at,request_id LIMIT {RETIRE_ANSWER_BATCH}"
    ))?
    .query_map([], |row| row.get(0))?
    .collect()
}

pub(crate) fn retire_answer_update_sql(targeted: bool) -> String {
    let index = if targeted {
        ""
    } else {
        "INDEXED BY ask_requests_inbox_open"
    };
    let key = if targeted { "request_id=?2 AND" } else { "" };
    format!(
        "UPDATE ask_requests {index} SET inbox_answer_retired_at_ms=?1,
        inbox_answer_retired_reason=CASE WHEN EXISTS(SELECT 1 FROM manager_task t
            WHERE t.background_task_id=ask_requests.task_id)
            THEN 'target_terminal' ELSE 'target_missing' END
        WHERE {key} {RETIRE_ANSWER_PREDICATE}"
    )
}

/// Whether an item already stands for an open ask (`?2`: answered).
pub(crate) const ASK_REPRESENTED_SQL: &str = "SELECT EXISTS(SELECT 1 FROM inbox_item WHERE json_extract(source_json,'$.key')=?1
    AND CASE WHEN ?2 THEN family IN ('user_answer','parent_answer_to_worker') ELSE family IN ('ask_wake','parent_question_reminder') END)";

// Compare the source key to the bound ID: q.request_id's TEXT affinity would
// prevent SQLite from seeking the expression index on the JSON key.
pub(crate) const ASK_TOOL_ANSWER_OWNED_SQL: &str =
    "SELECT EXISTS(SELECT 1 FROM inbox_item i JOIN ask_requests q ON q.request_id=?1
     WHERE i.family='parent_answer_to_worker' AND json_extract(i.source_json,'$.key')=?1
     AND json_extract(i.source_json,'$.revision')=q.revision AND
       (i.state IN ('in_flight','unconfirmed','landed') OR (i.state='pending' AND json_extract(i.source_json,'$.message_delivery_owned')=1)))";

/// Whether an item already stands for one clarification of an ask.
pub(crate) const CLARIFICATION_REPRESENTED_SQL: &str =
    "SELECT EXISTS(SELECT 1 FROM inbox_item WHERE family='user_clarification'
    AND json_extract(source_json,'$.key')=?1 AND json_extract(source_json,'$.thread_index')=?2)";

/// A crash can leave an ask without any intent at all. Adopt it too, but
/// never mint a second logical unit beside an edition already in legacy
/// custody.
fn adopt_open_ask(
    tx: &Transaction<'_>,
    ask: &AskRequest,
    now: i64,
    report: &mut super::AdoptionReport,
) -> rusqlite::Result<()> {
    let represented: bool = tx.query_row(
        ASK_REPRESENTED_SQL,
        params![ask.request_id, ask.answered_at.is_some()],
        |r| r.get(0),
    )?;
    if !represented {
        let result = if ask.answered_at.is_some() {
            record_ask_answer_conn(tx, ask, now)?
        } else {
            record_ask_wake_conn(tx, ask, now, false)?
        };
        if matches!(result, Some(CoreNoticeOutcome::Inserted { .. })) {
            report.adopted += 1;
        }
    }
    let thread = crate::ask::ask_extras_conn(tx, &ask.request_id)?
        .unwrap_or_default()
        .thread;
    for (index, entry) in thread.iter().enumerate().filter(|(_, e)| e.who == "user") {
        let represented: bool = tx.query_row(
            CLARIFICATION_REPRESENTED_SQL,
            params![ask.request_id, crate::sql_int::bind(index)?],
            |r| r.get(0),
        )?;
        let legacy: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM effect_intent WHERE effect_id=?1)",
            [format!("ask-clarify-{}-{index}", ask.request_id)],
            |r| r.get(0),
        )?;
        if represented || legacy {
            continue;
        }
        if matches!(
            record_clarification_conn(tx, ask, index, &entry.text, now)?,
            Some(CoreNoticeOutcome::Inserted { .. })
        ) {
            report.adopted += 1;
        }
    }
    Ok(())
}

/// Find asks resolved by silence, cancellation, or operator dismissal that have
/// no matching inbox item or legacy intent. A legacy intent counts both while
/// its row exists and after retention prunes it but leaves its tombstone.
/// `json_extract(...'$.key')` seeks the inbox key
/// index; the unary `+` drops the ask id's column affinity, without which
/// SQLite cannot compare it against the affinity-free indexed expression.
/// Each effect-id prefix test is a range on the effect id: an id
/// starts with `p` exactly when it sorts from `p` up to `p` followed by the
/// highest code point.
// The source scan is pinned to the partial index of open resolution work.
// Without the pin, SQLite may pick another partial index whose condition this
// WHERE also implies (`ask_pi_answer_landing_idx` covers every undelivered
// ask), and scan far more rows on every adoption pass.
macro_rules! resolution_sources_sql {
    () => {
        "SELECT * FROM ask_requests a INDEXED BY ask_requests_inbox_resolution WHERE consumed_at IS NULL AND delivered_at IS NULL
    AND inbox_resolution_retired_reason IS NULL
    AND (auto_proceeded_at IS NOT NULL OR canceled_at IS NOT NULL)
    AND (auto_proceeded_at IS NOT NULL OR (recipient_kind='parent_session' AND canceled_at IS NOT NULL)
         OR (operator_dismissed=1 AND canceled_at IS NOT NULL AND resolution='dismissed'))
    AND NOT EXISTS(SELECT 1 FROM inbox_item i WHERE json_extract(i.source_json,'$.key')=+a.request_id
        AND i.family IN ('ask_auto_resolved','user_answer','parent_answer_to_worker'))
    AND NOT EXISTS(SELECT 1 FROM effect_intent e WHERE e.effect_id IN ('ask-proceed-'||a.request_id,'ask-cancel-'||a.request_id))
    AND NOT EXISTS(SELECT 1 FROM effect_intent e WHERE e.effect_id>='ask-proceed-'||a.request_id||'-r'
        AND e.effect_id<'ask-proceed-'||a.request_id||'-r'||char(1114111))
    AND NOT EXISTS(SELECT 1 FROM effect_intent e WHERE e.effect_id>='ask-answer-'||a.request_id
        AND e.effect_id<'ask-answer-'||a.request_id||char(1114111))
    AND NOT EXISTS(SELECT 1 FROM effect_intent_tombstone e WHERE e.effect_id IN ('ask-proceed-'||a.request_id,'ask-cancel-'||a.request_id))
    AND NOT EXISTS(SELECT 1 FROM effect_intent_tombstone e WHERE e.effect_id>='ask-proceed-'||a.request_id||'-r'
        AND e.effect_id<'ask-proceed-'||a.request_id||'-r'||char(1114111))
    AND NOT EXISTS(SELECT 1 FROM effect_intent_tombstone e WHERE e.effect_id>='ask-answer-'||a.request_id
        AND e.effect_id<'ask-answer-'||a.request_id||char(1114111))"
    };
}

pub(crate) const RESOLUTION_ASKS_SQL: &str = concat!(
    resolution_sources_sql!(),
    " AND (a.recipient_kind!='parent_session' OR EXISTS(SELECT 1 FROM manager_task t
        WHERE t.background_task_id=a.task_id
        AND COALESCE(t.task_state,t.status_snapshot,'') NOT IN ('completed','error','cancelled','interrupt')))"
);

const RETIRE_RESOLUTION_ASKS_SQL: &str = concat!(
    "UPDATE ask_requests SET inbox_resolution_retired_at_ms=?1,
        inbox_resolution_retired_reason=CASE WHEN EXISTS(SELECT 1 FROM manager_task t
            WHERE t.background_task_id=ask_requests.task_id) THEN 'target_terminal' ELSE 'target_missing' END
     WHERE request_id IN (SELECT request_id FROM (",
    resolution_sources_sql!(),
    ") a WHERE a.recipient_kind='parent_session'
        AND (NOT EXISTS(SELECT 1 FROM manager_task t WHERE t.background_task_id=a.task_id)
            OR EXISTS(SELECT 1 FROM manager_task t WHERE t.background_task_id=a.task_id
                AND COALESCE(t.task_state,t.status_snapshot) IN ('completed','error','cancelled','interrupt'))))"
);

fn adopt_resolution_source(
    tx: &Transaction<'_>,
    ask: &AskRequest,
    now: i64,
    report: &mut super::AdoptionReport,
    unresolved: &mut BTreeMap<&'static str, usize>,
) -> rusqlite::Result<()> {
    if matches!(
        ask.purpose,
        AskPurpose::CampaignApproval
            | AskPurpose::ProviderConsent
            | AskPurpose::FlowInstallPolicy
            | AskPurpose::HireDecision
    ) {
        return Ok(());
    }
    let kind = if ask.auto_proceeded_at.is_some() {
        "proceed"
    } else if ask.recipient_kind == AskRecipientKind::User {
        "dismissed"
    } else {
        "canceled"
    };
    if target(tx, ask, false)?.is_none() {
        let family = if kind == "dismissed" {
            "user_answer"
        } else {
            "ask_auto_resolved"
        };
        *unresolved.entry(family).or_default() += 1;
        report.unresolved += 1;
        return Ok(());
    }
    if matches!(
        record_ask_resolution_conn(tx, ask, kind, ask.answer.as_deref(), now)?,
        Some(CoreNoticeOutcome::Inserted { .. })
    ) {
        report.adopted += 1;
    }
    Ok(())
}

/// Phone messages the host never acknowledged whose legacy intent is gone
/// and that no item carries. The unary `+` lets the key lookup use the inbox
/// key index, as in [`RESOLUTION_ASKS_SQL`].
pub(crate) const ORPHAN_PHONE_SQL: &str = "SELECT p.effect_id,p.session,p.client_message_id FROM phone_message p
    WHERE p.host_message_id IS NULL AND NOT EXISTS(SELECT 1 FROM effect_intent e WHERE e.effect_id=p.effect_id)
    AND NOT EXISTS(SELECT 1 FROM inbox_item i WHERE i.family='user_message' AND json_extract(i.source_json,'$.key')=+p.effect_id)";

fn adopt_orphan_phone_claim(
    tx: &Transaction<'_>,
    (effect, session, client): &(String, String, String),
    now: i64,
    report: &mut super::AdoptionReport,
) -> rusqlite::Result<()> {
    let Ok(recipient) = super::resolve_session_target_tx(tx, None, session)? else {
        report.unresolved += 1;
        return Ok(());
    };
    let result=insert_notice(tx,"user_message",format!("user_message:legacy-phone:{client}:{effect}"),&recipient,
        format!("An earlier phone message ({client}) was accepted, but its delivery record is unavailable. Read the original session history; core will not send another copy."),
        json!({"key":effect,"client_message_id":client,"session":session}),None,now)?;
    if let CoreNoticeOutcome::Inserted { item_id, .. } = result {
        tx.execute(
            "UPDATE inbox_item SET state='unconfirmed',legacy_effect_id=?2 WHERE item_id=?1",
            params![item_id, effect],
        )?;
        tx.execute("INSERT INTO inbox_alarm(kind,item_id,created_at_ms) VALUES('phone_claim_without_legacy_intent',?1,?2)",params![item_id,now])?;
        report.adopted += 1;
    }
    Ok(())
}

/// Undelivered tool-permission receipts, through `tool_permission_notice_pending`.
pub(crate) const PERMISSION_SOURCES_SQL: &str =
    "SELECT elicitation_id,purpose,body_json FROM tool_permission_notice
    WHERE delivered=0 ORDER BY created_at,elicitation_id";

fn adopt_permission_source(
    tx: &Transaction<'_>,
    (id, purpose, body): &(String, String, String),
    now: i64,
    report: &mut super::AdoptionReport,
) -> rusqlite::Result<()> {
    let (result, new) = recover_permission(tx, id, purpose, body, now)?;
    if new {
        report.adopted += 1;
    } else if matches!(result, Some(CoreNoticeOutcome::Unresolved { .. }) | None) {
        report.unresolved += 1;
    }
    Ok(())
}

impl AlfonsoCoreStore {
    /// Read the rows one adoption step works on, outside any write transaction.
    fn ask_adoption_rows<T>(
        &self,
        sql: &str,
        row: impl FnMut(&rusqlite::Row<'_>) -> rusqlite::Result<T>,
    ) -> Result<Vec<T>, CoreStoreError> {
        self.with_conn(|conn| {
            conn.prepare(sql)?
                .query_map([], row)?
                .collect::<rusqlite::Result<Vec<_>>>()
        })
    }

    /// Run `adopt` over `rows` in committed chunks of [`ADOPTION_CHUNK`], so
    /// other writers get the store between chunks. A step that took a second
    /// or more says so, so a slow boot can be traced to its step.
    fn adopt_ask_rows<T>(
        &self,
        step: &str,
        rows: &[T],
        started: std::time::Instant,
        report: &mut super::AdoptionReport,
        mut adopt: impl FnMut(&Transaction<'_>, &T, &mut super::AdoptionReport) -> rusqlite::Result<()>,
    ) -> Result<(), CoreStoreError> {
        for chunk in rows.chunks(ADOPTION_CHUNK) {
            *report = self.with_conn(|conn| {
                let tx = crate::board_generations::transaction_with_behavior(
                    conn,
                    TransactionBehavior::Immediate,
                )?;
                let mut chunk_report = report.clone();
                for row in chunk {
                    adopt(&tx, row, &mut chunk_report)?;
                }
                tx.commit_input()?;
                Ok(chunk_report)
            })?;
        }
        let elapsed = started.elapsed();
        if elapsed >= std::time::Duration::from_secs(1) {
            eprintln!(
                "[inbox] ask adoption step {step} took {} ms over {} row(s)",
                elapsed.as_millis(),
                rows.len()
            );
        }
        Ok(())
    }

    /// Upgrade all durable group-(b) sources before the scheduler starts. A
    /// source in host/plugin custody remains owned by its legacy intent. Only
    /// sources the legacy path left unfinished are read, each through an
    /// index, and every step commits in chunks. Every step is idempotent, so
    /// a restart part-way resumes where the last commit left off.
    pub fn inbox_adopt_group_b(&self, now: i64) -> Result<super::AdoptionReport, CoreStoreError> {
        let mut report = super::AdoptionReport::default();
        let started = std::time::Instant::now();
        let effects = self.ask_adoption_rows(LEGACY_EFFECTS_SQL, |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
        })?;
        self.adopt_ask_rows(
            "legacy_intents",
            &effects,
            started,
            &mut report,
            |tx, row, report| adopt_legacy_effect(tx, row, now, report),
        )?;
        // Filing order makes the insert order, so a backlog is delivered
        // oldest question first.
        let started = std::time::Instant::now();
        self.adopt_ask_rows(
            "retire_answers",
            &[()],
            started,
            &mut report,
            |tx, (), report| {
                report.retired += tx.execute(&retire_answer_update_sql(false), [now])?;
                Ok(())
            },
        )?;
        let started = std::time::Instant::now();
        let asks = self.ask_adoption_rows(OPEN_ASKS_SQL, crate::ask::row_to_ask)?;
        self.adopt_ask_rows(
            "open_asks",
            &asks,
            started,
            &mut report,
            |tx, ask, report| adopt_open_ask(tx, ask, now, report),
        )?;
        let started = std::time::Instant::now();
        self.adopt_ask_rows(
            "retire_resolutions",
            &[()],
            started,
            &mut report,
            |tx, (), report| {
                report.retired += tx.execute(RETIRE_RESOLUTION_ASKS_SQL, [now])?;
                Ok(())
            },
        )?;
        let started = std::time::Instant::now();
        let resolutions = self.ask_adoption_rows(RESOLUTION_ASKS_SQL, crate::ask::row_to_ask)?;
        let mut unresolved_resolutions = BTreeMap::new();
        self.adopt_ask_rows(
            "resolutions",
            &resolutions,
            started,
            &mut report,
            |tx, ask, report| {
                adopt_resolution_source(tx, ask, now, report, &mut unresolved_resolutions)
            },
        )?;
        for (family, count) in unresolved_resolutions {
            tracing::warn!(
                family,
                count,
                "pending ask resolutions have no unambiguous inbox target; left undelivered"
            );
        }
        let started = std::time::Instant::now();
        let phones =
            self.ask_adoption_rows(ORPHAN_PHONE_SQL, |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?;
        self.adopt_ask_rows(
            "phone_claims",
            &phones,
            started,
            &mut report,
            |tx, row, report| adopt_orphan_phone_claim(tx, row, now, report),
        )?;
        let started = std::time::Instant::now();
        let permissions = self.ask_adoption_rows(PERMISSION_SOURCES_SQL, |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?))
        })?;
        self.adopt_ask_rows(
            "permissions",
            &permissions,
            started,
            &mut report,
            |tx, row, report| adopt_permission_source(tx, row, now, report),
        )?;
        let started = std::time::Instant::now();
        self.adopt_ask_rows(
            "consent_outbox",
            &[()],
            started,
            &mut report,
            |tx, (), report| {
                let consent = super::adopt_b_consent::adopt_tx(tx, now)?;
                report.adopted += consent.adopted;
                report.unresolved += consent.unresolved;
                Ok(())
            },
        )?;
        let started = std::time::Instant::now();
        self.adopt_ask_rows("reconcile", &[()], started, &mut report, |tx, (), _| {
            adopt_a::reconcile_adopted_tx(tx, now).map(|_| ())
        })?;
        Ok(report)
    }
}

fn record_landed_ask_owner_seen(
    conn: &Connection,
    item: &super::InboxItem,
    id: &str,
    now: i64,
) -> rusqlite::Result<()> {
    let (Some("body"), InboxTarget::Head(head), Some(attempt), Some(revision), Content::Text(body)) = (
        item.landing_kind.as_deref(),
        &item.target,
        &item.attempt_id,
        item.source["revision"].as_i64(),
        &item.notice.content,
    ) else {
        return Ok(());
    };
    // The target may have moved since sending. Match the frozen address against the
    // addressee, and look for the question in the delivered notice, not its full source.
    let parent: Option<String> = conn
        .prepare_cached(
            "SELECT q.parent_session_id FROM ask_requests q JOIN inbox_attempt a
             ON json_extract(a.address_json,'$.session')=q.parent_session_id
             WHERE q.request_id=?1 AND q.recipient_kind='parent_session'
               AND a.attempt_id=?2 AND a.target_kind='head' AND a.target_id=?3
               AND a.sending_at_ms IS NOT NULL AND q.question<>'' AND instr(?4,q.question)>0",
        )?
        .query_row(params![id, attempt, head, body.text], |row| row.get(0))
        .optional()?;
    if let Some(parent) = parent {
        crate::ask::record_ask_owner_seen_conn(conn, id, &parent, now, Some(revision))?;
    }
    Ok(())
}

/// Positive presentation evidence, in the same transaction as the item landing.
/// Insertion and unknown outcomes never consume an ask or count a reminder.
pub(crate) fn settle_landed_conn(
    conn: &Connection,
    item_id: &str,
    now: i64,
) -> rusqlite::Result<()> {
    let Some(item) = super::load_item(conn, item_id)? else {
        return Ok(());
    };
    crate::awaited_work::delivery::landed(conn, &item, now)?;
    super::adopt_b_consent::settle_links(conn, &item, now)?;
    let Some(id) = item.source["key"].as_str() else {
        return Ok(());
    };
    if item.source["provider_consent_notice"] == true {
        conn.execute(
            "UPDATE ask_requests SET consent_notified_at=COALESCE(consent_notified_at,?2)
            WHERE request_id=?1 AND purpose='provider_consent' AND revision=?3
              AND COALESCE(answered_at,canceled_at,auto_proceeded_at)=?4",
            params![
                id,
                now,
                item.source["revision"].as_i64(),
                item.source["provider_consent_resolution_at"].as_i64()
            ],
        )?;
        return Ok(());
    }
    if let Some(purpose) = item.source["permission_purpose"].as_str() {
        conn.execute(
            "UPDATE tool_permission_notice SET delivered=1 WHERE elicitation_id=?1 AND purpose=?2 AND round=?3",
            params![id, purpose, crate::sql_int::bind(item.source["permission_body"]["round"].as_u64().unwrap_or(0))?],
        )?;
        return Ok(());
    }
    if let Some(kind) = item.source["resolution_kind"].as_str() {
        if kind == "dismissed" {
            conn.execute("UPDATE ask_requests SET delivered_at=COALESCE(delivered_at,?2),consumed_at=COALESCE(consumed_at,?2),claimed_at=NULL,claimed_by=NULL
                WHERE request_id=?1 AND revision=?3 AND operator_dismissed=1 AND canceled_at IS NOT NULL AND resolution='dismissed'",
                params![id,now,item.source["revision"].as_i64()])?;
        }
        return Ok(());
    }
    match item.family.as_str() {
        "user_clarification" => {
            // The producer stores the same zero-based index as the idempotency key.
            if let Some(index) = item.source["thread_index"].as_u64() {
                // Legacy adoption can default the index to zero when it cannot decode an effect ID.
                // Require the effect to actually identify the entry before stamping it.
                if item.source["legacy_unit"]
                    .as_str()
                    .is_none_or(|effect| effect == format!("ask-clarify-{id}-{index}"))
                {
                    crate::ask::thread::mark_delivered_conn(conn, id, index, now)?;
                }
            }
        }
        "user_answer" | "parent_answer_to_worker" => {
            conn.execute("UPDATE ask_requests SET consumed_at=COALESCE(consumed_at,?2),delivered_at=COALESCE(delivered_at,?2),
                resolution_at=?2,resolution='answered_delivered'
                WHERE request_id=?1 AND revision=?3 AND (?4 IS NULL OR COALESCE(form_round,1)=?4)
                AND answered_at IS NOT NULL AND canceled_at IS NULL AND resolution_at IS NULL",
                params![id, now, item.source["revision"].as_i64(),item.source["round"].as_i64()])?;
        }
        "ask_wake" | "parent_question_reminder" => {
            // Routing guidance is not another presentation of the question.
            if item.source["permission_unanswerable"] == true {
                return Ok(());
            }
            // The surviving legacy hand-off owns these counters for its own
            // delivery. Only a new inbox attempt counts an adopted unsent unit.
            if item.legacy_effect_id.is_some() && item.attempt_id.is_none() {
                return Ok(());
            }
            record_landed_ask_owner_seen(conn, &item, id, now)?;
            // The first confirmed presentation starts the parent's answer
            // window: the await deadline and reminder caps count from it.
            conn.execute(
                "UPDATE ask_requests SET reminder_count=reminder_count+1,last_reminded_at=?2,
                renudge_attempts=COALESCE(renudge_attempts,0)+1,last_renudged_at=?2,
                parent_delivered_at=COALESCE(parent_delivered_at,?2) WHERE request_id=?1
                AND revision=?3 AND answered_at IS NULL AND canceled_at IS NULL",
                params![id, now, item.source["revision"].as_i64()],
            )?;
        }
        _ => {}
    }
    Ok(())
}

#[cfg(test)]
mod adoption_plan_tests {
    use super::*;
    use crate::{dev_descriptor, open_migrated_for_tests, ScratchDir};
    use std::sync::{Arc, Mutex};

    #[derive(Clone, Default)]
    struct Logs(Arc<Mutex<Vec<(tracing::Level, String)>>>);

    impl tracing::Subscriber for Logs {
        fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
            true
        }
        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }
        fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
        fn enter(&self, _: &tracing::span::Id) {}
        fn exit(&self, _: &tracing::span::Id) {}
        fn event(&self, event: &tracing::Event<'_>) {
            struct Fields(String);
            impl tracing::field::Visit for Fields {
                fn record_debug(
                    &mut self,
                    field: &tracing::field::Field,
                    value: &dyn std::fmt::Debug,
                ) {
                    self.0.push_str(&format!("{}={value:?} ", field.name()));
                }
            }
            let mut fields = Fields(String::new());
            event.record(&mut fields);
            self.0
                .lock()
                .unwrap()
                .push((*event.metadata().level(), fields.0));
        }
    }

    fn store(name: &str) -> (ScratchDir, AlfonsoCoreStore) {
        let directory = ScratchDir::new(name);
        let descriptor = dev_descriptor(name, directory.join("store.db").to_string_lossy());
        let store = open_migrated_for_tests(&descriptor).unwrap();
        (directory, store)
    }

    #[test]
    fn adoption_keeps_pi_custody_when_a_legacy_intent_has_a_generation() {
        use prefrontal_core::effects::store::EffectStore;
        use prefrontal_core::effects::types::{EffectStatus, IntentOutcome, RecordIntentInput};

        let (_directory, store) = store("inbox-legacy-pi-generation");
        store
            .register_inbox_test_head("head", "pi", "head-session")
            .unwrap();
        let attempted = "enqueue-user-attempted";
        let unattempted = "enqueue-user-unattempted";
        for id in [attempted, unattempted] {
            store
                .record_intent(
                    &RecordIntentInput {
                        effect_id: id.into(),
                        task_id: None,
                        effect_type: "prompt_session".into(),
                        target_session: Some("head-session".into()),
                        owner_provider: "pi-plugin:head-session".into(),
                        intent_epoch: 0,
                        transport: Some("pi_plugin".into()),
                        payload_json: r#"{"parts":[{"type":"text","text":"Phone message"}]}"#
                            .into(),
                        reconcile_deadline: None,
                    },
                    1,
                )
                .unwrap();
            store
                .settle_intent(id, 0, &IntentOutcome::NotSent, 2)
                .unwrap();
        }
        store
            .seed_legacy_pi_delivery_generation(attempted, 17)
            .unwrap();

        assert_eq!(store.inbox_adopt_group_b(3).unwrap().adopted, 2);
        assert_eq!(store.inbox_adopt_group_b(4).unwrap().adopted, 0);
        assert_eq!(
            store.get_intent(attempted).unwrap().unwrap().status,
            EffectStatus::NotSent
        );
        assert_eq!(
            store.get_intent(unattempted).unwrap().unwrap().status,
            EffectStatus::Superseded
        );
    }

    /// EXPLAIN QUERY PLAN detail lines for `sql`, every parameter bound to NULL.
    fn plan(conn: &Connection, sql: &str) -> Vec<String> {
        let mut statement = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
        let nulls = vec![rusqlite::types::Null; statement.parameter_count()];
        statement
            .query_map(rusqlite::params_from_iter(nulls), |row| {
                row.get::<_, String>(3)
            })
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap()
    }

    #[test]
    fn foreground_ask_answer_respects_message_ownership_by_request() {
        let (_directory, store) = store("foreground-ask-answer");
        store.with_conn(|conn| conn.execute_batch(
            "INSERT INTO ask_requests(request_id, recipient_kind, asker_session_id, question,
                 asked_at, answer, answered_at, revision) VALUES
                 ('tool-ask','parent_session','worker','Question',1,'Use A',2,1),
                 ('message-ask','parent_session','worker','Question',1,'Use B',2,1);
             INSERT INTO inbox_item(item_id, principal, delegated_source, target_kind, target_id,
                 family, source_json, idempotency_key, notice_json, attention, deliver_after_ms, created_at_ms)
             VALUES ('tool-item','head','core','worker','worker','parent_answer_to_worker',
                     '{\"key\":\"tool-ask\",\"revision\":1}','tool-key','{}','wake',2,2),
                    ('message-item','head','core','worker','worker','parent_answer_to_worker',
                     '{\"key\":\"message-ask\",\"revision\":1,\"message_delivery_owned\":true}',
                     'message-key','{}','wake',2,2);",
        )).unwrap();

        assert_eq!(
            store
                .inbox_take_ask_tool_answer("tool-ask", Some(1), 3)
                .unwrap(),
            Some("Use A".into())
        );
        assert_eq!(
            store
                .inbox_take_ask_tool_answer("message-ask", Some(1), 3)
                .unwrap(),
            None
        );
        store.with_read(|conn| {
            let reason: String = conn.query_row(
                "SELECT retired_reason FROM inbox_item WHERE item_id='tool-item' AND state='retired'",
                [],
                |row| row.get(0),
            )?;
            assert_eq!(reason, "obsolete");
            let consumed: Option<i64> = conn.query_row(
                "SELECT consumed_at FROM ask_requests WHERE request_id='message-ask'",
                [],
                |row| row.get(0),
            )?;
            assert_eq!(consumed, None);
            Ok(())
        }).unwrap();
    }

    #[test]
    fn seat_tool_permission_results_retire_once_on_insert_and_after_scope_end_recovery() {
        let (_directory, store) = store("inbox-seat-permission-settled");
        let log = Logs::default();
        let _guard = tracing::subscriber::set_default(log.clone());
        store.with_conn(|conn| {
            conn.execute_batch(
                "INSERT INTO session_scope(scope_ref,kind,scope_epoch,harness,attempt_session,bound_session,created_at,updated_at)
                 VALUES('44444444444444444444444444444444','worker',1,'broca','consult-seat','consult-seat',1,1);"
            )?;
            for (id, adopting) in [("acc_insert", false), ("acc_recover", true)] {
                let body = json!({"asker":{"scope_ref":"44444444444444444444444444444444","scope_epoch":1}}).to_string();
                conn.execute(
                    "INSERT INTO tool_permission_notice (elicitation_id,purpose,body_json,delivered,created_at) VALUES (?1,'settled',?2,0,1)",
                    params![id, body],
                )?;
                if adopting {
                    conn.execute("UPDATE session_scope SET removed_at=2,scope_epoch=2", [])?;
                }
                for _ in 0..2 {
                    assert!(record_permission_result_conn(conn, id, "settled", &body, 2, adopting)?.is_none());
                }
                let delivered: bool = conn.query_row(
                    "SELECT delivered FROM tool_permission_notice WHERE elicitation_id=?1 AND purpose='settled'",
                    [id], |row| row.get(0),
                )?;
                assert!(delivered);
            }
            assert_eq!(conn.query_row("SELECT count(*) FROM inbox_item", [], |row| row.get::<_, i64>(0))?, 0);
            Ok(())
        }).unwrap();
        assert!(store.pending_tool_permission_notices().unwrap().is_empty());
        let logs = log.0.lock().unwrap();
        let retired: Vec<_> = logs
            .iter()
            .filter(|(_, fields)| fields.contains("retire_seat_permission_result"))
            .collect();
        assert_eq!(retired.len(), 2, "{logs:?}");
        assert!(retired
            .iter()
            .all(|(_, fields)| fields.contains("consult-seat")
                && fields.contains("44444444444444444444444444444444")));
    }

    #[test]
    fn permission_result_without_an_inbox_target_is_retired_once() {
        let (_directory, store) = store("inbox-unroutable-permission-settled");
        let log = Logs::default();
        let _guard = tracing::subscriber::set_default(log.clone());
        let scope = "44444444444444444444444444444444";
        let body = json!({"asker":{"scope_ref":scope,"scope_epoch":1}}).to_string();
        store
            .with_conn(|conn| {
                // A head without an agent violates the schema, but recovery must
                // still drop a receipt if the live scope cannot route it.
                conn.pragma_update(None, "ignore_check_constraints", true)?;
                conn.execute(
                    "INSERT INTO session_scope(scope_ref,kind,scope_epoch,harness,created_at,updated_at)
                     VALUES(?1,'head',1,'broca',1,1)",
                    [scope],
                )?;
                conn.pragma_update(None, "ignore_check_constraints", false)?;
                conn.execute(
                    "INSERT INTO tool_permission_notice(elicitation_id,purpose,body_json,delivered,created_at)
                     VALUES('acc_unroutable','settled',?1,0,1)",
                    [&body],
                )?;
                for _ in 0..2 {
                    assert!(record_permission_result_conn(conn, "acc_unroutable", "settled", &body, 2, true)?.is_none());
                }
                Ok(())
            })
            .unwrap();
        assert!(store.pending_tool_permission_notices().unwrap().is_empty());
        let logs = log.0.lock().unwrap();
        let retired: Vec<_> = logs
            .iter()
            .filter(|(_, fields)| fields.contains("asker_scope_has_no_inbox_target"))
            .collect();
        assert_eq!(retired.len(), 1, "{logs:?}");
        assert!(retired[0].1.contains("asker_scope_kind=Some(\"head\")"));
    }

    #[test]
    fn el_settled_receipt_is_consumed_without_agent_result_on_insert_and_recovery() {
        let (_directory, store) = store("inbox-card-settled");
        store.with_conn(|conn| {
            for adopting in [false, true] {
                conn.execute(
                    "INSERT OR REPLACE INTO tool_permission_notice (elicitation_id,purpose,body_json,delivered,created_at) VALUES ('el_card','settled','{}',0,1)",
                    [],
                )?;
                assert!(record_permission_result_conn(conn, "el_card", "settled", "{}", 2, adopting)?.is_none());
                let delivered: bool = conn.query_row(
                    "SELECT delivered FROM tool_permission_notice WHERE elicitation_id='el_card' AND purpose='settled'",
                    [], |row| row.get(0),
                )?;
                assert!(delivered, "adopting={adopting}");
                let items: i64 = conn.query_row("SELECT count(*) FROM inbox_item", [], |row| row.get(0))?;
                assert_eq!(items, 0);
            }
            Ok(())
        }).unwrap();
    }

    #[test]
    fn ask_adoption_queries_use_indexes() {
        let (_directory, store) = store("inbox-ask-adoption-plans");
        let reminders = crate::effects::retire_resolved_ask_reminders_sql();
        let retire_answers = retire_answer_update_sql(false);
        let ask_lookup = "SELECT request_id FROM ask_requests WHERE request_id IN (?2,?3) AND ?1='ask-cancel-'||request_id";
        // (name, statement, an index the plan must name, JSON of looked-up rows allowed)
        let statements: [(&str, &str, &str, bool); 15] = [
            (
                "legacy intents: unsettled",
                LEGACY_EFFECTS_SQL,
                "(status=?)",
                false,
            ),
            (
                "legacy intents: completed",
                LEGACY_EFFECTS_SQL,
                "(effect_id>? AND effect_id<?)",
                false,
            ),
            (
                "legacy intents: adopted",
                LEGACY_EFFECTS_SQL,
                "SEARCH l USING PRIMARY KEY (effect_id=?)",
                false,
            ),
            ("legacy intent ask", ask_lookup, "(request_id=?)", false),
            (
                "prior unit",
                LEGACY_PRIOR_UNIT_SQL,
                "(target_kind=? AND target_id=?",
                false,
            ),
            (
                "queue owned",
                LEGACY_QUEUE_OWNED_SQL,
                "(session_id=?)",
                true,
            ),
            ("open asks", OPEN_ASKS_SQL, "ask_requests_inbox_open", false),
            (
                "retire answers",
                &retire_answers,
                "ask_requests_inbox_open",
                false,
            ),
            (
                "ask represented",
                ASK_REPRESENTED_SQL,
                "inbox_item_source_key",
                false,
            ),
            (
                "clarification represented",
                CLARIFICATION_REPRESENTED_SQL,
                "inbox_item_source_key",
                false,
            ),
            (
                "resolutions",
                RESOLUTION_ASKS_SQL,
                "ask_requests_inbox_resolution",
                false,
            ),
            (
                "retire resolutions",
                RETIRE_RESOLUTION_ASKS_SQL,
                "ask_requests_inbox_resolution",
                false,
            ),
            (
                "orphan phone claims",
                ORPHAN_PHONE_SQL,
                "phone_message_unacknowledged",
                false,
            ),
            (
                "permission sources",
                PERMISSION_SOURCES_SQL,
                "tool_permission_notice_pending",
                false,
            ),
            (
                "consent unit",
                super::super::adopt_b_consent::CONSENT_UNIT_SQL,
                "inbox_item_source_key",
                false,
            ),
        ];
        let partial = [
            "ask_requests_inbox_open",
            "ask_requests_inbox_resolution",
            "phone_message_unacknowledged",
        ];
        store
            .with_conn(|conn| {
                let mut checks = statements.to_vec();
                checks.push((
                    "retire resolved ask items",
                    crate::effects::RETIRE_RESOLVED_ASK_ITEMS_SQL,
                    "inbox_item_source_key",
                    false,
                ));
                checks.push((
                    "retire resolved ask reminders",
                    reminders.as_str(),
                    "(status=?)",
                    true,
                ));
                for (name, sql, index, row_json) in checks {
                    let lines = plan(conn, sql);
                    eprintln!("plan {name}: {lines:?}");
                    assert!(
                        lines.iter().any(|line| line.contains(index)),
                        "{name} must use {index}: {lines:?}"
                    );
                    for line in &lines {
                        if !line.starts_with("SCAN") || line == "SCAN CONSTANT ROW" {
                            continue;
                        }
                        // A scan may only walk a partial index of open work, or
                        // the JSON of a row the statement already found by key.
                        let open_work = partial
                            .iter()
                            .any(|index| line.contains(&format!("INDEX {index}")));
                        let row_json_scan = row_json && line.contains("VIRTUAL TABLE");
                        assert!(
                            open_work || row_json_scan,
                            "{name} scans more than open work: {lines:?}"
                        );
                    }
                }
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn recurring_notice_refusals_log_once_per_target_and_family() {
        let (_directory, store) = store("inbox-ask-refusal-logs");
        let logs = Logs::default();
        tracing::subscriber::with_default(logs.clone(), || {
            for now in [10, 20] {
                store
                    .with_conn(|conn| {
                        for (task, family) in [
                            ("one", "parent_answer_to_worker"),
                            ("two", "parent_answer_to_worker"),
                            ("one", "ask_wake"),
                        ] {
                            assert!(matches!(
                                insert_notice(
                                    conn,
                                    family,
                                    format!("{family}-{task}-{now}"),
                                    &InboxTarget::Worker(task.into()),
                                    "notice".into(),
                                    json!({}),
                                    None,
                                    now,
                                )?,
                                CoreNoticeOutcome::Refused { .. }
                            ));
                        }
                        Ok(())
                    })
                    .unwrap();
            }
        });
        let events = logs.0.lock().unwrap();
        let refusals = events
            .iter()
            .filter(|(_, text)| text.contains("inbox refused an ask notice"))
            .collect::<Vec<_>>();
        assert_eq!(refusals.len(), 3, "{events:?}");
        assert!(refusals
            .iter()
            .all(|(level, text)| *level == tracing::Level::ERROR && text.contains("target_id=")));
        store
            .with_conn(|conn| {
                let alarms: i64 =
                    conn.query_row("SELECT count(*) FROM inbox_alarm", [], |r| r.get(0))?;
                assert_eq!(alarms, 6);
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn drains_answer_retirement_skips_idle_writer() {
        let (_directory, store) = store("drains-idle-answer-retirement");
        let held = store.write_ledger_gate.lock().unwrap();
        std::thread::scope(|scope| {
            let (send, receive) = std::sync::mpsc::channel();
            let store = &store;
            scope.spawn(move || {
                let _ = send.send(store.inbox_retire_undeliverable_ask_answers(100));
            });
            let result = receive.recv_timeout(std::time::Duration::from_secs(2));
            drop(held);
            assert_eq!(
                result
                    .expect("idle retirement must not acquire the writer")
                    .unwrap(),
                0
            );
        });
    }

    #[test]
    fn drains_answer_retirement_bounds_each_writer_batch() {
        let (_directory, store) = store("drains-bounded-answer-retirement");
        store.with_conn(|conn| conn.execute_batch(
            "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<202)
             INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,task_id,
                 parent_session_id,question,asked_at,answer,answered_at)
             SELECT 'ask-'||i,'parent_session','gone-session','gone','parent','question',i,'answer',2 FROM n;"
        )).unwrap();
        assert_eq!(
            store.inbox_retire_undeliverable_ask_answers(100).unwrap(),
            200
        );
        assert_eq!(
            store.inbox_retire_undeliverable_ask_answers(101).unwrap(),
            2
        );
        assert_eq!(
            store.inbox_retire_undeliverable_ask_answers(102).unwrap(),
            0
        );
        let retired = store
            .with_read(|conn| {
                conn.query_row(
            "SELECT count(*) FROM ask_requests WHERE inbox_answer_retired_reason='target_missing'",
            [], |row| row.get::<_, i64>(0)
        )
            })
            .unwrap();
        assert_eq!(retired, 202);
    }

    #[test]
    fn drains_answer_retirement_rechecks_resumed_workers_and_delivered_answers() {
        let (_directory, store) = store("drains-rechecked-answer-retirement");
        store.with_conn(|conn| conn.execute_batch(
            "INSERT INTO manager_task(background_task_id,parent_session_id,task_state,status_snapshot,
                recovery_state,row_version,time_created,time_updated)
             VALUES('done','parent','completed','completed','terminal',1,1,1);
             INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,task_id,
                parent_session_id,question,asked_at,answer,answered_at)
             VALUES('resumed','parent_session','session','done','parent','question',1,'answer',2),
                   ('delivered','parent_session','gone-session','gone','parent','question',1,'answer',2);"
        )).unwrap();
        let ids = store.with_read(retire_answer_candidates).unwrap();
        assert_eq!(ids.len(), 2);
        store.with_conn(|conn| conn.execute_batch(
            "UPDATE manager_task SET task_state='running',recovery_state='live' WHERE background_task_id='done';
             UPDATE ask_requests SET delivered_at=3 WHERE request_id='delivered';"
        )).unwrap();
        assert_eq!(store.retire_ask_answer_ids(&ids, 100).unwrap(), 0);
        assert_eq!(
            store
                .with_read(|conn| {
                    conn.query_row(
            "SELECT count(*) FROM ask_requests WHERE inbox_answer_retired_reason IS NOT NULL",
            [], |row| row.get::<_, i64>(0)
        )
                })
                .unwrap(),
            0
        );
    }

    #[test]
    fn parent_answer_retirement_is_independent_and_resets_for_new_sources() {
        let (_directory, store) = store("inbox-parent-answer-retirement");
        store.with_conn(|conn| {
            conn.execute_batch(
                "INSERT INTO manager_task(background_task_id,parent_session_id,substrate,task_state,
                    status_snapshot,recovery_state,session_id,started_at,row_version,time_created,time_updated)
                 VALUES('done','parent','broca','completed','completed','terminal','done-session',1,1,1,1),
                       ('failed','parent','broca','error','error','terminal','failed-session',1,1,1,1),
                       ('canceled','parent','broca','cancelled','cancelled','terminal','canceled-session',1,1,1,1),
                       ('interrupted','parent','broca','interrupt','interrupt','terminal','interrupted-session',1,1,1,1);
                 INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,task_id,parent_session_id,
                    question,asked_at,answer,answered_at,inbox_resolution_retired_reason,inbox_resolution_retired_at_ms)
                 VALUES('missing','parent_session','gone-session','gone','parent','question',1,'answer',2,'target_missing',3),
                       ('done','parent_session','done-session','done','parent','question',1,'answer',2,NULL,NULL),
                       ('failed','parent_session','failed-session','failed','parent','question',1,'answer',2,NULL,NULL),
                       ('canceled','parent_session','canceled-session','canceled','parent','question',1,'answer',2,NULL,NULL),
                       ('interrupted','parent_session','interrupted-session','interrupted','parent','question',1,'answer',2,NULL,NULL);",
            )
        }).unwrap();
        let report = store.inbox_adopt_group_b(10).unwrap();
        assert_eq!(report.retired, 5);
        assert_eq!(report.adopted, 0);
        assert_eq!(
            store.inbox_adopt_group_b(20).unwrap(),
            super::super::AdoptionReport::default()
        );
        store.with_conn(|conn| {
            let retired = conn.prepare(
                "SELECT request_id,inbox_answer_retired_reason,inbox_answer_retired_at_ms
                 FROM ask_requests ORDER BY request_id",
            )?.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, i64>(2)?)))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            assert_eq!(retired, [
                ("canceled".into(), "target_terminal".into(), 10),
                ("done".into(), "target_terminal".into(), 10),
                ("failed".into(), "target_terminal".into(), 10),
                ("interrupted".into(), "target_terminal".into(), 10),
                ("missing".into(), "target_missing".into(), 10),
            ]);
            let untouched: i64 = conn.query_row(
                "SELECT count(*) FROM ask_requests WHERE answered_at=2 AND delivered_at IS NULL AND consumed_at IS NULL",
                [], |r| r.get(0),
            )?;
            assert_eq!(untouched, 5);
            conn.execute("UPDATE ask_requests SET answered_at=4 WHERE request_id='missing'", [])?;
            let markers: (Option<String>, Option<i64>, String, i64) = conn.query_row(
                "SELECT inbox_answer_retired_reason,inbox_answer_retired_at_ms,
                    inbox_resolution_retired_reason,inbox_resolution_retired_at_ms
                 FROM ask_requests WHERE request_id='missing'", [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )?;
            assert_eq!(markers, (None, None, "target_missing".into(), 3));
            conn.execute("UPDATE ask_requests SET revision=revision+1 WHERE request_id='done'", [])?;
            let markers: (Option<String>, Option<i64>) = conn.query_row(
                "SELECT inbox_answer_retired_reason,inbox_answer_retired_at_ms FROM ask_requests WHERE request_id='done'",
                [], |r| Ok((r.get(0)?, r.get(1)?)),
            )?;
            assert_eq!(markers, (None, None));
            Ok(())
        }).unwrap();
    }

    #[test]
    fn resolution_adoption_candidates_are_undelivered_with_live_tasks() {
        let (_directory, store) = store("inbox-resolution-candidates");
        store
            .with_conn(|conn| {
                conn.execute_batch(
                    "INSERT INTO manager_task(background_task_id,parent_session_id,substrate,task_state,
                        status_snapshot,recovery_state,session_id,started_at,row_version,time_created,time_updated)
                     VALUES('live','parent','broca','running','running','active','live-session',1,1,1,1),
                           ('done','parent','broca','completed','completed','active','done-session',1,1,1,1),
                           ('failed','parent','broca','error','error','active','failed-session',1,1,1,1),
                           ('canceled','parent','broca','cancelled','cancelled','active','canceled-session',1,1,1,1);
                     INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,task_id,parent_session_id,
                         question,asked_at,canceled_at,resolution_at,delivered_at,consumed_at)
                     VALUES('delivered','parent_session','live-session','live','parent','old question',1,2,2,3,NULL),
                           ('consumed','parent_session','live-session','live','parent','old question',1,2,2,NULL,3),
                           ('spec-ruling-application-failed-campaign','parent_session','campaign','campaign','parent','old question',1,2,2,NULL,NULL),
                           ('terminal','parent_session','done-session','done','parent','old question',1,2,2,NULL,NULL),
                           ('failed','parent_session','failed-session','failed','parent','old question',1,2,2,NULL,NULL),
                           ('canceled','parent_session','canceled-session','canceled','parent','old question',1,2,2,NULL,NULL),
                           ('pending','parent_session','live-session','live','parent','old question',1,2,2,NULL,NULL);",
                )
            })
            .unwrap();
        let candidates = store
            .ask_adoption_rows(RESOLUTION_ASKS_SQL, |row| {
                row.get::<_, String>("request_id")
            })
            .unwrap();
        assert_eq!(candidates, ["pending"]);
        let report = store.inbox_adopt_group_b(10).unwrap();
        assert_eq!(report.adopted, 1);
        assert_eq!(report.retired, 4);
        assert_eq!(report.unresolved, 0);
        store
            .with_conn(|conn| {
                let mut statement = conn.prepare(
                    "SELECT request_id,inbox_resolution_retired_reason,inbox_resolution_retired_at_ms
                     FROM ask_requests WHERE inbox_resolution_retired_reason IS NOT NULL ORDER BY request_id",
                )?;
                let retired = statement
                    .query_map([], |r| {
                        Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, i64>(2)?))
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                assert_eq!(
                    retired,
                    [
                        ("canceled".into(), "target_terminal".into(), 10),
                        ("failed".into(), "target_terminal".into(), 10),
                        ("spec-ruling-application-failed-campaign".into(), "target_missing".into(), 10),
                        ("terminal".into(), "target_terminal".into(), 10),
                    ]
                );
                let unchanged: i64 = conn.query_row(
                    "SELECT count(*) FROM ask_requests WHERE inbox_resolution_retired_reason IS NOT NULL
                     AND delivered_at IS NULL AND consumed_at IS NULL AND resolution_at=2",
                    [], |r| r.get(0),
                )?;
                assert_eq!(unchanged, 4);
                let keys = conn.prepare("SELECT json_extract(source_json,'$.key') FROM inbox_item")?
                    .query_map([], |r| r.get::<_, String>(0))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                assert_eq!(keys, ["pending"]);
                conn.execute("UPDATE manager_task SET task_state='running',status_snapshot='running' WHERE background_task_id='done'", [])?;
                Ok(())
            })
            .unwrap();
        // A worker continuing later must not resurrect its old cancellation.
        assert_eq!(
            store.inbox_adopt_group_b(20).unwrap(),
            super::super::AdoptionReport::default()
        );
        store.with_conn(|conn| {
            let retired_at: i64 = conn.query_row(
                "SELECT inbox_resolution_retired_at_ms FROM ask_requests WHERE request_id='terminal'", [], |r| r.get(0)
            )?;
            assert_eq!(retired_at, 10);
            conn.execute("UPDATE ask_requests SET revision=revision+1,canceled_at=30,resolution_at=30 WHERE request_id='terminal'", [])?;
            let retirement: (Option<String>, Option<i64>) = conn.query_row(
                "SELECT inbox_resolution_retired_reason,inbox_resolution_retired_at_ms FROM ask_requests WHERE request_id='terminal'", [], |r| Ok((r.get(0)?, r.get(1)?))
            )?;
            assert_eq!(retirement, (None, None));
            Ok(())
        }).unwrap();
        let candidates = store
            .ask_adoption_rows(RESOLUTION_ASKS_SQL, |row| {
                row.get::<_, String>("request_id")
            })
            .unwrap();
        assert_eq!(candidates, ["terminal"]);
    }

    #[test]
    fn pending_resolution_with_unresolved_recipient_warns_once_per_family_per_boot() {
        let (_directory, store) = store("inbox-resolution-ambiguous");
        store
            .with_conn(|conn| {
                // The worker still exists, but neither ask's old session is its
                // current session. Boot must not guess a new recipient.
                conn.execute_batch(
                    "INSERT INTO manager_task(background_task_id,parent_session_id,substrate,task_state,
                        status_snapshot,recovery_state,session_id,started_at,row_version,time_created,time_updated)
                     VALUES('live','parent','broca','running','running','active','current-session',1,1,1,1);
                     INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,task_id,parent_session_id,
                         question,asked_at,canceled_at,resolution_at)
                     VALUES('pending-one','parent_session','old-one','live','parent','question',1,2,2),
                           ('pending-two','parent_session','old-two','live','parent','question',1,2,2);",
                )
            })
            .unwrap();
        for now in [10, 20] {
            let logs = Logs::default();
            let report = tracing::subscriber::with_default(logs.clone(), || {
                store.inbox_adopt_group_b(now).unwrap()
            });
            assert_eq!(report.adopted, 0);
            assert_eq!(report.retired, 0);
            assert_eq!(report.unresolved, 2);
            let events = logs.0.lock().unwrap();
            assert_eq!(events.len(), 1, "{events:?}");
            assert_eq!(events[0].0, tracing::Level::WARN);
            assert!(events[0].1.contains("family=\"ask_auto_resolved\""));
            assert!(events[0].1.contains("count=2"));
        }
        store
            .with_conn(|conn| {
                for table in ["inbox_item", "inbox_alarm"] {
                    let count: i64 =
                        conn.query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0))?;
                    assert_eq!(count, 0, "{table}");
                }
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn ask_adoption_over_resolved_history_is_fast_and_adopts_nothing() {
        // The shape of an old store: thousands of parent asks cancelled long
        // ago, never marked delivered, whose cancel intents retention pruned
        // (leaving tombstones), beside thousands of settled reminder intents.
        // Two thousand more cancelled asks have no intent and no tombstone, and
        // their task no longer exists, so boot retires their resolution sources.
        let (_directory, store) = store("inbox-ask-adoption-history");
        store
            .with_conn(|conn| {
                conn.execute_batch(
                    "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<8000)
                     INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,task_id,parent_session_id,
                         question,asked_at,canceled_at)
                     SELECT 'old-ask-'||i,'parent_session','worker-'||i,'gone-task-'||i,'parent','old question',i,i+1 FROM n;
                     WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<6000)
                     INSERT INTO effect_intent_tombstone(effect_id,task_id,effect_type,status,settled_at)
                     SELECT 'ask-cancel-old-ask-'||i,NULL,'prompt_session','completed',i+2 FROM n;
                     WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<8000)
                     INSERT INTO effect_intent(effect_id,effect_type,target_session,owner_provider,intent_epoch,
                         payload_json,status,created_at,settled_at)
                     SELECT 'renudge-old-'||i,'prompt_session','parent','pi-plugin:parent',0,
                         json_object('ask_reminder',json_object('asks',json_array(json_object('ask_id','old-ask-'||i)))),
                         'completed',i,i+1 FROM n;",
                )
            })
            .unwrap();
        let started = std::time::Instant::now();
        let report = store.inbox_adopt_group_b(10_000).unwrap();
        let elapsed = started.elapsed();
        eprintln!("ask adoption over resolved history: {elapsed:?}");
        assert_eq!(report.adopted, 0);
        assert!(
            elapsed < std::time::Duration::from_secs(5),
            "ask adoption over resolved history took {elapsed:?}"
        );
        let started = std::time::Instant::now();
        assert_eq!(store.inbox_adopt_group_b(10_001).unwrap().adopted, 0);
        assert!(started.elapsed() < std::time::Duration::from_secs(5));
    }
}
