//! Durable owner instructions carried into a worker's replacement conversation.

use rusqlite::params;
use serde_json::Value;
use std::collections::HashSet;

use crate::AlfonsoCoreStore;

#[derive(Debug, PartialEq, Eq)]
pub struct FreshSessionHeadMessage {
    pub sent_at: i64,
    pub text: String,
}

impl AlfonsoCoreStore {
    /// Read owner sends across all of a task's sessions, not from a possibly unreadable
    /// runner transcript. Prompts deferred during authentication or while waiting for a
    /// worker slot use the same effect journal as immediate sends once released. The
    /// input marker excludes launch briefs and core notices.
    pub fn fresh_session_head_messages(
        &self,
        task_id: &str,
    ) -> Result<Vec<FreshSessionHeadMessage>, String> {
        self.with_read(|conn| {
            let mut messages = Vec::new();
            let mut stmt = conn.prepare(
                "SELECT effect_id, created_at, payload_json FROM effect_intent e
                 WHERE task_id=?1 AND effect_type='prompt_session'
                   AND status IN ('completed','sent_pending','outcome_unknown','waiting_on_run')
                   AND json_extract(CASE WHEN json_valid(payload_json) THEN payload_json ELSE '{}' END,
                                    '$.substrate_send_input')='owner_prompt'
                   AND NOT EXISTS(SELECT 1 FROM inbox_item i WHERE i.legacy_effect_id=e.effect_id
                                  AND i.family='parent_answer_to_worker')
                 ORDER BY created_at,effect_id",
            )?;
            let rows = stmt.query_map(params![task_id], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?, row.get::<_, String>(2)?))
            })?;
            for row in rows {
                let (id, sent_at, payload) = row?;
                let payload: Value = serde_json::from_str(&payload).unwrap_or_default();
                let parts: Vec<&str> = payload["parts"].as_array().into_iter().flatten()
                    .filter_map(|part| part["text"].as_str()).collect();
                let text = if payload["substrate_session_send_frame"] == true {
                    // Owner-triggered first sends carry a core handoff before the owner's
                    // prompt. New sends keep those as separate parts; older ones used a
                    // single reminder envelope followed by the prompt.
                    if parts.len() == 2 {
                        parts[1].to_owned()
                    } else {
                        parts.join("\n").rsplit_once("</system-reminder>\n\n")
                            .map(|(_, text)| text.to_owned()).unwrap_or_default()
                    }
                } else { parts.join("\n") };
                if !text.trim().is_empty() {
                    messages.push((sent_at, id, text));
                }
            }
            // Inbox answers retain their full source even when the wire notice was only
            // an excerpt. Use the timestamp recorded when sending, not a later receipt.
            let mut inbox_asks = HashSet::new();
            let mut stmt = conn.prepare(
                "SELECT i.item_id,json_extract(i.source_json,'$.key'),
                        COALESCE(a.sending_at_ms,e.created_at,i.terminal_at_ms),
                        COALESCE(json_extract(i.source_json,'$.full_text'),json_extract(i.notice_json,'$.content.text'))
                 FROM inbox_item i
                 LEFT JOIN inbox_attempt a ON a.attempt_id=i.attempt_id
                 LEFT JOIN effect_intent e ON e.effect_id=i.legacy_effect_id
                 WHERE i.target_kind='worker' AND i.target_id=?1 AND i.family='parent_answer_to_worker'
                   AND i.state IN ('landed','unconfirmed','in_flight')
                   AND COALESCE(a.sending_at_ms,e.created_at,i.terminal_at_ms) IS NOT NULL",
            )?;
            let rows = stmt.query_map(params![task_id], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?,
                    row.get::<_, i64>(2)?, row.get::<_, Option<String>>(3)?))
            })?;
            for row in rows {
                let (id, ask, sent_at, text) = row?;
                if let Some(text) = text.filter(|text| !text.trim().is_empty()) {
                    inbox_asks.extend(ask);
                    messages.push((sent_at, id, text));
                }
            }
            // Held tool replies do not use prompt effects or inbox delivery. Their ask
            // keeps the answer after the runner acknowledges and deletes the pending
            // tool-result delivery record.
            // Older prompt-delivered answers also keep their delivery stamp on the ask.
            // A live tool waiter claims consumption before returning the answer; include
            // that reply attempt even if the worker's session hit its context limit
            // before the runner acknowledged delivery.
            let mut stmt = conn.prepare(
                "SELECT a.request_id,
                        CASE WHEN EXISTS(SELECT 1 FROM held_worker_ask h WHERE h.request_id=a.request_id)
                             THEN a.answered_at ELSE COALESCE(a.delivered_at,a.consumed_at) END,a.answer
                 FROM ask_requests a
                 WHERE a.task_id=?1 AND a.recipient_kind='parent_session'
                   AND a.answered_at IS NOT NULL AND a.answer IS NOT NULL AND a.canceled_at IS NULL
                   AND (a.delivered_at IS NOT NULL OR a.consumed_at IS NOT NULL OR EXISTS(
                       SELECT 1 FROM held_worker_ask h WHERE h.request_id=a.request_id
                         AND h.task_id=?1 AND h.state IN ('published','acked')))",
            )?;
            let rows = stmt.query_map(params![task_id], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?, row.get::<_, String>(2)?))
            })?;
            for row in rows {
                let (id, sent_at, text) = row?;
                if !inbox_asks.contains(&id) && !text.trim().is_empty() {
                    messages.push((sent_at, id, text));
                }
            }
            messages.sort_by(|a, b| (a.0, &a.1).cmp(&(b.0, &b.1)));
            Ok(messages.into_iter().map(|(sent_at, _, text)| FreshSessionHeadMessage { sent_at, text }).collect())
        }).map_err(|error| error.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn fresh_session_head_messages_use_task_and_owner_provenance_not_effect_names() {
        let scratch = crate::ScratchDir::new("fresh-session-head-messages");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "fresh-session-head-messages",
            scratch.join("store.db").to_string_lossy(),
        ))
        .unwrap()
        .with_test_scratch(scratch);
        store.with_conn(|conn| {
            for (id, task, marker, state, at, text) in [
                ("custom-key-queued", "worker", "owner_prompt", "completed", 200, "Queued follow-up released"),
                ("custom-key-held", "worker", "owner_prompt", "waiting_on_run", 100, "Auth-held steer released"),
                ("steer-core", "worker", "brief", "completed", 300, "Core-generated nudge"),
                ("steer-other", "other-worker", "owner_prompt", "completed", 400, "Another worker's scope"),
                ("steer-refused", "worker", "owner_prompt", "terminal", 500, "Refused message"),
                ("steer-not-sent", "worker", "owner_prompt", "not_sent", 600, "Unsent message"),
                ("steer-superseded", "worker", "owner_prompt", "superseded", 700, "Superseded message"),
            ] {
                conn.execute("INSERT INTO effect_intent(effect_id,task_id,effect_type,target_session,owner_provider,intent_epoch,payload_json,status,created_at,settled_at)
                    VALUES (?1,?2,'prompt_session','old-session','reserved:broca',0,?3,?4,?5,?6)",
                    params![id,task,json!({"substrate_send_input":marker,"parts":[{"type":"text","text":text}]}).to_string(),state,at,
                        if state == "waiting_on_run" { None } else { Some(at + 50) }])?;
            }
            Ok(())
        }).unwrap();
        assert_eq!(
            store.fresh_session_head_messages("worker").unwrap(),
            vec![
                FreshSessionHeadMessage {
                    sent_at: 100,
                    text: "Auth-held steer released".into()
                },
                FreshSessionHeadMessage {
                    sent_at: 200,
                    text: "Queued follow-up released".into()
                },
            ]
        );
    }

    #[test]
    fn fresh_session_handoff_keeps_legacy_tool_answers_while_delivery_ack_is_pending() {
        let scratch = crate::ScratchDir::new("fresh-session-tool-answers");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "fresh-session-tool-answers",
            scratch.join("store.db").to_string_lossy(),
        ))
        .unwrap()
        .with_test_scratch(scratch);
        store.with_conn(|conn| {
            for (id, recipient, consumed, delivered, canceled, text) in [
                ("ack-pending", "parent_session", Some(100), None, None, "Head answer returned by the tool"),
                ("acked", "parent_session", Some(190), Some(200), None, "Head answer acknowledged"),
                ("canceled", "parent_session", Some(300), None, Some(300), "Core cancellation"),
                ("not-sent", "parent_session", None, None, None, "Answer not yet sent"),
                ("user", "user", Some(400), Some(400), None, "User answer, not the head"),
            ] {
                conn.execute("INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,task_id,question,asked_at,answered_at,answer,consumed_at,delivered_at,canceled_at)
                    VALUES (?1,?2,'old-session','worker','Question',1,50,?3,?4,?5,?6)",
                    params![id,recipient,text,consumed,delivered,canceled])?;
            }
            Ok(())
        }).unwrap();
        assert_eq!(
            store.fresh_session_head_messages("worker").unwrap(),
            vec![
                FreshSessionHeadMessage {
                    sent_at: 100,
                    text: "Head answer returned by the tool".into()
                },
                FreshSessionHeadMessage {
                    sent_at: 200,
                    text: "Head answer acknowledged".into()
                },
            ]
        );
    }
}
