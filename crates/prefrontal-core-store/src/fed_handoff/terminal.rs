use prefrontal_core::causes::phrases::clean;
use rusqlite::{Connection, OptionalExtension};

use crate::user_notice::{
    self,
    own::{MessageDeliveredLate, MessageFailure, MessageNotDelivered, OwnNotice, Thing},
    NewUserNotice, UserNoticeContent,
};

pub(super) fn destination(
    tx: &Connection,
    agent: &str,
    dest: &str,
) -> rusqlite::Result<(String, Option<String>)> {
    let name = tx
        .query_row("SELECT name FROM agent WHERE agent_id=?1", [agent], |row| {
            row.get::<_, String>(0)
        })
        .optional()?
        .unwrap_or_else(|| agent.to_owned());
    let computer = crate::entorhinal_residence::computer_names(tx)?.remove(dest);
    Ok((name, computer))
}

pub(super) enum ChatFailure<'a> {
    Expired(&'a str),
    Held(super::HoldReason),
}

pub(super) fn chat_failure(
    tx: &Connection,
    item: &str,
    agent: &str,
    dest: &str,
    failure: ChatFailure<'_>,
    now: i64,
) -> rusqlite::Result<()> {
    let key = match &failure {
        ChatFailure::Expired(_) => format!("handoff-expired:{item}"),
        ChatFailure::Held(reason) => format!("handoff-held:{item}:{}", reason.as_str()),
    };
    if user_notice::get_by_key_conn(tx, "system", "system", &key)?.is_some() {
        return Ok(());
    }
    let (name, computer) = destination(tx, agent, dest)?;
    let preview;
    let reason = match failure {
        ChatFailure::Expired(text) => {
            let original: Option<String> = tx.query_row(
                "SELECT json_extract(source_json,'$.handoff_preview') FROM inbox_item WHERE item_id=?1",
                [item], |row| row.get::<_, Option<String>>(0),
            ).optional()?.flatten();
            // Earlier versions stored only the notification to the Fonso, with the person's text quoted inside it.
            preview = original.unwrap_or_else(|| {
                text.split_once(": «")
                    .and_then(|(_, tail)| tail.split_once("».").map(|(body, _)| body))
                    .unwrap_or(text)
                    .chars()
                    .take(120)
                    .collect()
            });
            MessageFailure::Offline {
                waited: super::RETENTION_MS as u64,
                preview: &preview,
            }
        }
        ChatFailure::Held(super::HoldReason::Files) => MessageFailure::File,
        ChatFailure::Held(super::HoldReason::TooLarge) => MessageFailure::TooLong,
    };
    notice(
        tx,
        agent,
        key,
        MessageNotDelivered {
            fonso: Thing::new(agent, &name),
            to: named_computer(dest, computer.as_deref()),
            reason,
        }
        .content(),
        now,
    )
}

pub(super) fn correct_chat_expiry(
    tx: &Connection,
    item: &str,
    agent: &str,
    dest: &str,
    now: i64,
) -> rusqlite::Result<()> {
    let Some(failure) =
        user_notice::get_by_key_conn(tx, "system", "system", &format!("handoff-expired:{item}"))?
    else {
        return Ok(());
    };
    if failure.read_at.is_none() && failure.pushed_at.is_none() {
        tx.execute("DELETE FROM user_notice WHERE id=?1", [failure.id])?;
        return Ok(());
    }
    let (name, computer) = destination(tx, agent, dest)?;
    notice(
        tx,
        agent,
        format!("handoff-correction:{item}"),
        MessageDeliveredLate {
            fonso: Thing::new(agent, &name),
            to: named_computer(dest, computer.as_deref()),
        }
        .content(),
        now,
    )
}

fn named_computer(id: &str, name: Option<&str>) -> Option<Thing> {
    name.filter(|name| !clean(name, 400).trim().is_empty())
        .map(|name| Thing::new(id, name))
}

fn notice(
    tx: &Connection,
    agent: &str,
    key: String,
    content: UserNoticeContent,
    now: i64,
) -> rusqlite::Result<()> {
    user_notice::insert_conn(
        tx,
        &NewUserNotice {
            words_json: content.words_json,
            sender_kind: "system".into(),
            sender_id: "system".into(),
            subject_agent_id: Some(agent.into()),
            key: Some(key),
            requested_severity: content.severity.clone(),
            delivered_severity: content.severity,
            rate_limit_mark: "none".into(),
            title: content.title,
            body: content.body,
            attachments: content.attachments,
            now,
        },
    )?;
    Ok(())
}
