use rusqlite::{Connection, OptionalExtension};

use crate::user_notice::{self, NewUserNotice};

pub(super) fn destination(
    tx: &Connection,
    agent: &str,
    dest: &str,
) -> rusqlite::Result<(String, String)> {
    let name = tx
        .query_row("SELECT name FROM agent WHERE agent_id=?1", [agent], |row| {
            row.get::<_, String>(0)
        })
        .optional()?
        .unwrap_or_else(|| agent.to_owned());
    let computer = crate::entorhinal_residence::computer_names(tx)?
        .remove(dest)
        .unwrap_or_else(|| dest.to_owned());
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
    let body = match failure {
        ChatFailure::Expired(text) => {
            let original: Option<String> = tx.query_row(
                "SELECT json_extract(source_json,'$.handoff_preview') FROM inbox_item WHERE item_id=?1",
                [item], |row| row.get::<_, Option<String>>(0),
            ).optional()?.flatten();
            // Earlier versions stored only the notification to the Fonso, with the person's text quoted inside it.
            let preview = original.unwrap_or_else(|| {
                text.split_once(": «")
                    .and_then(|(_, tail)| tail.split_once("».").map(|(body, _)| body))
                    .unwrap_or(text)
                    .chars()
                    .take(120)
                    .collect()
            });
            format!("{name} lives on {computer}, and that computer hasn't been reachable for 7 days. Your message: “{preview}”. Send it again once it's on.")
        }
        ChatFailure::Held(super::HoldReason::Files) => {
            format!("{name} lives on {computer}, and a message with a file can't be passed on there yet. Send it in {name}'s chat in Alfonso instead.")
        }
        ChatFailure::Held(super::HoldReason::TooLarge) => {
            format!("{name} lives on {computer}, and your message is too long to be passed on there. Split it, or send it in {name}'s chat in Alfonso instead.")
        }
    };
    notice(
        tx,
        agent,
        key,
        format!("Your message didn't reach {name}"),
        body,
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
    let title = format!("Your message to {name} did arrive after all");
    let body = format!("{title}: {computer} accepted it in time, and this computer only heard of it now. Don't send it again.");
    notice(
        tx,
        agent,
        format!("handoff-correction:{item}"),
        title,
        body,
        now,
    )
}

fn notice(
    tx: &Connection,
    agent: &str,
    key: String,
    title: String,
    body: String,
    now: i64,
) -> rusqlite::Result<()> {
    user_notice::insert_conn(
        tx,
        &NewUserNotice {
            words_json: None,
            sender_kind: "system".into(),
            sender_id: "system".into(),
            subject_agent_id: Some(agent.into()),
            key: Some(key),
            requested_severity: "attention".into(),
            delivered_severity: "attention".into(),
            rate_limit_mark: "none".into(),
            title,
            body: Some(body),
            attachments: None,
            now,
        },
    )?;
    Ok(())
}
