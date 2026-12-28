use std::fmt::Write as _;

use cortexkit_role_agent_inbox::post::{Attention, Content, Notice};
use rusqlite::{params, Connection, Transaction};

use super::{inbox::Fonso, CutOffKind, PutToRest, Restored};
use crate::inbox::{self, InboxContext, InboxTarget};

pub const INBOX_FAMILY: &str = "computer_restored";
pub const INBOX_TITLE: &str = "Brought back from a backup";

const CHAT_TAKEN_BACK: &str = "Your chat goes on where it stood before it changed its program. What was said after that change isn't in the backup.";
pub(super) fn missing_chat(
    tx: &Connection,
    run: &str,
    agent: &str,
    now: i64,
) -> rusqlite::Result<()> {
    use crate::user_notice::{
        own::{FonsoChatMissing, Thing},
        send_own_notice_conn,
        system::SystemNoticePrefix,
    };
    let name = tx.query_row("SELECT name FROM agent WHERE agent_id=?1", [agent], |r| {
        r.get::<_, String>(0)
    })?;
    send_own_notice_conn(
        tx,
        Some(agent),
        &SystemNoticePrefix::ChatMissing.key(&format!("{run}:{agent}")),
        &FonsoChatMissing {
            fonso: Thing::new(agent, &name),
        },
        || now,
    )
}

pub(super) fn chat(tx: &Connection, run: &str, agent: &str, now: i64) -> rusqlite::Result<()> {
    let text = CHAT_TAKEN_BACK;
    let key = format!("computer-restored:{run}");
    // A summary that is already in a send cannot be edited safely, even if it
    // has not yet been marked read. A separate item can ride a later turn.
    if tx.execute(
        "UPDATE inbox_item SET notice_json=json_set(notice_json,'$.content.text',
                 json_extract(notice_json,'$.content.text') || char(10,10) || ?3)
           WHERE family='computer_restored' AND target_kind='head' AND target_id=?1
             AND idempotency_key=?2 AND read_at_ms IS NULL
             AND ((state='pending' AND notice_attempt_id IS NULL)
                  OR (state='landed' AND landing_kind='summary'))
             AND instr(json_extract(notice_json,'$.content.text'),?3)=0",
        params![agent, key, text],
    )? == 1
        || tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM inbox_item
          WHERE family='computer_restored' AND target_kind='head' AND target_id=?1
            AND idempotency_key=?2
            AND instr(json_extract(notice_json,'$.content.text'),?3)>0)",
            params![agent, key, text],
            |row| row.get::<_, bool>(0),
        )?
    {
        return Ok(());
    }
    let key = format!("{key}:chat:taken-back");
    inbox::item::insert_tx(
        tx,
        &InboxContext::core(INBOX_FAMILY, Attention::Ride),
        &InboxTarget::Head(agent.into()),
        &Notice::new(key, Content::text(text), Attention::Ride),
        &[],
        now,
    )?
    .map_err(|refusal| rusqlite::Error::InvalidParameterName(refusal.message))?;
    Ok(())
}

const MAX_LIST_LINES: usize = 10;
// The wake-up send includes an inbox heading, envelope and hold summary in its 8 KiB limit.
const MAX_NOTICE_BYTES: usize = 7_500;

pub(super) fn write(
    tx: &Transaction<'_>,
    restored: &Restored<'_>,
    report: &PutToRest,
) -> rusqlite::Result<u64> {
    for head in &report.fonsos {
        inbox::item::insert_tx(
            tx,
            &InboxContext::core(INBOX_FAMILY, Attention::Wake),
            &InboxTarget::Head(head.id.clone()),
            &Notice::new(
                format!("computer-restored:{}", restored.run),
                Content::text(render(restored, report, head)),
                Attention::Wake,
            ),
            &[],
            restored.now,
        )?
        .map_err(|refusal| rusqlite::Error::InvalidParameterName(refusal.message))?;
    }
    Ok(report.fonsos.len() as u64)
}

fn one_line(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

pub(super) fn excerpt(text: &str, chars: usize) -> String {
    one_line(text).chars().take(chars).collect()
}

fn utc(at_ms: i64) -> String {
    chrono::DateTime::from_timestamp_millis(at_ms).map_or_else(
        || format!("{at_ms} ms"),
        |at| at.format("%Y-%m-%d %H:%M:%S").to_string(),
    )
}

fn newest(mut entries: Vec<(i64, String)>) -> Vec<String> {
    entries.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
    entries.into_iter().map(|(_, line)| line).collect()
}

fn cut_off(report: &PutToRest, id: &str, compact_workers: bool) -> (Vec<String>, usize) {
    use CutOffKind::*;
    let mut entries = report
        .cut_off
        .iter()
        .filter(|entry| entry.agent_id.as_deref() == Some(id))
        .filter_map(|entry| {
            let title = one_line(&entry.title);
            let id = &entry.id;
            let line = match entry.kind {
                Worker => {
                    let branch = one_line(entry.branch.as_deref().unwrap_or("unknown"));
                    let (title, branch) = if compact_workers {
                        (
                            title.chars().take(100).collect(),
                            branch.chars().take(55).collect(),
                        )
                    } else {
                        (title, branch)
                    };
                    format!(
                        "worker {id} \"{title}\", branch {branch}, last commit {}",
                        excerpt(entry.last_commit.as_deref().unwrap_or("unknown"), 7)
                    )
                }
                Review => format!("review {id} \"{title}\""),
                Plan => format!("plan {id} \"{title}\""),
                Hire => format!("hire \"{title}\""),
                Import => format!("import \"{title}\""),
                Sidekick | Move | Switch => return None,
            };
            Some((entry.kind, entry.at_ms, line))
        })
        .collect::<Vec<_>>();
    entries.sort_by(|a, b| {
        a.0.cmp(&b.0)
            .then_with(|| b.1.cmp(&a.1))
            .then_with(|| a.2.cmp(&b.2))
    });
    let workers = entries
        .iter()
        .take_while(|(kind, _, _)| *kind == Worker)
        .count();
    (
        entries.into_iter().map(|(_, _, line)| line).collect(),
        workers,
    )
}

fn waiting(report: &PutToRest, id: &str) -> Vec<String> {
    let messages = report
        .undelivered_messages
        .iter()
        .filter(|m| m.recipient.as_deref() == Some(id))
        .map(|m| {
            (
                m.at_ms,
                format!(
                    "{} from {}, {}: read it with peer_inbox(action=\"read\", pmid=\"{}\")",
                    m.id,
                    one_line(&m.from_name),
                    utc(m.at_ms),
                    m.id
                ),
            )
        });
    let items = report
        .retired_items
        .iter()
        .filter(|item| item.agent_id == id)
        .map(|item| {
            let mut line = format!("{}, {}", one_line(&item.what), utc(item.at_ms));
            if !item.excerpt.is_empty() {
                let _ = write!(line, ": \"{}\"", item.excerpt);
            }
            if let Some(read) = &item.read {
                let _ = write!(line, ": read it with {read}");
            }
            (item.at_ms, line)
        });
    newest(messages.chain(items).collect())
}

fn not_known(report: &PutToRest, id: &str) -> Vec<String> {
    let messages = report
        .undelivered_messages
        .iter()
        .filter(|m| m.sender.as_deref() == Some(id))
        .map(|m| {
            (
                m.at_ms,
                format!("your message {} to {}", m.id, one_line(&m.to_name)),
            )
        });
    let posts = report
        .dropped_room_posts
        .iter()
        .filter(|post| post.author_agent_id.as_deref() == Some(id))
        .map(|post| {
            (
                post.at_ms,
                format!(
                    "your post in {}, {}: \"{}\"",
                    one_line(&post.room_title),
                    utc(post.at_ms),
                    excerpt(&post.text, 120)
                ),
            )
        });
    let writes = report
        .dropped_room_writes
        .iter()
        .filter(|write| write.agent_id.as_deref() == Some(id))
        .map(|write| {
            let what = match write.kind.as_str() {
                "create" => "created it".to_owned(),
                "adjourn" | "close" | "operator_adjourn" => "closed it".to_owned(),
                "invite" => format!(
                    "invited {}",
                    one_line(write.invitee_name.as_deref().unwrap_or("unknown"))
                ),
                "join" | "enter" => "joined".to_owned(),
                "leave" => "left".to_owned(),
                "rename" | "set_title" => "changed its title".to_owned(),
                _ => "another change".to_owned(),
            };
            (
                write.at_ms,
                format!(
                    "your change to the room {}, {}: {what}",
                    one_line(&write.room_title),
                    utc(write.at_ms)
                ),
            )
        });
    newest(messages.chain(posts).chain(writes).collect())
}

fn render(restored: &Restored<'_>, report: &PutToRest, head: &Fonso) -> String {
    let id = head.id.as_str();
    let reviews = newest(
        report
            .awaiting_review
            .iter()
            .filter(|r| r.agent_id.as_deref() == Some(id))
            .map(|r| {
                (
                    r.at_ms,
                    format!(
                        "{} \"{}\", branch {}",
                        r.id,
                        one_line(&r.title),
                        one_line(r.branch.as_deref().unwrap_or("unknown"))
                    ),
                )
            })
            .collect(),
    );
    let questions = newest(
        report
            .closed_questions
            .iter()
            .filter(|q| q.agent_id.as_deref() == Some(id))
            .map(|q| (q.at_ms, format!("{} \"{}\"", q.id, one_line(&q.question))))
            .collect(),
    );
    let (cut_off_lines, workers) = cut_off(report, id, false);
    // Each list with the call that shows the rest of a long one, where there is one.
    let mut lists = [
        ("Cut off:", cut_off_lines, Some("work(action=\"list\", all=true)")),
        ("Deliveries that waited for your review; their branches may be missing in the project's folder:", reviews, Some("work(action=\"list\", waiting=true)")),
        ("Waiting for you then, not delivered again:", waiting(report, id), Some("peer_inbox(action=\"list\", state=\"all\")")),
        ("Your questions to the user were closed. Ask again what still matters:", questions, Some("ask(action=\"list\", state=\"all\")")),
        ("Not known whether they arrived:", not_known(report, id), None),
    ];
    // An older backup may say neither when it was made nor which computer it's from.
    let made = if restored.copied_at_ms > 0 {
        format!(", made {} UTC", utc(restored.copied_at_ms))
    } else {
        String::new()
    };
    let first = if restored.this_computer {
        format!("This computer's data was brought back from its own backup{made}.")
    } else if restored.old_name.trim().is_empty() {
        format!("This computer was brought back from the backup of another computer{made}.")
    } else {
        format!(
            "This computer was brought back from the backup of \"{}\"{made}.",
            excerpt(restored.old_name, 200)
        )
    };
    let intro = format!("{first} Whatever happened after that is missing: in this chat, on your board, in messages, and in work that you gave to others.\n\nNothing was started again. What was under way may have been finished, half done or not begun. Look before you repeat anything.");
    let end = if head.has_project {
        "\n\nThe project's folder may be older or newer than this chat. Look at it first."
    } else {
        ""
    };
    let mut shown = lists
        .each_ref()
        .map(|(_, lines, _)| lines.len().min(MAX_LIST_LINES));
    let mut compact_workers = false;
    loop {
        let mut body = intro.clone();
        for ((heading, lines, rest), shown) in lists.iter().zip(shown) {
            if lines.is_empty() {
                continue;
            }
            let _ = write!(body, "\n\n{heading}");
            for line in &lines[..shown] {
                let _ = write!(body, "\n- {line}");
            }
            if shown < lines.len() {
                let _ = write!(body, "\n- and {} more", lines.len() - shown);
                if let Some(rest) = rest {
                    let _ = write!(body, ": {rest}");
                }
            }
        }
        body.push_str(end);
        let safe_text = prefrontal_core::attestation::neutralize_verification_tags(
            &cortexkit_role_agent_inbox::neutralize(&body),
        );
        if safe_text.len() < MAX_NOTICE_BYTES {
            return body;
        }
        // Keep the earlier lists intact before trimming later ones.
        let Some(last) = shown.iter_mut().enumerate().rfind(|(index, shown)| {
            **shown
                > if *index == 0 {
                    workers.min(MAX_LIST_LINES)
                } else {
                    0
                }
        }) else {
            if compact_workers {
                return body;
            }
            // Unusually long titles or branches must not displace the workers.
            compact_workers = true;
            lists[0].1 = cut_off(report, id, true).0;
            continue;
        };
        *last.1 -= 1;
    }
}

#[cfg(test)]
mod tests;
