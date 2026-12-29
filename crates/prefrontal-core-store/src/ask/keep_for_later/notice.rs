//! Tells the asker in the inbox when the person keeps its question for later or
//! changes the note, in the same transaction as the mark.

use cortexkit_role_agent_inbox::post::Attention;
use prefrontal_core::ask::types::AskPurpose;
use rusqlite::{params, Connection};
use serde_json::{json, Map};

use super::{ASK_KEPT_FOR_LATER_FAMILY as FAMILY, UNSETTLED_SQL};
use crate::ask::open_again::PreviousOutcome;
use crate::inbox::adopt_b;
use crate::inbox::{bounded_notice, insert_tx, CoreNotice, InboxContext, InboxTarget};

/// Post the notice for an open question that was just kept for later or given a new note.
/// Like answers and other question notices, an inbox refusal or an unresolved asker never
/// aborts the mark's transaction: the refusal is logged and counted in `inbox_alarm`.
pub(super) fn record_notice(
    conn: &Connection,
    id: &str,
    note: Option<&str>,
    now: i64,
    reopened: Option<(InboxTarget, PreviousOutcome)>,
) -> rusqlite::Result<()> {
    let Some(ask) = crate::ask::get_ask_conn(conn, id)? else {
        return Ok(());
    };
    if matches!(
        ask.purpose,
        AskPurpose::CampaignApproval
            | AskPurpose::ProviderConsent
            | AskPurpose::FlowInstallPolicy
            | AskPurpose::HireDecision
    ) {
        return Ok(());
    }
    // Resolve the asker exactly as the ask's answer does. A Fonso asks from its head,
    // including one that moved sessions. An asker with no local head target (a module
    // session, or a Fonso that is no longer here) leaves no notice, as an unresolved
    // answer does. A worker target is left out: this notice speaks to a Fonso.
    let (target, previous) = if let Some((target, previous)) = reopened {
        (target, Some(previous))
    } else {
        match adopt_b::target(conn, &ask, false)? {
            Some(target @ InboxTarget::Head(_)) => (target, None),
            Some(InboxTarget::Worker(_)) => return Ok(()),
            None => {
                adopt_b::unresolved(conn, FAMILY, id, now)?;
                return Ok(());
            }
        }
    };
    let mut text = format!(
        "The user keeps your question {id} for later: {}",
        ask.question
    );
    if let Some(note) = note {
        text.push_str(&format!("\nTheir note: {note}"));
    }
    text.push_str(
        "\nIt stays open, and its default doesn't apply until they take it up again. Don't ask it again. If the note says when they want to look at it, plan by that.",
    );
    if let Some(previous) = &previous {
        text = format!(
            "The user opened your question {id} again and keeps it for later: {}\n{}\nIt stays open, and silence never settles it. Don't ask it again. If you already acted on the old outcome, append to the ask what you did.",
            ask.question,
            previous.told()
        );
    }
    let attention = if note.is_some() {
        Attention::Wake
    } else {
        Attention::Ride
    };
    let mut source = json!({
        "key": id,
        "note": note,
        "full_text": text,
        "currentness": {"kind": "ask_kept_for_later", "request_id": id, "note": note},
    });
    if let Some(previous) = previous {
        source["previous"] = json!(previous);
    }
    let core_notice = CoreNotice {
        family: FAMILY,
        idempotency_key: crate::mint_id(conn, FAMILY)?,
        text: text.clone(),
        read_more: format!("ask(action=\"read\", id=\"{id}\")"),
        source: source.clone(),
        template: None,
        slots: Map::new(),
        replace_key: Some(format!("{FAMILY}:{id}")),
        attention,
    };
    let (mut wire, _) = bounded_notice(&core_notice);
    wire.replace_key = core_notice.replace_key.clone();
    wire.attention = attention;
    // Passes do-not-disturb like an answer (`dnd_exempt`), while the family stays out of
    // `DND_PASSING_FAMILIES` because this is news about an ask, not delegated work or a
    // blocking question. The context's maximum attention is this notice's attention, so a
    // note removed before delivery does not keep a wake the removed note had started.
    let context = InboxContext::core(FAMILY, attention).with_source(source, true);
    match insert_tx(conn, &context, &target, &wire, &[], now)? {
        Ok(_) => {}
        Err(refusal) => {
            let code = refusal.code.as_str().to_owned();
            tracing::warn!(family = FAMILY, %id, %code, "inbox refused a keep-for-later notice; the mark still commits");
            conn.execute(
                "INSERT INTO inbox_alarm(kind,created_at_ms) VALUES(?1,?2)",
                params![format!("{FAMILY}_refused_{code}"), now],
            )?;
        }
    }
    Ok(())
}

/// Whether a waiting notice still says what is true now: the question is open and still
/// kept for later with the note the notice names. Closing the question deletes its
/// `ask_kept_for_later` row (trigger `ask_end_keep_for_later`), and taking it up again
/// deletes the row too, so both retire the waiting notice as `obsolete`.
pub(crate) fn notice_current(
    conn: &Connection,
    request_id: &str,
    note: Option<&str>,
) -> rusqlite::Result<bool> {
    conn.query_row(
        &format!(
            "SELECT EXISTS(SELECT 1 FROM ask_kept_for_later k
              JOIN ask_requests a ON a.request_id=k.request_id
               WHERE k.request_id=?1 AND k.note IS ?2 AND k.by='person' AND ({UNSETTLED_SQL}))"
        ),
        params![request_id, note],
        |row| row.get(0),
    )
}
