//! The notice about a Fonso whose persona isn't installed on this computer any more. The Fonso
//! goes on with the instructions that it has, but nothing about it can change until the
//! persona is back or the person chooses another one.

use rusqlite::{Connection, OptionalExtension};

use crate::user_notice::{
    own::{FonsoPersonaMissing, OwnNotice, Thing},
    system::{close_condition, reconcile_conn, SystemNoticePrefix},
};

fn key(agent: &str) -> String {
    SystemNoticePrefix::PersonaMissing.key(agent)
}

pub(super) fn tell(c: &Connection, agent: &str, now: i64) -> rusqlite::Result<()> {
    let name = c
        .query_row(
            "SELECT name FROM agent WHERE agent_id=?1 AND terminal_reason IS NULL",
            [agent],
            |row| row.get::<_, String>(0),
        )
        .optional()?;
    if let Some(name) = name {
        let notice = FonsoPersonaMissing {
            fonso: Thing::new(agent, &name),
        };
        reconcile_conn(c, &key(agent), Some(agent), true, &notice.content(), now)?;
    }
    Ok(())
}

pub(super) fn close(c: &Connection, agent: &str, now: i64) -> rusqlite::Result<()> {
    close_condition(c, &key(agent), now)
}
