use std::collections::{BTreeMap, BTreeSet};

use cortexkit_role_agent_inbox::post::Attention;
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::json;

use super::{invalid, IdentityAgent};
use crate::inbox::{
    insert_core_notice_conn, CoreNotice, CoreNoticeOutcome, InboxTarget, HEAD_TEAM_TRANSFER,
};

macro_rules! previous_supervisor_sql {
    () => {
        concat!(
            "CASE WHEN terminal_reason IS NULL AND role IN ",
            crate::agent_registry::fonso_roles_sql!(),
            " THEN supervisor_agent_id END"
        )
    };
}
pub(super) use previous_supervisor_sql;

#[derive(Default)]
pub(super) struct Moves<'a>(Vec<(String, &'a str, &'a str)>);

impl<'a> Moves<'a> {
    pub(super) fn record(&mut self, before: Option<&str>, row: &'a IdentityAgent) {
        if let (Some(before), Some(after)) = (before, row.supervisor_agent_id.as_deref()) {
            if before != after && row.status == "live" && row.role.is_fonso() {
                self.0.push((before.into(), after, &row.agent_id));
            }
        }
    }

    pub(super) fn file(self, c: &Connection, now: i64) -> rusqlite::Result<()> {
        if self.0.is_empty()
            || crate::restored::read_marker(c)?.is_some_and(|marker| !marker.is_finished())
        {
            return Ok(());
        }
        let mut teams = BTreeMap::<_, BTreeSet<_>>::new();
        // A snapshot can bring both the retirement and the change of supervisor.
        // Check the former head in the replica after all the new rows are in place.
        let mut ended = c.prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM agent_identity_replica_agent
             WHERE agent_id=?1 AND terminal_reason IN ('deleted','merged'))",
        )?;
        for (former, head, report) in self.0 {
            if ended.query_row([former], |r| r.get::<_, bool>(0))? {
                teams.entry(head).or_default().insert(report);
            }
        }
        for (head, reports) in teams {
            if local_head(c, head)? {
                file_team(c, head, reports, now)?;
            }
        }
        Ok(())
    }
}

fn local_head(c: &Connection, head: &str) -> rusqlite::Result<bool> {
    if crate::entorhinal_residence::not_held_here(c, head)? {
        return Ok(false);
    }
    let Some(creating_here) = c
        .prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM agent_identity_create_continuation cc
                 WHERE cc.request_key=a.request_key AND (
                     (cc.state='pending' AND (cc.agent_id IS NULL OR cc.agent_id=a.agent_id))
                     OR (cc.state='bound' AND cc.agent_id=a.agent_id
                         AND json_extract(cc.local_fields_json,'$.rootless_hire')=1)))
             FROM agent_identity_replica_agent a WHERE a.agent_id=?1
               AND a.role IN ('head','workspace_head') AND a.terminal_reason IS NULL
               AND NOT EXISTS (SELECT 1 FROM agent_residence r JOIN machine_binding m
                   ON m.machine_id=r.residence_machine_id
                   WHERE r.agent_id=a.agent_id AND m.binding_kind<>'local')",
        )?
        .query_row([head], |r| r.get::<_, bool>(0))
        .optional()?
    else {
        return Ok(false);
    };
    // The local continuation is recorded before create is relayed. A rootless
    // create can even finish before the head gets a residence at first start.
    Ok(creating_here
        || crate::residence_session::board_resides_locally(c, head)?
        || crate::entorhinal_residence::claim_held_here(c, head)?)
}

fn file_team(
    c: &Connection,
    head: &str,
    incoming: BTreeSet<&str>,
    now: i64,
) -> rusqlite::Result<()> {
    let mut name = c.prepare_cached(concat!(
        "SELECT name FROM agent_identity_replica_agent WHERE agent_id=?1
         AND supervisor_agent_id=?2 AND terminal_reason IS NULL AND role IN ",
        crate::agent_registry::fonso_roles_sql!(),
    ))?;
    let mut reports = BTreeMap::new();
    for id in incoming {
        if let Some(name) = name
            .query_row([id, head], |r| r.get::<_, String>(0))
            .optional()?
        {
            reports.insert(id.to_owned(), name);
        }
    }
    if reports.is_empty() {
        return Ok(());
    }

    // Keep the inbox's ordinary edition boundary: once an item is claimed,
    // its delivery has a fixed body and only still-pending editions can grow.
    let pending = c
        .prepare_cached(
            "SELECT json_extract(source_json,'$.report_ids') FROM inbox_item
         WHERE principal='core' AND delegated_source=?1 AND target_kind='head'
           AND target_id=?2 AND replace_key=?1 AND state='pending'",
        )?
        .query_row(params![HEAD_TEAM_TRANSFER, head], |r| r.get::<_, String>(0))
        .optional()?;
    if let Some(pending) = pending {
        let ids: Vec<String> = serde_json::from_str(&pending)
            .map_err(|_| invalid("invalid team notice report ids"))?;
        for id in ids {
            if !reports.contains_key(&id) {
                if let Some(name) = name
                    .query_row([id.as_str(), head], |r| r.get::<_, String>(0))
                    .optional()?
                {
                    reports.insert(id, name);
                }
            }
        }
    }

    let names = reports
        .values()
        .map(String::as_str)
        .collect::<Vec<_>>()
        .join(", ");
    let notice = CoreNotice {
        family: HEAD_TEAM_TRANSFER,
        idempotency_key: crate::mint_id(c, "team-transfer-")?,
        text: format!("The project's former head is gone, and its team reports to you now: {names}. Their questions come to you from now on. They have the new reporting line in their own instructions, so there's nothing to announce."),
        read_more: "the reporting tree in the Alfonso app".into(),
        source: json!({"report_ids": reports.keys().collect::<Vec<_>>()}),
        template: None,
        slots: Default::default(),
        replace_key: Some(HEAD_TEAM_TRANSFER.into()),
        attention: Attention::Wake,
    };
    match insert_core_notice_conn(c, &InboxTarget::Head(head.into()), &notice, now)? {
        CoreNoticeOutcome::Inserted { .. } => Ok(()),
        // The Fonso list must go on without the notice: an error here would refuse the same page
        // of changes again and again.
        CoreNoticeOutcome::Refused { .. } | CoreNoticeOutcome::Unresolved { .. } => {
            tracing::warn!(head, "a new head's notice about its team wasn't accepted");
            Ok(())
        }
    }
}
