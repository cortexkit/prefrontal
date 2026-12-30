use super::*;
use crate::inbox::{self, InboxClaim, InboxItem, InboxTarget};
use std::collections::{BTreeMap, BTreeSet};

const OUTAGE_MS: i64 = 10 * 60_000;

fn host_key(conn: &Connection, head: &str) -> rusqlite::Result<Option<String>> {
    let Some((_, harness, address)) =
        inbox::preview_residence_conn(conn, &InboxTarget::Head(head.into()))?
    else {
        return Ok(None);
    };
    let key = if harness == inbox::RUNNER_HEAD_ADAPTER {
        address["runner_module"]
            .as_str()
            .map(|module| SystemNoticePrefix::Runner.key(module))
    } else if harness == "pi" {
        // Pi's actual delivery owner is session-scoped, not its transient
        // registration or process id. Runner-hosted Pi took the branch above.
        address["session"]
            .as_str()
            .map(|session| SystemNoticePrefix::Host.key(&format!("pi-plugin:{session}")))
    } else {
        None
    };
    if let Some(key) = &key {
        if !valid_system_notice_key(key) {
            return Err(rusqlite::Error::InvalidParameterName(key.clone()));
        }
    }
    Ok(key)
}

/// What the user knows the host as. Keys name a runner module, a Pi session or
/// an OpenCode provider; only the kind of host means anything to a reader.
fn host_thing(key: &str) -> Thing {
    if let Some(module) = key.strip_prefix("runner:") {
        Thing::new(module, &format!("the {module} runner"))
    } else if key.starts_with("host:pi-plugin:") {
        Thing::new("pi-plugin", "Pi")
    } else {
        Thing::new("opencode", "OpenCode")
    }
}

/// Names of the heads whose messages are stuck, at most five, then a count.
fn stuck_agents(conn: &Connection, witnesses: &[InboxClaim]) -> rusqlite::Result<Names> {
    let mut names = Vec::new();
    for witness in witnesses {
        if let InboxTarget::Head(head) = &witness.target {
            let name = agent_name(conn, head)?;
            if !names.contains(&name) {
                names.push(name);
            }
        }
    }
    let total = names.len();
    Ok(Names::new(names.into_iter().take(5), total))
}

fn heads(conn: &Connection) -> rusqlite::Result<BTreeMap<String, Vec<String>>> {
    let mut q = conn.prepare(concat!(
        "SELECT agent_id FROM agent WHERE role IN ",
        crate::agent_registry::head_roles_sql!(),
        "
        AND terminal_reason IS NULL AND residence_state='live'"
    ))?;
    let ids = q
        .query_map([], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut hosts = BTreeMap::<String, Vec<String>>::new();
    for id in ids {
        if let Some(key) = host_key(conn, &id)? {
            hosts.entry(key).or_default().push(id);
        }
    }
    Ok(hosts)
}

fn old_enough(item: &InboxItem, now: i64) -> bool {
    i128::from(item.created_at_ms).max(i128::from(item.notice.deliver_after_ms.unwrap_or(0)))
        < i128::from(now) - i128::from(OUTAGE_MS)
}

const LAST_HEAD_LANDING_SQL: &str = "SELECT MAX(terminal_at_ms) FROM inbox_item
    WHERE target_kind='head' AND target_id=?1 AND state='landed'";

fn recovered_elsewhere(conn: &Connection, key: &str) -> rusqlite::Result<bool> {
    let evidence = conn
        .query_row(
            "SELECT updated_at,outage_heads_json FROM user_notice
         WHERE sender_kind='system' AND sender_id='system' AND key=?1
           AND resolved_at IS NULL AND outage_heads_json IS NOT NULL",
            [key],
            |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?)),
        )
        .optional()?;
    let Some((updated_at, affected)) = evidence else {
        return Ok(false);
    };
    let affected: Vec<String> = serde_json::from_str(&affected).map_err(|error| {
        rusqlite::Error::FromSqlConversionFailure(1, rusqlite::types::Type::Text, Box::new(error))
    })?;
    if affected.is_empty() {
        return Ok(false);
    }
    for head in affected {
        if host_key(conn, &head)?.is_none_or(|current| current == key) {
            return Ok(false);
        }
        let last: Option<i64> = conn.query_row(LAST_HEAD_LANDING_SQL, [&head], |r| r.get(0))?;
        if last.is_none_or(|at| at < updated_at) {
            return Ok(false);
        }
    }
    Ok(true)
}

fn condition(
    conn: &Connection,
    host_heads: &[String],
    requests: &[InboxClaim],
    now: i64,
    mail_assignments_current: bool,
) -> rusqlite::Result<(bool, Option<i64>, Vec<InboxClaim>)> {
    let mut landed: Option<i64> = None;
    for head in host_heads {
        let last: Option<i64> = conn.query_row(LAST_HEAD_LANDING_SQL, [head], |r| r.get(0))?;
        landed = landed.max(last);
    }
    if landed.is_some_and(|at| now.saturating_sub(at) <= OUTAGE_MS) {
        return Ok((false, landed, Vec::new()));
    }
    let mut witnesses = Vec::new();
    for request in requests {
        let InboxTarget::Head(head) = &request.target else {
            continue;
        };
        if !host_heads.contains(head) {
            continue;
        }
        let items = inbox::preview_claim_conn(conn, request, mail_assignments_current)?;
        if let Some(old) = items.iter().find(|item| old_enough(item, now)) {
            let mut witness = request.clone();
            // Recheck one old item plus one item allowed to start a delivery.
            // This bounds writer work even when a head has a large backlog.
            witness.candidate_ids = vec![old.item_id.clone()];
            for anchor in &items {
                if inbox::preview_anchor_conn(conn, request, anchor)? {
                    if anchor.item_id != old.item_id {
                        witness.candidate_ids.push(anchor.item_id.clone());
                    }
                    break;
                }
            }
            witnesses.push(witness);
        }
    }
    Ok((!witnesses.is_empty(), landed, witnesses))
}

impl AlfonsoCoreStore {
    pub fn user_notice_outage_heads(&self) -> Result<Vec<String>, CoreStoreError> {
        self.with_read(|conn| Ok(heads(conn)?.into_values().flatten().collect()))
    }

    /// The module supplies read-only scheduler plans. The store uses the actual
    /// claim selector both on the reader and again under each changed edge's
    /// writer, so a delivery, hold, move or concurrent claim defeats stale work.
    pub fn scan_user_notice_outages(
        &self,
        requests: &[InboxClaim],
        now: i64,
    ) -> Result<Vec<i64>, CoreStoreError> {
        let changes = self.with_read(|conn| {
            let mut hosts = heads(conn)?;
            let mut q = conn.prepare(
                "SELECT key FROM user_notice WHERE sender_kind='system' AND sender_id='system'
                AND (key GLOB 'host:*' OR key GLOB 'runner:*') AND resolved_at IS NULL",
            )?;
            for key in q.query_map([], |r| r.get::<_, String>(0))? {
                hosts.entry(key?).or_default();
            }
            let mut changes = Vec::new();
            for (key, host_heads) in hosts {
                if host_heads.is_empty() {
                    // A missing route alone is not evidence of recovery. Every
                    // affected head must have a new route and a recent landing.
                    if recovered_elsewhere(conn, &key)? {
                        changes.push((key, None));
                    }
                    continue;
                }
                let (holds, landed, witnesses) = condition(
                    conn,
                    &host_heads,
                    requests,
                    now,
                    self.mail_assignments_are_current(),
                )?;
                let previous = get_by_key_conn(conn, "system", "system", &key)?;
                let open = previous.as_ref().filter(|row| row.resolved_at.is_none());
                let delivered_since =
                    open.is_some_and(|row| landed.is_some_and(|at| at >= row.updated_at));
                if holds != open.is_some() || delivered_since {
                    changes.push((key, Some(witnesses)));
                }
            }
            Ok(changes)
        })?;
        let mut raised = Vec::new();
        for (key, witnesses) in changes {
            let sent = self.with_conn(|conn| {
                #[cfg(test)]
                let _timer = WriteTimer(std::time::Instant::now());
                let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
                let host_heads = heads(&tx)?.remove(&key).unwrap_or_default();
                if host_heads.is_empty() {
                    if recovered_elsewhere(&tx, &key)? {
                        resolve_system_notice(
                            &tx,
                            &key,
                            "Messages reach these Fonsos again on their new host.",
                            now,
                        )?;
                        tx.commit()?;
                    }
                    return Ok(None);
                }
                let Some(witnesses) = witnesses else {
                    // The host regained a route; the next scan can check its claims.
                    return Ok(None);
                };
                let (holds, landed, stuck) = condition(
                    &tx,
                    &host_heads,
                    &witnesses,
                    now,
                    self.mail_assignments_are_current(),
                )?;
                let row = get_by_key_conn(&tx, "system", "system", &key)?;
                if row.is_some_and(|row| {
                    row.resolved_at.is_none() && landed.is_some_and(|at| at >= row.updated_at)
                }) {
                    close_condition(&tx, &key, now)?;
                }
                let sent = if holds {
                    let notice = ProgramTakesNoMessages {
                        module: host_thing(&key),
                        fonsos: stuck_agents(&tx, &stuck)?,
                        stuck: OUTAGE_MS as u64,
                    };
                    reconcile_conn(&tx, &key, None, true, &notice.content(), now)?
                } else {
                    close_condition(&tx, &key, now)?;
                    None
                };
                if let Some(id) = sent {
                    // Display names are not stable identities and the body may
                    // omit some of them. Record the heads for this occurrence.
                    let affected: BTreeSet<_> = stuck
                        .iter()
                        .filter_map(|witness| match &witness.target {
                            InboxTarget::Head(head) => Some(head),
                            _ => None,
                        })
                        .collect();
                    let affected = serde_json::to_string(&affected).map_err(|error| {
                        rusqlite::Error::ToSqlConversionFailure(Box::new(error))
                    })?;
                    tx.execute(
                        "UPDATE user_notice SET outage_heads_json=?2 WHERE id=?1",
                        params![id, affected],
                    )?;
                }
                tx.commit()?;
                Ok(sent)
            })?;
            raised.extend(sent);
        }
        Ok(raised)
    }
}

#[cfg(test)]
#[path = "outage_tests.rs"]
mod tests;
