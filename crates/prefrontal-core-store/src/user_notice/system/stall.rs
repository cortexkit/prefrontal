use super::*;

fn identity(key: &str) -> rusqlite::Result<(&str, &str)> {
    if valid_system_notice_key(key) {
        if let Some((kind, id)) = key.strip_prefix("exec:").and_then(|s| s.split_once(':')) {
            if !kind.is_empty() && !id.is_empty() {
                return Ok((kind, id));
            }
        }
    }
    Err(rusqlite::Error::InvalidParameterName(key.into()))
}

fn owner(conn: &Connection, key: &str) -> rusqlite::Result<Option<String>> {
    Ok(escalated(conn, key)?.map(|(owner, _)| owner))
}

/// The owning head and the time the execution stopped moving, while the stall
/// is escalated (its owner has been alerted at least twice).
fn escalated(conn: &Connection, key: &str) -> rusqlite::Result<Option<(String, i64)>> {
    let (kind, id) = identity(key)?;
    conn.query_row(
        "SELECT owner, stalled_since_ms FROM owned_execution_stall
         WHERE kind=?1 AND execution_id=?2 AND notice_count>=2",
        params![kind, id],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )
    .optional()
}

fn work_kind(kind: &str) -> WorkKind {
    match kind {
        "task" => WorkKind::Worker,
        "sidekick" => WorkKind::Research,
        "consult" => WorkKind::Review,
        _ => WorkKind::Other,
    }
}

fn changes(conn: &Connection) -> rusqlite::Result<Vec<String>> {
    let prefix = SystemNoticePrefix::Exec.prefix();
    let mut q = conn.prepare(&format!(
        "SELECT '{prefix}:' || kind || ':' || execution_id FROM owned_execution_stall WHERE notice_count>=2
         UNION SELECT key FROM user_notice WHERE sender_kind='system' AND sender_id='system'
         AND key GLOB '{prefix}:*' AND resolved_at IS NULL",
    ))?;
    let keys = q
        .query_map([], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut changed = Vec::new();
    for key in keys {
        let holds = owner(conn, &key)?.is_some();
        let open = get_by_key_conn(conn, "system", "system", &key)?
            .is_some_and(|row| row.resolved_at.is_none());
        if holds != open {
            changed.push(key);
        }
    }
    Ok(changed)
}

fn reconcile_stall(conn: &Connection, key: &str, now: i64) -> rusqlite::Result<Option<i64>> {
    let Some((head, since)) = escalated(conn, key)? else {
        close_condition(conn, key, now)?;
        return Ok(None);
    };
    let (kind, _) = identity(key)?;
    let notice = WorkStuck {
        fonso: fonso(conn, &head)?,
        kind: work_kind(kind),
        stuck: nonnegative(now.saturating_sub(since)),
    };
    // Unlike decision waits, execution stalls count only in the fleet total.
    reconcile_conn(conn, key, None, true, &notice.content(), now)
}

impl AlfonsoCoreStore {
    /// Discover escalated stalls on a reader; recheck each changed condition in
    /// its own write so a recovered execution cannot raise a stale notice.
    pub fn scan_user_notice_stalls(&self, now: i64) -> Result<Vec<i64>, CoreStoreError> {
        let candidates = self.with_read(changes)?;
        let mut sent = Vec::new();
        for key in candidates {
            let raised = self.with_conn(|conn| {
                #[cfg(test)]
                let _timer = WriteTimer(std::time::Instant::now());
                let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
                let raised = reconcile_stall(&tx, &key, now)?;
                tx.commit()?;
                Ok(raised)
            })?;
            sent.extend(raised);
        }
        Ok(sent)
    }
}

#[cfg(test)]
#[path = "stall_tests.rs"]
mod tests;
