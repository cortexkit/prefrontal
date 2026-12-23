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

/// What the user calls each kind of delegated work.
fn work_label(kind: &str) -> &'static str {
    match kind {
        "task" => "worker",
        "sidekick" => "reader",
        "consult" => "Athena consult",
        _ => "delegated work",
    }
}

/// How long the work has been stuck, in whole minutes or hours.
fn stuck_for(since_ms: i64, now: i64) -> String {
    let minutes = now.saturating_sub(since_ms).max(0) / 60_000;
    match minutes {
        0..=1 => "a minute".into(),
        2..=119 => format!("{minutes} minutes"),
        _ => format!("{} hours", minutes / 60),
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

fn reconcile_stall(
    conn: &Connection,
    key: &str,
    content: &UserNoticeContent,
    now: i64,
) -> rusqlite::Result<Option<i64>> {
    let stall = escalated(conn, key)?;
    let head = stall.as_ref().map(|(owner, _)| owner.clone());
    let (kind, id) = identity(key)?;
    let filled = match &stall {
        Some((head, since)) => fill(
            content,
            &[
                ("agent", &agent_name(conn, head)?),
                ("work", work_label(kind)),
                ("execution_id", id),
                ("stuck_for", &stuck_for(*since, now)),
            ],
        ),
        None => fill(content, &[]),
    };
    // Unlike decision waits, execution stalls count only in the fleet total.
    reconcile_conn(conn, key, None, head.is_some(), &filled, now)
}

impl AlfonsoCoreStore {
    /// Discover escalated stalls on a reader; recheck each changed condition in
    /// its own write so a recovered execution cannot raise a stale notice.
    pub fn scan_user_notice_stalls(
        &self,
        now: i64,
        content: &UserNoticeContent,
    ) -> Result<Vec<i64>, CoreStoreError> {
        let candidates = self.with_read(changes)?;
        let mut sent = Vec::new();
        for key in candidates {
            let raised = self.with_conn(|conn| {
                #[cfg(test)]
                let _timer = WriteTimer(std::time::Instant::now());
                let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
                let raised = reconcile_stall(&tx, &key, content, now)?;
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
