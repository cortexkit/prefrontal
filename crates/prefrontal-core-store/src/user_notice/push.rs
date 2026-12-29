use super::*;

/// A committed push reservation. Summary membership is used only for retries.
#[derive(Debug, Clone)]
pub struct UserNoticePush {
    pub record_id: String,
    pub delivery_key: String,
    pub notices: Vec<UserNotice>,
    pub summary: bool,
}

#[cfg(test)]
mod tests;

impl UserNoticePush {
    fn single(notice: UserNotice) -> Self {
        let record_id = format!("notice-{}", notice.id);
        Self {
            delivery_key: format!("{record_id}:update:{}", notice.pushed_update_count.unwrap()),
            record_id,
            notices: vec![notice],
            summary: false,
        }
    }

    fn summary(pass: i64, notices: Vec<UserNotice>) -> Self {
        Self {
            record_id: "notice-summary".into(),
            delivery_key: format!("notice-summary:{pass}"),
            notices,
            summary: true,
        }
    }
}

fn single_eligible(conn: &Connection, row: &UserNotice, now: i64) -> rusqlite::Result<bool> {
    Ok(matches!(row.state.as_str(), "unread" | "read")
        && row.resolved_at.is_none()
        && row.dismissed_at.is_none()
        && row.expired_at.is_none()
        && row.last_pushed_severity.as_deref() == Some(row.delivered_severity.as_str())
        && matches!(row.delivered_severity.as_str(), "attention" | "urgent")
        && !send::muted_conn(conn, row, now)?)
}

/// How long a single attention reservation without a receipt is still sent
/// by recovery. The scheduler reserves at most one attention push an hour, so
/// an older reservation is stale news.
pub const ATTENTION_RECOVERY_WINDOW_MS: i64 = 3_600_000;

/// How long recovery still sends an urgent reservation or a summary without a receipt. A store
/// that was put back from a backup can lack the receipts of alerts that rang long ago.
const URGENT_RECOVERY_WINDOW_MS: i64 = 86_400_000;

// Match the partial recovery index. Older attention reservations with no
// classification may have already lost their summary membership.
const MISSING_PUSH_SQL: &str = "SELECT 'notice-'||id||':update:'||pushed_update_count AS key FROM user_notice n
    WHERE pushed_update_count IS NOT NULL
      AND (last_pushed_severity='urgent' OR last_pushed_severity='attention' AND attention_summary_pass=0)
      AND (CASE WHEN last_pushed_severity='attention' THEN pushed_at+3600000
                WHEN update_count>pushed_update_count THEN MAX(COALESCE(pushed_at,updated_at),updated_at)+86400000
                ELSE pushed_at+86400000 END)>=?1
      AND NOT EXISTS(SELECT 1 FROM ask_push_delivery p INDEXED BY ask_push_delivery_by_key
         WHERE p.ask_id='notice-'||n.id AND p.delivery_key='notice-'||n.id||':update:'||n.pushed_update_count)
    UNION SELECT 'notice-summary:'||pass_id FROM user_notice_summary_push s
      WHERE s.created_at>=?2 AND NOT EXISTS(SELECT 1 FROM ask_push_delivery p INDEXED BY ask_push_delivery_by_key
         WHERE p.ask_id='notice-summary' AND p.delivery_key='notice-summary:'||s.pass_id)";

const PRUNE_SUMMARY_SQL: &str = "DELETE FROM user_notice_summary_push WHERE created_at<=?1 OR
    (EXISTS(SELECT 1 FROM ask_push_delivery p WHERE p.ask_id='notice-summary' AND p.delivery_key='notice-summary:'||pass_id)
     AND NOT EXISTS(SELECT 1 FROM ask_push_delivery p WHERE p.ask_id='notice-summary' AND p.delivery_key='notice-summary:'||pass_id AND p.retry_due_at IS NOT NULL))";

impl AlfonsoCoreStore {
    pub fn user_notice_push_has_receipt(
        &self,
        record_id: &str,
        key: &str,
    ) -> Result<bool, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM ask_push_delivery INDEXED BY ask_push_delivery_by_key
                    WHERE ask_id=?1 AND delivery_key=?2)",
                params![record_id, key],
                |r| r.get(0),
            )
        })
    }
    /// Eligibility is read under the same writer that records the entire pass.
    /// Inclusive timestamps preserve sends committed under a frozen clock.
    pub fn schedule_user_notice_attention(
        &self,
        clock: impl FnOnce() -> i64,
    ) -> Result<Option<UserNoticePush>, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            let now = clock();
            let (last, counter): (Option<i64>, i64) = tx.query_row(
                "SELECT last_attention_push_at,summary_pass_counter FROM user_notice_attention WHERE id=1",
                [], |r| Ok((r.get(0)?,r.get(1)?)))?;
            if last.is_some_and(|last| now.saturating_sub(last) < ATTENTION_RECOVERY_WINDOW_MS) { return Ok(None); }
            let rows = {
                let mut q = tx.prepare_cached("SELECT n.* FROM user_notice n WHERE delivered_severity='attention'
                    AND state='unread' AND resolved_at IS NULL AND dismissed_at IS NULL AND expired_at IS NULL
                    AND (last_pushed_severity IS NULL OR last_pushed_severity='info')
                    AND NOT EXISTS(SELECT 1 FROM say_notice s WHERE s.notice_id=n.id AND s.update_count=n.update_count AND s.deliver_phone=0)
                    AND (?1 IS NULL OR updated_at>=?1) ORDER BY updated_at DESC,id DESC")?;
                let rows = q.query_map([last], row_to_user_notice)?.collect::<rusqlite::Result<Vec<_>>>()?;
                rows
            };
            let mut eligible = Vec::new();
            for mut row in rows {
                if send::muted_conn(&tx, &row, now)? { continue; }
                row.last_pushed_severity = Some("attention".into());
                row.pushed_update_count = Some(row.update_count);
                row.pushed_at = Some(now);
                eligible.push(row);
            }
            if eligible.is_empty() { return Ok(None); }
            let pass = counter + 1;
            let summary_pass = if eligible.len() == 1 { 0 } else { pass };
            for row in &eligible {
                tx.execute("UPDATE user_notice SET attention_summary_pass=?1, last_pushed_severity='attention',
                    pushed_update_count=update_count, pushed_at=?2 WHERE id=?3", params![summary_pass,now,row.id])?;
            }
            let push = if eligible.len() == 1 { UserNoticePush::single(eligible.remove(0)) } else {
                for row in &eligible {
                    tx.execute("INSERT INTO user_notice_summary_push(pass_id,notice_id,created_at) VALUES (?1,?2,?3)", params![pass,row.id,now])?;
                }
                UserNoticePush::summary(pass, eligible)
            };
            tx.execute("UPDATE user_notice_attention SET last_attention_push_at=?1,summary_pass_counter=?2 WHERE id=1", params![now,pass])?;
            tx.commit()?;
            Ok(Some(push))
        })
    }

    /// Rebuild retries from current rows, never from the originally sealed text.
    pub fn user_notice_push_for_key(
        &self,
        key: &str,
        now: i64,
    ) -> Result<Option<UserNoticePush>, CoreStoreError> {
        self.with_read(|conn| {
            if let Some(pass) = key.strip_prefix("notice-summary:").and_then(|p| p.parse::<i64>().ok()) {
                let mut q = conn.prepare_cached("SELECT n.* FROM user_notice_summary_push p JOIN user_notice n ON n.id=p.notice_id
                    WHERE p.pass_id=?1 AND n.state='unread' AND n.delivered_severity='attention'
                    AND n.last_pushed_severity='attention' AND n.pushed_at=p.created_at
                    AND (n.attention_summary_pass=p.pass_id OR n.attention_summary_pass IS NULL)
                    AND n.resolved_at IS NULL AND n.dismissed_at IS NULL AND n.expired_at IS NULL
                    AND NOT EXISTS(SELECT 1 FROM say_notice s WHERE s.notice_id=n.id AND s.update_count=n.update_count AND s.deliver_phone=0)
                    ORDER BY n.updated_at DESC,n.id DESC")?;
                let rows = q.query_map([pass], row_to_user_notice)?.collect::<rusqlite::Result<Vec<_>>>()?;
                let mut notices = Vec::new();
                for row in rows { if !send::muted_conn(conn,&row,now)? { notices.push(row); } }
                return Ok((!notices.is_empty()).then(|| UserNoticePush::summary(pass,notices)));
            }
            let Some((id, update)) = key.strip_prefix("notice-").and_then(|s| s.split_once(":update:")) else { return Ok(None); };
            let (Ok(id),Ok(update)) = (id.parse::<i64>(),update.parse::<i64>()) else { return Ok(None); };
            let Some(row) = get_conn(conn,id)? else { return Ok(None); };
            Ok((row.pushed_update_count == Some(update) && single_eligible(conn,&row,now)?).then(|| UserNoticePush::single(row)))
        })
    }

    /// A reservation with no receipt is an outbox entry left by a crashed sender,
    /// or by a send that could not be attempted. A single attention reservation
    /// is recovered for an hour, urgent ones and summaries for a day. An urgent notice
    /// that was sent again since counts from that time: the new text never rang.
    pub fn missing_user_notice_push_keys(&self, now: i64) -> Result<Vec<String>, CoreStoreError> {
        self.with_read(|conn| {
            let mut q = conn.prepare_cached(MISSING_PUSH_SQL)?;
            let rows = q
                .query_map([now, now.saturating_sub(URGENT_RECOVERY_WINDOW_MS)], |r| {
                    r.get(0)
                })?
                .collect();
            rows
        })
    }

    pub fn prune_user_notice_summary_pushes(&self, now: i64) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            conn.execute(
                PRUNE_SUMMARY_SQL,
                [now.saturating_sub(URGENT_RECOVERY_WINDOW_MS)],
            )?;
            Ok(())
        })
    }
}
