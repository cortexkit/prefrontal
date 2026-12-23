use super::*;

pub(crate) mod head_delivery_refusals;
mod head_turn_failures;
mod outage;
mod quota_wait;
mod stall;
pub use quota_wait::{QuotaWait, QuotaWaitInputs};

// Producers build keys through this registry so each prefix has a label.
macro_rules! system_notice_prefixes {
    ($($kind:ident => ($prefix:literal, $label:literal)),+ $(,)?) => {
        #[derive(Clone, Copy)]
        pub(crate) enum SystemNoticePrefix { $($kind),+ }

        const SYSTEM_NOTICE_PREFIX_LABELS: &[(&str, &str)] = &[$(($prefix, $label)),+];

        impl SystemNoticePrefix {
            #[cfg(test)]
            const ALL: &[Self] = &[$(Self::$kind),+];

            fn prefix(self) -> &'static str {
                match self { $(Self::$kind => $prefix),+ }
            }

            pub(crate) fn key(self, suffix: &str) -> String {
                format!("{}:{suffix}", self.prefix())
            }
        }
    };
}

system_notice_prefixes! {
    Exec => ("exec", "stuck work"),
    Runner => ("runner", "messages not reaching a runner"),
    Host => ("host", "messages not reaching an agent's host"),
    DecisionWait => ("decision_wait", "agents waiting for your answer"),
    HeadTurnFailures => ("head-turn-failures", "agents whose turns keep failing"),
    HeadDeliveryRefusals => ("head-delivery-refusals", "agents whose messages the runner keeps refusing"),
    QuotaWait => ("quota-wait", "work waiting for quota"),
    SpendLimit => ("spend-limit", "spend limits reached"),
    RemoteHeadRetirement => ("remote-head-retirement", "agents reported on another computer at the same time"),
    BoardHistory => ("board-history", "old board history that couldn't be converted"),
    StalledMove => ("stalled-move", "agents waiting for the old computer to release their data"),
    Import => ("import", "chat imports"),
    SettingsConverted => ("settings-converted", "settings files converted to new setting names"),
}

pub(crate) fn import_end_notice_key(import_id: &str, terminal_count: u32) -> String {
    SystemNoticePrefix::Import.key(&format!("{import_id}:end:{terminal_count}"))
}

/// A finished import's last summary stays open this long. Then it is resolved,
/// so retention can remove it like any other closed system notice.
const IMPORT_SUMMARY_OPEN_MS: i64 = 7 * 86_400_000;
const IMPORT_SUMMARY_SETTLED: &str = "Closed a week after the import finished.";

/// Imports that ended at least `?1` ago and still have an open end summary.
/// `?2` is the import key prefix. A summary key ends in its terminal count, so
/// another import whose id merely starts with this one never matches.
const SETTLED_IMPORTS_WITH_OPEN_SUMMARY: &str = "SELECT r.import_id FROM import_run r
    WHERE r.state<>'running' AND r.ended_at_ms<=?1
      AND EXISTS(SELECT 1 FROM user_notice n
        WHERE n.sender_kind='system' AND n.sender_id='system' AND n.resolved_at IS NULL
          AND n.key>?2||r.import_id||':end:' AND n.key<?2||r.import_id||':end;'
          AND substr(n.key,length(?2||r.import_id||':end:')+1) NOT GLOB '*[^0-9]*')";

pub(crate) fn resolve_import_end_notices(
    conn: &Connection,
    import_id: &str,
    now: i64,
) -> rusqlite::Result<()> {
    resolve_import_end_notices_with(
        conn,
        import_id,
        "A newer summary of this import replaced this notice.",
        now,
    )
}

fn resolve_import_end_notices_with(
    conn: &Connection,
    import_id: &str,
    resolution: &str,
    now: i64,
) -> rusqlite::Result<()> {
    conn.execute(
        "UPDATE user_notice SET resolved_at=?3, resolution=?4,
         state=CASE WHEN state='dismissed' THEN state ELSE 'resolved' END
         WHERE sender_kind='system' AND sender_id='system' AND resolved_at IS NULL
           AND key>?1 AND key<?2 AND substr(key,length(?1)+1) NOT GLOB '*[^0-9]*'",
        params![
            SystemNoticePrefix::Import.key(&format!("{import_id}:end:")),
            SystemNoticePrefix::Import.key(&format!("{import_id}:end;")),
            now,
            resolution
        ],
    )?;
    Ok(())
}

impl AlfonsoCoreStore {
    /// Resolve the end summaries of imports that finished a week ago. Finding
    /// nothing due reads without taking the writer.
    pub fn resolve_settled_import_end_notices(&self, now: i64) -> Result<usize, CoreStoreError> {
        let ended_by = now.saturating_sub(IMPORT_SUMMARY_OPEN_MS);
        let prefix = SystemNoticePrefix::Import.key("");
        let settled = |conn: &Connection| {
            conn.prepare_cached(SETTLED_IMPORTS_WITH_OPEN_SUMMARY)?
                .query_map(params![ended_by, prefix], |row| row.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()
        };
        if self.with_read(settled)?.is_empty() {
            return Ok(0);
        }
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            let imports = settled(&tx)?;
            for import_id in &imports {
                resolve_import_end_notices_with(&tx, import_id, IMPORT_SUMMARY_SETTLED, now)?;
            }
            tx.commit()?;
            Ok(imports.len())
        })
    }
}

fn prefix_label(sender_kind: &str, prefix: Option<&str>) -> Option<&'static str> {
    if sender_kind != "system" {
        return None;
    }
    let prefix = prefix?;
    SYSTEM_NOTICE_PREFIX_LABELS
        .iter()
        .find_map(|(known, label)| (*known == prefix).then_some(*label))
}

/// Shared wording for system-produced notices on any display surface.
pub fn system_notice_prefix_label(prefix: &str) -> Option<&'static str> {
    prefix_label("system", Some(prefix))
}

impl UserNotice {
    /// A human label for the first key segment targeted by a prefix mute.
    /// Agent-defined and unknown system prefixes have no shared wording.
    pub fn prefix_label(&self) -> Option<&'static str> {
        prefix_label(
            &self.sender_kind,
            self.key.as_deref().and_then(|key| key.split(':').next()),
        )
    }
}

impl UserNoticeMute {
    /// The same human label as notices with this system prefix, if known.
    pub fn prefix_label(&self) -> Option<&'static str> {
        prefix_label(&self.sender_kind, self.prefix.as_deref())
    }
}

/// System producers use the same key alphabet and length as head sends.
pub fn valid_system_notice_key(key: &str) -> bool {
    (1..=128).contains(&key.len())
        && key
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._:-".contains(&b))
}

/// Notice text is written by the module with `{name}` placeholders, and the
/// store fills them with facts about one notice. Values are inserted in a single
/// pass and never scanned again, so a value that happens to contain a
/// placeholder's spelling (an agent's question, say) stays literal. Unknown
/// placeholders are kept as written.
fn fill_text(template: &str, facts: &[(&str, &str)]) -> String {
    let mut out = String::with_capacity(template.len());
    let mut rest = template;
    while let Some(open) = rest.find('{') {
        out.push_str(&rest[..open]);
        let tail = &rest[open + 1..];
        let fact = facts.iter().find(|(name, _)| {
            tail.strip_prefix(name)
                .is_some_and(|after| after.starts_with('}'))
        });
        match fact {
            Some((name, value)) => {
                out.push_str(value);
                rest = &tail[name.len() + 1..];
            }
            None => {
                out.push('{');
                rest = tail;
            }
        }
    }
    out.push_str(rest);
    out
}

fn fill(content: &UserNoticeContent, facts: &[(&str, &str)]) -> UserNoticeContent {
    UserNoticeContent {
        title: fill_text(&content.title, facts),
        body: content.body.as_deref().map(|body| fill_text(body, facts)),
        severity: content.severity.clone(),
        key: content.key.clone(),
        attachments: content.attachments.clone(),
    }
}

/// Cut text to `max` characters, ending with an ellipsis when cut.
fn clip(text: &str, max: usize) -> String {
    let text = text.trim();
    if text.chars().count() <= max {
        return text.to_owned();
    }
    let mut cut: String = text.chars().take(max.saturating_sub(1)).collect();
    cut.push('…');
    cut
}

/// The display name of an agent, falling back to its id when the registry has
/// no name, so a notice still says who it is about.
fn agent_name(conn: &Connection, agent_id: &str) -> rusqlite::Result<String> {
    let name: Option<String> = conn
        .query_row(
            "SELECT NULLIF(trim(name),'') FROM agent WHERE agent_id=?1",
            [agent_id],
            |r| r.get(0),
        )
        .optional()?
        .flatten();
    Ok(clip(name.as_deref().unwrap_or(agent_id), 40))
}

#[cfg(test)]
thread_local! { static MAX_HOLD: std::cell::Cell<std::time::Duration> = const { std::cell::Cell::new(std::time::Duration::ZERO) }; }
// Writer transactions the scans opened. Tests assert one transaction per
// changed condition, which is what keeps each write short; wall-clock holds
// also measure the machine's disk and load, so they are reported, not asserted.
#[cfg(test)]
thread_local! { static WRITES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }
#[cfg(test)]
struct WriteTimer(std::time::Instant);
#[cfg(test)]
impl Drop for WriteTimer {
    fn drop(&mut self) {
        MAX_HOLD.with(|max| max.set(max.get().max(self.0.elapsed())));
        WRITES.with(|writes| writes.set(writes.get() + 1));
    }
}

/// Apply a producer's edge, not a send on every scan. Expiry and dismissal do
/// not end a measured condition; only its resolution permits another send.
pub(crate) fn reconcile_conn(
    conn: &Connection,
    key: &str,
    subject: Option<&str>,
    holds: bool,
    content: &UserNoticeContent,
    now: i64,
) -> rusqlite::Result<Option<i64>> {
    let previous = get_by_key_conn(conn, "system", "system", key)?;
    if !holds {
        if let Some(mut row) = previous.filter(|row| row.resolved_at.is_none()) {
            row.resolved_at = Some(now);
            if row.state != "dismissed" {
                row.state = "resolved".into();
            }
            // Expiry hides a notice; a producer must still close its condition.
            save_conn(conn, &row)?;
        }
        return Ok(None);
    }
    if previous
        .as_ref()
        .is_some_and(|row| row.resolved_at.is_none())
    {
        return Ok(None);
    }
    let mut row = if let Some(mut row) = previous {
        row.subject_agent_id = subject.map(str::to_owned);
        row.requested_severity = content.severity.clone();
        row.delivered_severity = content.severity.clone();
        row.rate_limit_mark = "none".into();
        row.title = content.title.clone();
        row.body = content.body.clone();
        row.attachments = content.attachments.clone();
        row.resolution = None;
        row.state = "unread".into();
        row.updated_at = now;
        row.update_count += 1;
        row.read_at = None;
        row.dismissed_at = None;
        row.resolved_at = None;
        row.expired_at = None;
        row.pushed_at = None;
        row.last_pushed_severity = None;
        row.pushed_update_count = None;
        row
    } else {
        insert_conn(
            conn,
            &NewUserNotice {
                sender_kind: "system".into(),
                sender_id: "system".into(),
                subject_agent_id: subject.map(str::to_owned),
                key: Some(key.into()),
                requested_severity: content.severity.clone(),
                delivered_severity: content.severity.clone(),
                rate_limit_mark: "none".into(),
                title: content.title.clone(),
                body: content.body.clone(),
                attachments: content.attachments.clone(),
                now,
            },
        )?
    };
    if row.delivered_severity == "urgent" && !send::muted_conn(conn, &row, now)? {
        row.last_pushed_severity = Some("urgent".into());
        row.pushed_update_count = Some(row.update_count);
        row.pushed_at = Some(now);
    }
    save_conn(conn, &row)?;
    Ok(Some(row.id))
}

const DECISION_WAIT_START: &str = "notices.decision_wait_started_at";
const DECISION_WAIT_BACKFILL: &str = "notices.decision_wait_backfilled_at";

// System conditions must close even if the notice has expired or been dismissed.
pub(crate) fn resolve_system_notice(
    c: &Connection,
    key: &str,
    resolution: &str,
    now: i64,
) -> rusqlite::Result<()> {
    c.execute(
        "UPDATE user_notice SET resolved_at=?2, resolution=?3,
         state=CASE WHEN state='dismissed' THEN state ELSE 'resolved' END
         WHERE sender_kind='system' AND sender_id='system' AND key=?1 AND resolved_at IS NULL",
        params![key, now, resolution],
    )?;
    Ok(())
}

/// End conditions that this computer can no longer observe once a head leaves.
pub(crate) fn close_head_alerts(
    c: &Connection,
    agent: &str,
    resolution: &str,
    now: i64,
) -> rusqlite::Result<()> {
    for kind in [
        SystemNoticePrefix::HeadTurnFailures,
        SystemNoticePrefix::HeadDeliveryRefusals,
    ] {
        resolve_system_notice(c, &kind.key(agent), resolution, now)?;
    }
    c.execute(
        "DELETE FROM runner_head_turn_failures WHERE agent_id=?1",
        [agent],
    )?;
    c.execute(
        "DELETE FROM runner_head_delivery_refusals WHERE agent_id=?1",
        [agent],
    )?;
    Ok(())
}

pub(crate) fn stalled_move(
    c: &Connection,
    cut: &str,
    agent: &str,
    now: i64,
) -> rusqlite::Result<()> {
    let name = agent_name(c, agent)?;
    let content = UserNoticeContent {
        title: format!("{name}'s move to another computer has not finished"),
        body: Some(format!(
            "{name} now runs on another computer, but that computer has not confirmed that it has the agent's data, one hour after the move started (move {cut}). Prefrontal keeps the copy on this computer unchanged and does not delete it."
        )),
        severity: "attention".into(),
        key: None,
        attachments: None,
    };
    reconcile_conn(
        c,
        &SystemNoticePrefix::StalledMove.key(cut),
        Some(agent),
        true,
        &content,
        now,
    )?;
    Ok(())
}

pub(crate) fn resolve_stalled_move(c: &Connection, cut: &str, now: i64) -> rusqlite::Result<()> {
    resolve_system_notice(
        c,
        &SystemNoticePrefix::StalledMove.key(cut),
        "The other computer confirmed it has the agent's data.",
        now,
    )
}

fn decision_clock(conn: &Connection, key: &str) -> rusqlite::Result<Option<i64>> {
    conn.query_row(
        "SELECT json_extract(value_json,'$') FROM module_config WHERE key=?1",
        [key],
        |row| row.get(0),
    )
    .optional()
}

fn decision_start(conn: &Connection) -> rusqlite::Result<Option<i64>> {
    decision_clock(conn, DECISION_WAIT_START)
}

fn decision_head(
    conn: &Connection,
    id: &str,
    cutoff: i64,
    raise_after: Option<i64>,
) -> rusqlite::Result<Option<String>> {
    conn.query_row(
        &format!(
            "SELECT head_agent_id FROM ask_requests a WHERE request_id=?1
        AND {} AND {PERSON_WAIT_SINCE}<?2 AND (?3 IS NULL OR {PERSON_WAIT_SINCE}>?3)",
            head_pending()
        ),
        params![id, cutoff, raise_after],
        |r| r.get(0),
    )
    .optional()
}

/// When the person's wait on an ask began: when it was filed, or when its
/// supervisor escalated it, since a supervisor-held ask reaches the person only then.
const PERSON_WAIT_SINCE: &str = "COALESCE(a.escalated_at, a.asked_at)";

// head_agent_id is placement, not proof that the head filed the ask: verified
// worker scopes may inherit that placement from their parent. Exclude worker
// asks even when both attribution columns name a head.
fn head_pending() -> String {
    format!(
        "a.recipient_kind='user' AND a.head_agent_id IS NOT NULL
    AND a.answered_at IS NULL AND a.canceled_at IS NULL AND a.auto_proceeded_at IS NULL
    AND NOT EXISTS(SELECT 1 FROM ask_kept_for_later k WHERE k.request_id=a.request_id)
    AND NOT {}",
        crate::ask::WORKER_ASK_SQL
    )
}

impl AlfonsoCoreStore {
    pub fn raise_board_history_opaque(
        &self,
        room: &crate::board_history::OpaqueRoom,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        let key = SystemNoticePrefix::BoardHistory
            .key(blake3::hash(room.room_id.as_bytes()).to_hex().as_str());
        let content = UserNoticeContent {
            title: "Old board history couldn't be converted".into(),
            body: Some(format!(
                "Prefrontal couldn't convert part of this agent's old board history (room {}, from entry {}). That history stays in the old room, and prefrontal won't clean up old board rooms until it's resolved. The agent's current board isn't affected.",
                room.room_id, room.seq
            )),
            severity: "attention".into(),
            key: None,
            attachments: None,
        };
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            reconcile_conn(&tx, &key, Some(&room.agent), true, &content, now)?;
            tx.commit()
        })
    }

    /// Tell the person, once, which settings startup converted or dropped in
    /// their settings files. `changes` holds one line per file and setting.
    /// The same list never makes a second notice.
    pub fn raise_settings_conversion_notice(
        &self,
        changes: &[String],
        now: i64,
    ) -> Result<(), CoreStoreError> {
        if changes.is_empty() {
            return Ok(());
        }
        let listed = changes
            .iter()
            .map(|line| format!("- {line}"))
            .collect::<Vec<_>>()
            .join("\n");
        let content = UserNoticeContent {
            title: "Agent Coordination updated your settings files".into(),
            body: Some(format!(
                "Some settings were renamed or removed. Agent Coordination changed these entries in your settings files and kept a copy of each original file:\n{listed}"
            )),
            severity: "info".into(),
            key: None,
            attachments: None,
        };
        let key = SystemNoticePrefix::SettingsConverted
            .key(blake3::hash(listed.as_bytes()).to_hex().as_str());
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            reconcile_conn(&tx, &key, None, true, &content, now)?;
            tx.commit()
        })
    }

    pub fn raise_remote_head_retirement_breaker(&self, now: i64) -> Result<(), CoreStoreError> {
        let content = UserNoticeContent {
            title: "Prefrontal kept several agents' sessions after a location report".into(),
            body: Some("Entorhinal reported that two or more agents on this computer now run on another computer, in the same check. That is not a normal move, so prefrontal ended none of their sessions. Until prefrontal restarts, it ends no session for a move. Check where each agent runs with `ck agents where <name>`. If an agent really moved, restart prefrontal after its move finishes.".into()),
            severity: "attention".into(),
            key: None,
            attachments: None,
        };
        let key = SystemNoticePrefix::RemoteHeadRetirement.key("breaker");
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            reconcile_conn(&tx, &key, None, true, &content, now)?;
            tx.commit()
        })?;
        Ok(())
    }

    pub fn resolve_remote_head_retirement_breaker(&self, now: i64) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            resolve_system_notice(
                conn,
                &SystemNoticePrefix::RemoteHeadRetirement.key("breaker"),
                "Prefrontal restarted, so moved sessions end normally again.",
                now,
            )
        })
    }

    fn user_notice_decision_wait_start(&self, now: i64) -> Result<i64, CoreStoreError> {
        if let Some(start) = self.with_read(decision_start)? {
            return Ok(start);
        }
        self.with_conn(|conn| {
            #[cfg(test)]
            let _timer = WriteTimer(std::time::Instant::now());
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            // A restart or a concurrent first scan must not move the boundary
            // and reclassify already parked asks as newly overdue decisions.
            tx.execute(
                "INSERT INTO module_config(key,value_json,updated_at) VALUES(?1,?2,?3)
                ON CONFLICT(key) DO NOTHING",
                params![DECISION_WAIT_START, now.to_string(), now],
            )?;
            let start = decision_start(&tx)?.ok_or(rusqlite::Error::InvalidQuery)?;
            tx.commit()?;
            Ok(start)
        })
    }

    /// Discovery never takes the writer. Each changed condition is rechecked in
    /// its own short transaction, including its persisted notice edge.
    pub fn scan_user_notice_decision_wait(
        &self,
        now: i64,
        delay_ms: i64,
        content: &UserNoticeContent,
    ) -> Result<Vec<i64>, CoreStoreError> {
        let started = self.user_notice_decision_wait_start(now)?;
        // wait start + delay > started, expressed without SQLite integer overflow.
        // An underflowing lower bound is below every representable wait start.
        let cutoff = now.saturating_sub(delay_ms);
        let (candidates, raise_after) = self.with_read(|conn| {
            let raise_after = started
                .checked_sub(delay_ms)
                .max(decision_clock(conn, DECISION_WAIT_BACKFILL)?);
            let mut q = conn.prepare(&format!(
                "SELECT request_id FROM ask_requests a WHERE {} AND {PERSON_WAIT_SINCE}<?1
                 AND (?2 IS NULL OR {PERSON_WAIT_SINCE}>?2)
                 UNION SELECT substr(key,15) FROM user_notice WHERE sender_kind='system'
                 AND sender_id='system' AND key GLOB 'decision_wait:*' AND resolved_at IS NULL",
                head_pending()
            ))?;
            let ids = q
                .query_map(params![cutoff, raise_after], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let mut changed = Vec::new();
            for id in ids {
                let key = SystemNoticePrefix::DecisionWait.key(&id);
                if !valid_system_notice_key(&key) {
                    return Err(rusqlite::Error::InvalidParameterName(key));
                }
                let row = get_by_key_conn(conn, "system", "system", &key)?;
                let open = row.as_ref().is_some_and(|row| row.resolved_at.is_none());
                let holds =
                    decision_head(conn, &id, cutoff, if open { None } else { raise_after })?
                        .is_some();
                if holds != open {
                    changed.push(id);
                }
            }
            Ok((changed, raise_after))
        })?;
        let mut sent = Vec::new();
        for id in candidates {
            let raised = self.with_conn(|conn| {
                #[cfg(test)]
                let _timer = WriteTimer(std::time::Instant::now());
                let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
                let key = SystemNoticePrefix::DecisionWait.key(&id);
                let open = get_by_key_conn(&tx, "system", "system", &key)?
                    .is_some_and(|row| row.resolved_at.is_none());
                let head = decision_head(&tx, &id, cutoff, if open { None } else { raise_after })?;
                let filled = match &head {
                    Some(head) => {
                        let question: Option<String> = tx.query_row(
                            "SELECT COALESCE(NULLIF(trim(form_title),''), question)
                             FROM ask_requests WHERE request_id=?1",
                            [&id],
                            |r| r.get(0),
                        )?;
                        fill(
                            content,
                            &[
                                ("agent", &agent_name(&tx, head)?),
                                ("question", &clip(question.as_deref().unwrap_or(""), 300)),
                            ],
                        )
                    }
                    None => fill(content, &[]),
                };
                let raised =
                    reconcile_conn(&tx, &key, head.as_deref(), head.is_some(), &filled, now)?;
                tx.commit()?;
                Ok(raised)
            })?;
            sent.extend(raised);
        }
        Ok(sent)
    }
}

#[cfg(test)]
mod departed_head_tests;
#[cfg(test)]
mod tests;
