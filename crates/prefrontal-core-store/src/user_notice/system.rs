use std::collections::HashSet;

use super::own::*;
use super::*;

mod admission_wait;
pub(crate) mod head_delivery_refusals;
mod head_turn_failures;
mod outage;
pub(crate) mod quota_wait;
mod stall;
pub(crate) use head_delivery_refusals::head_delivery_refusals_key;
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
    HeadPlanCompatibility => ("head-plan-compatibility", "agents whose chat can't take new instructions"),
    QuotaWait => ("quota-wait", "work waiting for quota"),
    PaidChoice => ("paid-choice", "work waiting for a decision about a pay-per-use key"),
    SpendLimit => ("spend-limit", "spend limits reached"),
    RemoteHeadRetirement => ("remote-head-retirement", "agents reported on another computer at the same time"),
    StalledMove => ("stalled-move", "agents waiting for the old computer to release their data"),
    Import => ("import", "chat imports"),
    ModuleStopped => ("module-stopped", "modules your chats go on without"),
    SetBack => ("records-set-back", "CortexKit's records set back"),
    LeftFiles => ("left-files", "files that a moved or retired Fonso left behind"),
    ChatMissing => ("chat-missing", "chats that a backup didn't have"),
    PersonaMissing => ("fonso-persona-missing", "Fonsos whose persona isn't installed any more"),
    AdmissionWait => ("fonso-admission-wait", "Fonsos that can't take messages after a restore or a new computer"),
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

/// Cut text to `max` characters, ending with an ellipsis when cut.
pub(crate) fn clip(text: &str, max: usize) -> String {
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
pub(crate) fn agent_name(conn: &Connection, agent_id: &str) -> rusqlite::Result<String> {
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

/// Tell the person once per chat that its plan can't change any more.
pub(crate) fn chat_takes_no_changes(
    conn: &Connection,
    binding: &crate::runner_head::RunnerHeadBinding,
    now_ms: i64,
) -> rusqlite::Result<()> {
    let agent = &binding.agent_id;
    let key = SystemNoticePrefix::HeadPlanCompatibility.key(&format!(
        "{agent}:{}:{}:{}",
        binding.runner_module, binding.harness, binding.native_session,
    ));
    let content = FonsoChatTakesNoChanges(fonso(conn, agent)?).content();
    send_system_notice_content_conn(conn, Some(agent), &key, || content, || now_ms)
}

pub(crate) fn fonso(conn: &Connection, id: &str) -> rusqlite::Result<Thing> {
    Ok(Thing::new(id, &agent_name(conn, id)?))
}

pub(crate) fn close_condition(conn: &Connection, key: &str, now: i64) -> rusqlite::Result<()> {
    if let Some(mut row) =
        get_by_key_conn(conn, "system", "system", key)?.filter(|row| row.resolved_at.is_none())
    {
        row.resolved_at = Some(now);
        if row.state != "dismissed" {
            row.state = "resolved".into();
        }
        // Expiry hides a notice; a producer must still close its condition.
        save_conn(conn, &row)?;
    }
    Ok(())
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
    if !holds {
        close_condition(conn, key, now)?;
        return Ok(None);
    }
    let previous = get_by_key_conn(conn, "system", "system", key)?;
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
        row.words_json = content.words_json.clone();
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
                words_json: content.words_json.clone(),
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
    let to = c.query_row(
        "SELECT holder_box, holder_name FROM entorhinal_residence
         WHERE agent_id=?1 AND status='held_elsewhere'
           AND NULLIF(trim(holder_box),'') IS NOT NULL AND NULLIF(trim(holder_name),'') IS NOT NULL",
        [agent],
        |r| Ok(Thing::new(r.get::<_, String>(0)?, &r.get::<_, String>(1)?)),
    ).optional()?;
    let content = MoveUnconfirmed {
        fonso: fonso(c, agent)?,
        to,
    }
    .content();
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
     AND NOT {} AND NOT {}",
        crate::ask::WORKER_ASK_SQL,
        crate::ask::open_again::REOPENED_SQL
    )
}

/// Whether quiet hours keep back the reminder for a question of `head`. A reminder
/// that was raised before they began, but not sent yet, is kept back as well: the
/// hourly send would ring during them. Its question raises it anew when they end.
fn held_by_quiet_hours(
    head: &str,
    reminder: Option<&UserNotice>,
    quiet_heads: &HashSet<String>,
) -> bool {
    quiet_heads.contains(head)
        && reminder
            .filter(|row| row.resolved_at.is_none())
            .is_none_or(|row| {
                row.state == "unread"
                    && row.expired_at.is_none()
                    && row.last_pushed_severity.is_none()
            })
}

impl AlfonsoCoreStore {
    pub fn raise_remote_head_retirement_breaker(&self, now: i64) -> Result<(), CoreStoreError> {
        let content = FonsosReportedElsewhere.content();
        let key = SystemNoticePrefix::RemoteHeadRetirement.key("breaker");
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            if crate::replaced_computer::active(&tx)? {
                return Ok(());
            }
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
                "Agent Coordination restarted, so chats of moved Fonsos end normally again.",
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

    /// The heads with a question that has waited longer than `delay_ms`, each with
    /// the project folder it runs in, if it is bound to one.
    pub fn heads_with_overdue_questions(
        &self,
        now: i64,
        delay_ms: i64,
    ) -> Result<Vec<(String, Option<String>)>, CoreStoreError> {
        self.with_read(|conn| {
            let mut q = conn.prepare_cached(&format!(
                "SELECT DISTINCT a.head_agent_id,
                   (SELECT b.project_root FROM runner_head_binding b WHERE b.agent_id=a.head_agent_id)
                 FROM ask_requests a WHERE {} AND {PERSON_WAIT_SINCE}<?1",
                head_pending()
            ))?;
            let heads = q
                .query_map([now.saturating_sub(delay_ms)], |r| {
                    Ok((r.get(0)?, r.get(1)?))
                })?
                .collect();
            heads
        })
    }

    /// Discovery never takes the writer. Each changed condition is rechecked in
    /// its own short transaction, including its persisted notice edge. No reminder
    /// is raised for the `quiet_heads`, whose project has quiet hours at `now`.
    pub fn scan_user_notice_decision_wait(
        &self,
        now: i64,
        delay_ms: i64,
        quiet_heads: &HashSet<String>,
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
                        .is_some_and(|head| !held_by_quiet_hours(&head, row.as_ref(), quiet_heads));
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
                let row = get_by_key_conn(&tx, "system", "system", &key)?;
                let open = row.as_ref().is_some_and(|row| row.resolved_at.is_none());
                let head = decision_head(&tx, &id, cutoff, if open { None } else { raise_after })?
                    .filter(|head| !held_by_quiet_hours(head, row.as_ref(), quiet_heads));
                let raised = match &head {
                    Some(head) => {
                        let question: Option<String> = tx.query_row(
                            "SELECT COALESCE(NULLIF(trim(form_title),''), question)
                             FROM ask_requests WHERE request_id=?1",
                            [&id],
                            |r| r.get(0),
                        )?;
                        let notice = FonsoWaitsForAnswer {
                            fonso: fonso(&tx, head)?,
                            waited: nonnegative(delay_ms),
                            question: clip(question.as_deref().unwrap_or(""), 300),
                        };
                        reconcile_conn(&tx, &key, Some(head), true, &notice.content(), now)?
                    }
                    None => {
                        close_condition(&tx, &key, now)?;
                        None
                    }
                };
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
