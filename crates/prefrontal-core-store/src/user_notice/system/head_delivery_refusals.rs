use super::*;
use crate::inbox::{sign_in_refusal, FOLDER_NOT_APPROVED, REFUSAL_RETRY_MS, SPEND_LIMIT_DECLINED};

/// How long an agent's messages have to be refused before the person hears of
/// it. A restarting runner refuses them for less, and most of the other causes
/// end by themselves as well.
const REFUSAL_NOTICE_DELAY_MS: i64 = 5 * 60_000;

/// The key of the notice that `agent`'s messages are refused.
pub(crate) fn head_delivery_refusals_key(agent: &str) -> String {
    SystemNoticePrefix::HeadDeliveryRefusals.key(agent)
}

fn spending_key(agent: &str) -> String {
    format!("{}:spending", head_delivery_refusals_key(agent))
}

pub(crate) fn spending_refused(conn: &Connection, agent: &str, now: i64) -> rusqlite::Result<()> {
    let key = spending_key(agent);
    if get_by_key_conn(conn, "system", "system", &key)?.is_some_and(|row| row.resolved_at.is_none())
    {
        return Ok(());
    }
    let content = FonsoNeedsSpendingCheck(fonso(conn, agent)?).content();
    reconcile_conn(conn, &key, Some(agent), true, &content, now)?;
    Ok(())
}

fn notice_is_due(first_refused_at: i64, now: i64) -> bool {
    now.saturating_sub(first_refused_at) >= REFUSAL_NOTICE_DELAY_MS
}

/// A final host refusal, missing sign-in or withdrawn approval needs the person,
/// so report it immediately instead of waiting for retries.
fn ends_by_itself(code: &str) -> bool {
    !matches!(code, "host_refused" | FOLDER_NOT_APPROVED) && !sign_in_refusal(code)
}

/// Agents (`?1`: refused since then) whose messages are held without an open
/// notice, with the last refusal of one of them. An accepted message doesn't
/// end an account wait, but the wait only matters while a refused one is left.
/// A hold for a module sends its own notice. `?2` is the notice key's prefix.
const DUE_HOLDS: &str = "SELECT r.agent_id,r.host_refused,r.creating_plan_identity IS NOT NULL,
        r.notice_error,r.notice_account_codes
    FROM runner_head_delivery_refusals r
    JOIN inbox_target_refusal t ON t.item_id=(
        SELECT i.item_id FROM inbox_item i JOIN inbox_target_refusal l ON l.item_id=i.item_id
        WHERE i.target_kind='head' AND i.target_id=r.agent_id
          AND l.code IS NOT 'outcome_unknown'
          AND (i.state='pending' OR r.host_refused=1 OR r.creating_plan_identity IS NOT NULL)
        ORDER BY l.created_at_ms DESC,i.insert_seq DESC LIMIT 1)
    WHERE r.first_refused_at_ms<=?1 AND r.module_hold IS NULL
      AND (r.host_refused=1 OR r.creating_plan_identity IS NOT NULL OR
           (r.account_epoch IS NOT NULL AND json_extract(r.notice_account_codes,'$[0]') IS NOT ?3))
      AND NOT EXISTS(SELECT 1 FROM user_notice n WHERE n.sender_kind='system'
        AND n.sender_id='system' AND n.key=?2||r.agent_id AND n.resolved_at IS NULL)";

struct DueHold {
    agent: String,
    owner_hold: bool,
    creating: bool,
    outside: Option<String>,
    account_codes: Option<String>,
}

fn due_holds(conn: &Connection, now: i64) -> rusqlite::Result<Vec<DueHold>> {
    let prefix = SystemNoticePrefix::HeadDeliveryRefusals.key("");
    let refused_by = now.saturating_sub(REFUSAL_NOTICE_DELAY_MS);
    let mut query = conn.prepare_cached(DUE_HOLDS)?;
    let rows = query.query_map(params![refused_by, prefix, SPEND_LIMIT_DECLINED], |row| {
        Ok(DueHold {
            agent: row.get(0)?,
            owner_hold: row.get(1)?,
            creating: row.get(2)?,
            outside: row.get(3)?,
            account_codes: row.get(4)?,
        })
    })?;
    rows.collect()
}

impl AlfonsoCoreStore {
    /// Tell the person about the agents whose messages are still held five
    /// minutes after the first refusal, although nothing is sent meanwhile.
    pub fn scan_user_notice_delivery_refusals(&self, now: i64) -> Result<(), CoreStoreError> {
        if self.with_read(|conn| due_holds(conn, now))?.is_empty() {
            return Ok(());
        }
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            for hold in due_holds(&tx, now)? {
                let agent = &hold.agent;
                let outside = hold.outside.as_deref();
                let content = if hold.owner_hold {
                    refusal_content(&tx, agent, "", outside, true, None)?
                } else if hold.creating {
                    creating_content(&tx, agent, outside, None)?
                } else {
                    FonsoWithoutAccount(fonso(&tx, agent)?).content()
                };
                let key = SystemNoticePrefix::HeadDeliveryRefusals.key(agent);
                let raised = reconcile_conn(&tx, &key, Some(agent), true, &content, now)?;
                if raised.is_some() && !hold.owner_hold && !hold.creating {
                    if let Some(codes) = hold
                        .account_codes
                        .as_deref()
                        .and_then(|json| serde_json::from_str(json).ok())
                    {
                        log_account_notice(agent, codes);
                    }
                }
            }
            tx.commit()
        })
    }
}

fn creating_content(
    conn: &Connection,
    agent: &str,
    outside: Option<&str>,
    provider: Option<Thing>,
) -> rusqlite::Result<UserNoticeContent> {
    let fonso = fonso(conn, agent)?;
    Ok(match provider {
        Some(provider) => FonsoNeedsSignIn { fonso, provider }.content(),
        None => FonsoChatNotStarted { fonso, outside }.content(),
    })
}

fn refusal_content(
    conn: &Connection,
    agent: &str,
    code: &str,
    outside: Option<&str>,
    owner_hold: bool,
    provider: Option<Thing>,
) -> rusqlite::Result<UserNoticeContent> {
    let waiting: i64 = conn.query_row(
        "SELECT COUNT(*) FROM inbox_item WHERE target_kind='head' AND target_id=?1
         AND state IN ('pending','in_flight','unconfirmed')",
        [agent],
        |row| row.get(0),
    )?;
    let waiting = nonnegative(waiting);
    let fonso = fonso(conn, agent)?;
    Ok(if let Some(provider) = provider {
        FonsoNeedsSignIn { fonso, provider }.content()
    } else if code == FOLDER_NOT_APPROVED {
        FonsoFolderNotApproved { fonso, waiting }.content()
    } else if owner_hold {
        FonsoMessagesOnHold {
            fonso,
            waiting,
            outside,
        }
        .content()
    } else if code == "host_refused" {
        FonsoChatRefusesMessages {
            fonso,
            waiting,
            outside,
        }
        .content()
    } else {
        FonsoGetsNoMessages {
            fonso,
            waiting,
            outside,
        }
        .content()
    })
}

pub(crate) fn backoff_ms(count: i64) -> i64 {
    (REFUSAL_RETRY_MS << count.saturating_sub(1).clamp(0, 9)).min(30 * 60_000)
}

pub(crate) fn creating_refused(
    conn: &Connection,
    agent: &str,
    plan_identity: &str,
    code: &str,
    now: i64,
    outside: Option<&str>,
    provider: Option<Thing>,
) -> rusqlite::Result<()> {
    let already_refused: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM runner_head_delivery_refusals
           WHERE agent_id=?1 AND creating_plan_identity=?2)",
        params![agent, plan_identity],
        |row| row.get(0),
    )?;
    let first: i64 = conn.query_row(
        "INSERT INTO runner_head_delivery_refusals(agent_id,consecutive_refusals,first_refused_at_ms,retry_at_ms,creating_plan_identity,notice_error)
         VALUES (?1,1,?2,?3,?4,?5) ON CONFLICT(agent_id) DO UPDATE SET
         retry_at_ms=excluded.retry_at_ms,creating_plan_identity=excluded.creating_plan_identity,notice_error=excluded.notice_error
         RETURNING first_refused_at_ms",
        params![agent, now, now.saturating_add(60 * 60_000), plan_identity, outside.map(|s| clip(s, 300))],
        |row| row.get(0),
    )?;
    let key = SystemNoticePrefix::HeadDeliveryRefusals.key(agent);
    if !already_refused {
        // Replace any short-backoff notice with the first creating-send alert.
        close_condition(conn, &key, now)?;
    }
    if !ends_by_itself(code) || notice_is_due(first, now) {
        let content = creating_content(conn, agent, outside, provider)?;
        reconcile_conn(conn, &key, Some(agent), true, &content, now)?;
    }
    Ok(())
}

pub(crate) enum RefusalScope {
    Item,
    Agent,
    OwnerHold,
}

pub(crate) fn refused(
    conn: &Connection,
    agent: &str,
    code: &str,
    outside: Option<&str>,
    scope: RefusalScope,
    now: i64,
    provider: Option<Thing>,
) -> rusqlite::Result<i64> {
    let owner_hold = matches!(scope, RefusalScope::OwnerHold);
    let agent_wide = !matches!(scope, RefusalScope::Item);
    let (first, agent_count, creating): (i64, i64, bool) = conn.query_row(
        "INSERT INTO runner_head_delivery_refusals(agent_id,consecutive_refusals,first_refused_at_ms,agent_refusals)
         VALUES (?1,1,?2,?3) ON CONFLICT(agent_id) DO UPDATE SET
         consecutive_refusals=consecutive_refusals+1,agent_refusals=agent_refusals+?3
          RETURNING first_refused_at_ms,agent_refusals,creating_plan_identity IS NOT NULL",
        params![agent, now, i64::from(agent_wide)],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    )?;
    let retry_at = now.saturating_add(backoff_ms(agent_count));
    if owner_hold {
        // The host-refusal flag clears when the head starts or its plan refreshes.
        conn.execute(
            "UPDATE runner_head_delivery_refusals SET host_refused=1,retry_at_ms=NULL,notice_error=?2 WHERE agent_id=?1",
            params![agent, outside.map(|s| clip(s, 300))],
        )?;
    } else if agent_wide {
        conn.execute(
            "UPDATE runner_head_delivery_refusals SET retry_at_ms=?2 WHERE agent_id=?1",
            params![agent, retry_at],
        )?;
    }
    if (creating && !owner_hold && code != FOLDER_NOT_APPROVED)
        || (ends_by_itself(code) && !notice_is_due(first, now))
    {
        return Ok(retry_at);
    }
    let content = refusal_content(conn, agent, code, outside, owner_hold, provider)?;
    let key = SystemNoticePrefix::HeadDeliveryRefusals.key(agent);
    if let Some(mut row) =
        get_by_key_conn(conn, "system", "system", &key)?.filter(|row| row.resolved_at.is_none())
    {
        // Like failed-turn notices, updates preserve dismissal and push state.
        row.title = content.title;
        row.body = content.body;
        row.words_json = content.words_json;
        row.updated_at = now;
        row.update_count += 1;
        save_conn(conn, &row)?;
    } else {
        reconcile_conn(conn, &key, Some(agent), true, &content, now)?;
    }
    Ok(retry_at)
}

pub(crate) fn landed(conn: &Connection, agent: &str, now: i64) -> rusqlite::Result<()> {
    let key = spending_key(agent);
    if let Some(mut row) =
        get_by_key_conn(conn, "system", "system", &key)?.filter(|r| r.resolved_at.is_none())
    {
        row.resolved_at = Some(now);
        if row.state != "dismissed" {
            row.state = "resolved".into();
        }
        save_conn(conn, &row)?;
    }
    if conn.query_row("SELECT EXISTS(SELECT 1 FROM runner_head_delivery_refusals WHERE agent_id=?1 AND (host_refused=1 OR account_epoch IS NOT NULL))", [agent], |row| row.get::<_, bool>(0))? {
        return Ok(());
    }
    // A landed message ends the agent's streak, not another item's backoff.
    conn.execute(
        "DELETE FROM runner_head_delivery_refusals WHERE agent_id=?1",
        [agent],
    )?;
    let key = SystemNoticePrefix::HeadDeliveryRefusals.key(agent);
    if let Some(mut row) =
        get_by_key_conn(conn, "system", "system", &key)?.filter(|row| row.resolved_at.is_none())
    {
        row.resolved_at = Some(now);
        if row.state != "dismissed" {
            row.state = "resolved".into();
        }
        save_conn(conn, &row)?;
    }
    Ok(())
}

/// The longest pause between two tries while no account can take a message. A change that Routing
/// reports, or another model for the Fonso, ends the pause at once.
const ACCOUNT_REFUSAL_PAUSE_MS: i64 = 5 * 60_000;

/// When to try again after an account refusal. Routing has no proof of a block for an API key, so
/// its check lets every due try through, and only this time spaces the tries. The pause grows with
/// the time since the first refusal; `named` is the time that the refusal itself allows.
fn next_account_try(first: i64, named: i64, now: i64) -> i64 {
    let pause = now
        .saturating_sub(first)
        .div_euclid(2)
        .clamp(0, ACCOUNT_REFUSAL_PAUSE_MS);
    named.max(now.saturating_add(pause))
}

pub(crate) fn account_refused(
    conn: &Connection,
    agent: &str,
    codes: (&str, Option<&str>),
    (epoch, binding, model): (i64, &str, &str),
    retry_at: i64,
    now: i64,
) -> rusqlite::Result<()> {
    let new_episode: bool = conn.query_row(
        "SELECT NOT EXISTS(SELECT 1 FROM runner_head_delivery_refusals WHERE agent_id=?1 AND account_epoch IS NOT NULL)",
        [agent], |r| r.get(0),
    )?;
    let first: i64 = conn.query_row(
        "INSERT INTO runner_head_delivery_refusals(agent_id,consecutive_refusals,first_refused_at_ms,
             account_epoch,account_model_json,account_retry_at_ms,account_prior_run,account_binding_json,notice_account_codes)
         VALUES (?1,1,?2,?3,?4,?5,(SELECT json_extract(observation_json,'$.latest_started_run')
              FROM runner_head_observation WHERE agent_id=?1),?6,?7) ON CONFLICT(agent_id) DO UPDATE SET
             account_epoch=excluded.account_epoch,account_model_json=excluded.account_model_json,
             account_retry_at_ms=excluded.account_retry_at_ms,
              account_prior_run=excluded.account_prior_run,account_binding_json=excluded.account_binding_json,
              notice_account_codes=excluded.notice_account_codes
         RETURNING first_refused_at_ms",
        params![agent, now, epoch, model, retry_at, binding, serde_json::to_string(&codes).expect("error codes serialize")],
        |row| row.get(0),
    )?;
    if codes.0 == SPEND_LIMIT_DECLINED {
        // The person already answered the spending card. Keep its exact deadline
        // without scheduling either an account recheck or a notice about it.
        return Ok(());
    }
    conn.execute(
        "UPDATE runner_head_delivery_refusals SET account_retry_at_ms=?2 WHERE agent_id=?1",
        params![agent, next_account_try(first, retry_at, now)],
    )?;
    let key = SystemNoticePrefix::HeadDeliveryRefusals.key(agent);
    if new_episode {
        close_condition(conn, &key, now)?;
        close_condition(conn, &format!("{key}:recovered"), now)?;
    }
    if notice_is_due(first, now) {
        let content = FonsoWithoutAccount(fonso(conn, agent)?).content();
        if reconcile_conn(conn, &key, Some(agent), true, &content, now)?.is_some() {
            log_account_notice(agent, codes);
        }
    }
    Ok(())
}

/// The chat works in another folder now, and its runner may have refused the old one.
/// A hold for a module that the person hasn't allowed stays.
pub(crate) fn folder_changed(conn: &Connection, agent: &str, now: i64) -> rusqlite::Result<()> {
    let released = conn.execute(
        "DELETE FROM runner_head_delivery_refusals
         WHERE agent_id=?1 AND host_refused=1 AND module_hold IS NULL",
        [agent],
    )?;
    if released != 0 {
        close_condition(
            conn,
            &SystemNoticePrefix::HeadDeliveryRefusals.key(agent),
            now,
        )?;
    }
    Ok(())
}

fn log_account_notice(agent: &str, (code, nested): (&str, Option<&str>)) {
    tracing::info!(
        agent_id = %agent,
        code = %code,
        nested_code = %nested.unwrap_or_default(),
        "filed a notice for a Fonso waiting for an account"
    );
}

pub(super) fn account_recovered(
    conn: &Connection,
    agent: &str,
    run: &str,
    now: i64,
) -> rusqlite::Result<()> {
    let changed = conn.execute(
        "UPDATE runner_head_delivery_refusals SET account_epoch=NULL, account_model_json=NULL,
           account_retry_at_ms=NULL, account_prior_run=NULL, account_binding_json=NULL
         WHERE agent_id=?1 AND account_epoch IS NOT NULL
         AND account_prior_run IS NOT ?2
         AND EXISTS (SELECT 1 FROM runner_head_observation o WHERE o.agent_id=?1
            AND json_extract(o.observation_json,'$.latest_started_run')=?2)",
        params![agent, run],
    )?;
    if changed > 0 {
        conn.execute(
            "DELETE FROM runner_head_delivery_refusals WHERE agent_id=?1 AND host_refused=0
             AND agent_refusals=0 AND retry_at_ms IS NULL AND creating_plan_identity IS NULL",
            [agent],
        )?;
        let key = SystemNoticePrefix::HeadDeliveryRefusals.key(agent);
        // A wait that ended before its notice was due has nothing to take back.
        if get_by_key_conn(conn, "system", "system", &key)?
            .is_none_or(|row| row.resolved_at.is_some())
        {
            return Ok(());
        }
        let content = FonsoRunsAgain(fonso(conn, agent)?).content();
        close_condition(conn, &key, now)?;
        reconcile_conn(
            conn,
            &format!("{key}:recovered"),
            Some(agent),
            true,
            &content,
            now,
        )?;
    }
    Ok(())
}
