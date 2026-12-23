use super::*;
use crate::inbox::REFUSAL_RETRY_MS;

const REFUSAL_NOTICE_DELAY_MS: i64 = 5 * 60_000;

pub(crate) fn backoff_ms(count: i64) -> i64 {
    (REFUSAL_RETRY_MS << count.saturating_sub(1).clamp(0, 9)).min(30 * 60_000)
}

pub(crate) fn creating_refused(
    conn: &Connection,
    agent: &str,
    plan_identity: &str,
    reason: &str,
    now: i64,
    content: &UserNoticeContent,
) -> rusqlite::Result<()> {
    let already_reported: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM runner_head_delivery_refusals
           WHERE agent_id=?1 AND creating_plan_identity=?2)",
        params![agent, plan_identity],
        |row| row.get(0),
    )?;
    conn.execute(
        "INSERT INTO runner_head_delivery_refusals(agent_id,consecutive_refusals,first_refused_at_ms,retry_at_ms,creating_plan_identity)
         VALUES (?1,1,?2,?3,?4) ON CONFLICT(agent_id) DO UPDATE SET
         retry_at_ms=excluded.retry_at_ms,creating_plan_identity=excluded.creating_plan_identity",
        params![agent, now, now.saturating_add(60 * 60_000), plan_identity],
    )?;
    if !already_reported {
        let name = agent_name(conn, agent)?;
        let content = fill(content, &[("name", &name), ("reason", &clip(reason, 300))]);
        let key = SystemNoticePrefix::HeadDeliveryRefusals.key(agent);
        // Replace any short-backoff notice with the first creating-send alert.
        reconcile_conn(conn, &key, Some(agent), false, &content, now)?;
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
    message: &str,
    scope: RefusalScope,
    now: i64,
    content: &UserNoticeContent,
) -> rusqlite::Result<i64> {
    let owner_hold = matches!(scope, RefusalScope::OwnerHold);
    let agent_wide = !matches!(scope, RefusalScope::Item);
    let (count, first, agent_count, creating): (i64, i64, i64, bool) = conn.query_row(
        "INSERT INTO runner_head_delivery_refusals(agent_id,consecutive_refusals,first_refused_at_ms,agent_refusals)
         VALUES (?1,1,?2,?3) ON CONFLICT(agent_id) DO UPDATE SET
         consecutive_refusals=consecutive_refusals+1,agent_refusals=agent_refusals+?3
          RETURNING consecutive_refusals,first_refused_at_ms,agent_refusals,creating_plan_identity IS NOT NULL",
        params![agent, now, i64::from(agent_wide)],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
    )?;
    let retry_at = now.saturating_add(backoff_ms(agent_count));
    if owner_hold {
        // The host-refusal flag clears when the head starts or its plan refreshes.
        conn.execute(
            "UPDATE runner_head_delivery_refusals SET host_refused=1,retry_at_ms=NULL WHERE agent_id=?1",
            [agent],
        )?;
    } else if agent_wide {
        conn.execute(
            "UPDATE runner_head_delivery_refusals SET retry_at_ms=?2 WHERE agent_id=?1",
            params![agent, retry_at],
        )?;
    }
    // A terminal host refusal may never be retried, so report it immediately.
    if !owner_hold
        && (creating
            || (code != "host_refused" && now.saturating_sub(first) < REFUSAL_NOTICE_DELAY_MS))
    {
        return Ok(retry_at);
    }
    let waiting: i64 = conn.query_row(
        "SELECT COUNT(*) FROM inbox_item WHERE target_kind='head' AND target_id=?1
         AND state IN ('pending','in_flight','unconfirmed')",
        [agent],
        |row| row.get(0),
    )?;
    let name = agent_name(conn, agent)?;
    let content = fill(
        content,
        &[
            ("name", &name),
            ("code", code),
            ("message", &clip(message, 300)),
            ("waiting", &waiting.to_string()),
            ("first_refused_at", &first.to_string()),
            ("count", &count.to_string()),
        ],
    );
    let key = SystemNoticePrefix::HeadDeliveryRefusals.key(agent);
    if let Some(mut row) =
        get_by_key_conn(conn, "system", "system", &key)?.filter(|row| row.resolved_at.is_none())
    {
        // Like failed-turn notices, updates preserve dismissal and push state.
        row.title = content.title;
        row.body = content.body;
        row.updated_at = now;
        row.update_count += 1;
        save_conn(conn, &row)?;
    } else {
        reconcile_conn(conn, &key, Some(agent), true, &content, now)?;
    }
    Ok(retry_at)
}

pub(crate) fn landed(conn: &Connection, agent: &str, now: i64) -> rusqlite::Result<()> {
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

pub(crate) fn account_refused(
    conn: &Connection,
    agent: &str,
    (code, nested): (&str, Option<&str>),
    (epoch, binding, model): (i64, &str, &str),
    retry_at: i64,
    now: i64,
    content: &UserNoticeContent,
) -> rusqlite::Result<()> {
    let new_episode: bool = conn.query_row(
        "SELECT NOT EXISTS(SELECT 1 FROM runner_head_delivery_refusals WHERE agent_id=?1 AND account_epoch IS NOT NULL)",
        [agent], |r| r.get(0),
    )?;
    conn.execute(
        "INSERT INTO runner_head_delivery_refusals(agent_id,consecutive_refusals,first_refused_at_ms,
             account_epoch,account_model_json,account_retry_at_ms,account_prior_run,account_binding_json)
         VALUES (?1,1,?2,?3,?4,?5,(SELECT json_extract(observation_json,'$.latest_started_run')
             FROM runner_head_observation WHERE agent_id=?1),?6) ON CONFLICT(agent_id) DO UPDATE SET
             account_epoch=excluded.account_epoch,account_model_json=excluded.account_model_json,
             account_retry_at_ms=excluded.account_retry_at_ms,
             account_prior_run=excluded.account_prior_run,account_binding_json=excluded.account_binding_json",
        params![agent, now, epoch, model, retry_at, binding],
    )?;
    if new_episode {
        let key = SystemNoticePrefix::HeadDeliveryRefusals.key(agent);
        let name = agent_name(conn, agent)?;
        let content = fill(
            content,
            &[
                ("name", &name),
                ("code", code),
                ("reason", nested.unwrap_or(code)),
            ],
        );
        reconcile_conn(conn, &key, Some(agent), false, &content, now)?;
        reconcile_conn(
            conn,
            &format!("{key}:recovered"),
            Some(agent),
            false,
            &content,
            now,
        )?;
        reconcile_conn(conn, &key, Some(agent), true, &content, now)?;
    }
    Ok(())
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
        let name = agent_name(conn, agent)?;
        let content = fill(
            &UserNoticeContent {
                severity: "info".into(),
                key: None,
                title: "{name} runs again, and its waiting messages are going out".into(),
                body: None,
                attachments: None,
            },
            &[("name", &name)],
        );
        reconcile_conn(conn, &key, Some(agent), false, &content, now)?;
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
