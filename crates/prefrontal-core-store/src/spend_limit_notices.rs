use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use serde_json::json;

use crate::inbox::{
    insert_core_notice_tx, CoreNotice, CoreNoticeOutcome, InboxTarget, HEAD_ROLE_SQL,
};
use crate::user_notice::{own::OwnNotice, system};
use crate::{AlfonsoCoreStore, CoreStoreError};
use cortexkit_role_agent_inbox::post::Attention;

pub const INBOX_FAMILY: &str = "spend_limit_reached";

const RESOLVED_AT_RESET: &str = "The limit has reset, so paid work can run again.";
const RESOLVED_BY_NEWER_CROSSING: &str = "A newer notice about this limit replaces this one.";

pub struct SpendLimitDelivery<'a> {
    pub owner: &'a str,
    pub after: Option<&'a str>,
    pub cursor: &'a str,
    pub delivery_key: &'a str,
    pub agent_id: Option<&'a str>,
    pub head_text: &'a str,
    pub person: Option<SpendLimitPersonNotice<'a>>,
    pub now: i64,
}

/// The person's notice about a refused crossing, and what closes it. Retention
/// deletes a system notice only after it is resolved, so every notice needs an end.
pub struct SpendLimitPersonNotice<'a> {
    pub notice: &'a dyn OwnNotice,
    /// Names one limit (scope, id and period). A newer crossing of the same
    /// limit resolves this owner's earlier notices about it.
    pub limit_key: &'a str,
    /// When the limit's period resets. The minute notice pass resolves the notice then.
    pub resets_at_ms: i64,
}

/// Resolve the tracked notices `filter` selects and stop tracking them.
fn resolve_tracked(
    conn: &Connection,
    filter: &str,
    params: impl rusqlite::Params,
    resolution: &str,
    now: i64,
) -> rusqlite::Result<usize> {
    let keys = conn
        .prepare(&format!(
            "SELECT notice_key FROM spend_limit_notice WHERE {filter}"
        ))?
        .query_map(params, |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for key in &keys {
        system::resolve_system_notice(conn, key, resolution, now)?;
        conn.execute("DELETE FROM spend_limit_notice WHERE notice_key=?1", [key])?;
    }
    Ok(keys.len())
}

fn cursor(conn: &Connection, owner: &str) -> rusqlite::Result<Option<String>> {
    conn.query_row(
        "SELECT cursor FROM spend_limit_notice_cursor WHERE owner_module_id=?1",
        [owner],
        |row| row.get(0),
    )
    .optional()
}

pub(crate) fn is_local_head(conn: &Connection, agent: &str) -> rusqlite::Result<bool> {
    let head: bool = conn.query_row(
        &format!("SELECT EXISTS(SELECT 1 FROM agent WHERE agent_id=?1 AND terminal_reason IS NULL AND {HEAD_ROLE_SQL})"),
        [agent],
        |row| row.get(0),
    )?;
    Ok(head
        && crate::residence_session::board_resides_locally(conn, agent)?
        && !crate::entorhinal_residence::not_held_here(conn, agent)?)
}

impl AlfonsoCoreStore {
    pub fn spend_limit_cursor(&self, owner: &str) -> Result<Option<String>, CoreStoreError> {
        self.with_read(|conn| cursor(conn, owner))
    }

    /// Start over, because the owner no longer knows this cursor.
    pub fn forget_spend_limit_cursor(
        &self,
        owner: &str,
        cursor: &str,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            conn.execute(
                "DELETE FROM spend_limit_notice_cursor WHERE owner_module_id=?1 AND cursor=?2",
                [owner, cursor],
            )
        })
        .map(|_| ())
    }

    /// Advance past rows that need no notice, provided the checkpoint has not moved.
    pub fn checkpoint_spend_limit_cursor(
        &self,
        owner: &str,
        after: Option<&str>,
        next: &str,
    ) -> Result<(), CoreStoreError> {
        self.with_spend_limit_checkpoint(owner, after, next, |_| Ok(Ok(None)))
            .map(|_| ())
    }

    fn with_spend_limit_checkpoint(
        &self,
        owner: &str,
        after: Option<&str>,
        next: &str,
        write_notices: impl FnOnce(
            &Transaction<'_>,
        ) -> rusqlite::Result<Result<Option<i64>, CoreStoreError>>,
    ) -> Result<Option<i64>, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            let current = cursor(&tx, owner)?;
            if current.as_deref() == Some(next) {
                return Ok(Ok(None));
            }
            if current.as_deref() != after {
                return Ok(Err(CoreStoreError::new(
                    "spend-limit feed checkpoint changed".into(),
                )));
            }
            let push = write_notices(&tx)?;
            if push.is_ok() {
                tx.execute(
                    "INSERT INTO spend_limit_notice_cursor(owner_module_id,cursor) VALUES (?1,?2)
                     ON CONFLICT(owner_module_id) DO UPDATE SET cursor=excluded.cursor",
                    params![owner, next],
                )?;
                tx.commit()?;
            }
            Ok(push)
        })?
    }

    /// Keep a row's notices and checkpoint in one commit. A restart either sees
    /// both deliveries or reads the row again from the previous checkpoint.
    pub fn record_spend_limit_delivery(
        &self,
        row: SpendLimitDelivery<'_>,
    ) -> Result<Option<i64>, CoreStoreError> {
        self.with_spend_limit_checkpoint(row.owner, row.after, row.cursor, |tx| {
            if let Some(agent) = row.agent_id {
                if is_local_head(tx, agent)? {
                    let notice = CoreNotice {
                        family: INBOX_FAMILY,
                        idempotency_key: row.delivery_key.into(),
                        text: row.head_text.into(),
                        read_more: "inbox(action: \"read\")".into(),
                        source: json!({"budget_owner":row.owner,"cursor":row.cursor}),
                        template: None,
                        slots: Default::default(),
                        replace_key: None,
                        attention: Attention::Wake,
                    };
                    if let CoreNoticeOutcome::Refused { code } = insert_core_notice_tx(
                        tx,
                        &InboxTarget::Head(agent.into()),
                        &notice,
                        row.now,
                    )? {
                        return Ok(Err(CoreStoreError::new(format!(
                            "spend-limit inbox notice refused: {code}"
                        ))));
                    }
                }
            }
            let push = if let Some(person) = row.person {
                let key = system::SystemNoticePrefix::SpendLimit.key(row.delivery_key);
                resolve_tracked(
                    tx,
                    "owner_module_id=?1 AND limit_key=?2 AND notice_key<>?3",
                    params![row.owner, person.limit_key, key],
                    RESOLVED_BY_NEWER_CROSSING,
                    row.now,
                )?;
                let id = system::reconcile_conn(
                    tx,
                    &key,
                    row.agent_id,
                    true,
                    &person.notice.content(),
                    row.now,
                )?;
                tx.execute(
                    "INSERT INTO spend_limit_notice(notice_key,owner_module_id,limit_key,resets_at_ms)
                     VALUES (?1,?2,?3,?4) ON CONFLICT(notice_key) DO NOTHING",
                    params![key, row.owner, person.limit_key, person.resets_at_ms],
                )?;
                id
            } else {
                None
            };
            Ok(Ok(push))
        })
    }

    /// Resolve the person's spend-limit notices whose limit period has reset.
    /// Finding nothing due reads without taking the writer.
    pub fn resolve_reset_spend_limit_notices(&self, now: i64) -> Result<usize, CoreStoreError> {
        let due = self.with_read(|conn| {
            conn.prepare_cached(
                "SELECT EXISTS(SELECT 1 FROM spend_limit_notice WHERE resets_at_ms<=?1)",
            )?
            .query_row([now], |row| row.get::<_, bool>(0))
        })?;
        if !due {
            return Ok(0);
        }
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            let resolved = resolve_tracked(&tx, "resets_at_ms<=?1", [now], RESOLVED_AT_RESET, now)?;
            tx.commit()?;
            Ok(resolved)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::user_notice::UserNotice;

    const DAY: i64 = 86_400_000;
    const NOW: i64 = 1_800_000_000_000;
    const DAILY: &str = r#"["overall",null,"day"]"#;
    const MONTHLY: &str = r#"["overall",null,"month"]"#;

    fn store(label: &str) -> (crate::ScratchDir, AlfonsoCoreStore) {
        let scratch = crate::ScratchDir::new(label);
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            label,
            scratch.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        (scratch, store)
    }

    /// Record one refused crossing as the next row of `owner`'s feed and
    /// return the person's notice.
    fn cross(
        store: &AlfonsoCoreStore,
        owner: &str,
        cursor: &str,
        limit_key: &str,
        resets_at_ms: i64,
        now: i64,
    ) -> i64 {
        let after = store.spend_limit_cursor(owner).unwrap();
        let delivery_key = format!("{owner}:{cursor}");
        use crate::user_notice::own::{
            LimitCovers, LimitPeriod, Money, SpendLimitFacts, SpendLimitUsedUp,
        };
        let amount = Money::dollars(5_000_000_000);
        let notice = SpendLimitUsedUp(SpendLimitFacts {
            limit: amount,
            used: amount,
            resets: resets_at_ms as u64,
            now,
            period: LimitPeriod::Day,
            covers: LimitCovers::Everything,
        });
        store
            .record_spend_limit_delivery(SpendLimitDelivery {
                owner,
                after: after.as_deref(),
                cursor,
                delivery_key: &delivery_key,
                agent_id: None,
                head_text: "unused without a head",
                person: Some(SpendLimitPersonNotice {
                    notice: &notice,
                    limit_key,
                    resets_at_ms,
                }),
                now,
            })
            .unwrap()
            .expect("the person's notice is recorded")
    }

    fn notice(store: &AlfonsoCoreStore, id: i64) -> UserNotice {
        store.get_user_notice(id).unwrap().unwrap()
    }

    #[test]
    fn spend_limit_notice_is_resolved_at_its_reset_and_then_removed() {
        let (_scratch, store) = store("spend-limit-notice-reset");
        let reset = NOW + DAY;
        let daily = cross(&store, "budget", "c1", DAILY, reset, NOW);
        let monthly = cross(&store, "budget", "c2", MONTHLY, NOW + 30 * DAY, NOW);
        assert_eq!(
            store.resolve_reset_spend_limit_notices(reset - 1).unwrap(),
            0
        );
        assert_eq!(notice(&store, daily).resolved_at, None);

        assert_eq!(store.resolve_reset_spend_limit_notices(reset).unwrap(), 1);
        let resolved = notice(&store, daily);
        assert_eq!(resolved.resolved_at, Some(reset));
        assert_eq!(resolved.resolution.as_deref(), Some(RESOLVED_AT_RESET));
        // The monthly limit's period is still running, so its crossing stays open.
        assert_eq!(notice(&store, monthly).resolved_at, None);
        assert_eq!(store.resolve_reset_spend_limit_notices(reset).unwrap(), 0);

        store.expire_user_notices(reset + 7 * DAY).unwrap();
        store.delete_expired_user_notices(reset + 37 * DAY).unwrap();
        assert!(store.get_user_notice(daily).unwrap().is_none());
        let current = notice(&store, monthly);
        assert_eq!((current.resolved_at, current.expired_at), (None, None));
    }

    #[test]
    fn newer_crossing_of_the_same_limit_resolves_the_owners_earlier_notice() {
        let (_scratch, store) = store("spend-limit-notice-replaced");
        let reset = NOW + DAY;
        let first = cross(&store, "budget", "c1", DAILY, reset, NOW);
        let project = r#"["project","project-a","day"]"#;
        let other_limit = cross(&store, "budget", "c2", project, reset, NOW + 1);
        let other_owner = cross(&store, "other-budget", "c1", DAILY, reset, NOW + 1);
        let second = cross(&store, "budget", "c3", DAILY, reset, NOW + 2);

        let replaced = notice(&store, first);
        assert_eq!(replaced.resolved_at, Some(NOW + 2));
        assert_eq!(
            replaced.resolution.as_deref(),
            Some(RESOLVED_BY_NEWER_CROSSING)
        );
        for open in [other_limit, other_owner, second] {
            assert_eq!(notice(&store, open).resolved_at, None, "notice {open}");
        }
        // The replaced notice is no longer tracked; the reset closes the other three.
        assert_eq!(store.resolve_reset_spend_limit_notices(reset).unwrap(), 3);
        assert_eq!(notice(&store, first).resolved_at, Some(NOW + 2));
    }
}
