//! Read-only views the module's inbox scheduler uses to choose what to claim.
//! Nothing here changes a row: every state transition stays in the claim,
//! bytes-commit and receipt transactions.

use std::sync::Arc;

use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};

use super::{claim, load_item, target_parts, InboxItem, InboxTarget};
use crate::{AlfonsoCoreStore, CoreStoreError};

/// Whether non-activity delivery holds allow a head activity probe.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InboxProbeAdmission {
    Ready,
    NotReadyUntil(i64),
    NotReady,
}

const INBOX_PENDING_TARGETS_SQL: &str =
    "SELECT DISTINCT target_kind,target_id FROM inbox_item INDEXED BY inbox_item_pending_targets
     WHERE state='pending' ORDER BY target_kind,target_id";

const INBOX_PENDING_NEXT_STEP_HEADS_SQL: &str =
    "SELECT DISTINCT target_id FROM inbox_item INDEXED BY inbox_item_pending_next_step_heads
     WHERE state='pending' AND target_kind='head' AND runner_next_step=1 ORDER BY target_id";

fn pending_next_step_heads(c: &Connection) -> rusqlite::Result<Vec<String>> {
    let sql = crate::startup_indexes::PENDING_NEXT_STEP_HEADS
        .sql(c, INBOX_PENDING_NEXT_STEP_HEADS_SQL)?;
    c.prepare_cached(&sql)?
        .query_map([], |row| {
            #[cfg(any(test, feature = "test-support"))]
            super::read_metrics::record_row("pending_next_step_head");
            row.get(0)
        })?
        .collect()
}

fn pending_targets(c: &Connection) -> rusqlite::Result<Vec<InboxTarget>> {
    c.prepare_cached(INBOX_PENDING_TARGETS_SQL)?
        .query_map([], |r| Ok(parse_target(r.get(0)?, r.get(1)?)))?
        .collect()
}

#[cfg(test)]
mod pending_target_tests {
    use super::*;
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };

    #[test]
    fn pending_target_discovery_does_not_visit_retained_targets() {
        let mut c = Connection::open_in_memory().unwrap();
        c.execute_batch("CREATE TABLE inbox_item(target_kind TEXT,target_id TEXT,state TEXT);
            CREATE INDEX inbox_item_due ON inbox_item(target_kind,target_id,state);
            CREATE INDEX inbox_item_pending_targets ON inbox_item(target_kind,target_id) WHERE state='pending';
            WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<2000)
            INSERT INTO inbox_item SELECT 'head','old-'||i,'landed' FROM n;
            INSERT INTO inbox_item VALUES ('head','b','pending'),('head','a','pending'),('head','a','pending');").unwrap();
        let steps = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&steps);
        c.progress_handler(
            1,
            Some(move || {
                counter.fetch_add(1, Ordering::Relaxed);
                false
            }),
        )
        .unwrap();
        let targets = pending_targets(&c).unwrap();
        c.progress_handler(0, None::<fn() -> bool>).unwrap();
        assert_eq!(
            targets,
            vec![
                parse_target("head".into(), "a".into()),
                parse_target("head".into(), "b".into())
            ]
        );
        assert!(
            steps.load(Ordering::Relaxed) < 100,
            "discovery visited retained history: {} SQLite VM steps",
            steps.load(Ordering::Relaxed)
        );
    }

    #[test]
    fn pending_next_step_discovery_skips_ordinary_backlog() {
        let mut c = Connection::open_in_memory().unwrap();
        c.execute_batch("CREATE TABLE inbox_item(target_kind TEXT,target_id TEXT,state TEXT,runner_next_step INTEGER);
            CREATE INDEX inbox_item_pending_targets ON inbox_item(target_kind,target_id) WHERE state='pending';
            INSERT INTO inbox_item VALUES ('head','urgent','pending',1),('head','urgent','pending',1),
            ('head','old','landed',1),('worker','worker','pending',1),('head','plain','pending',0);").unwrap();
        // The listener must also work before the deferred index is built.
        assert_eq!(pending_next_step_heads(&c).unwrap(), ["urgent"]);
        c.execute_batch(include_str!(
            "../startup_indexes/829_inbox_pending_next_step_heads_index.sql"
        ))
        .unwrap();

        let count_steps = |c: &mut Connection| {
            let steps = Arc::new(AtomicUsize::new(0));
            let counter = steps.clone();
            c.progress_handler(
                1,
                Some(move || {
                    counter.fetch_add(1, Ordering::Relaxed);
                    false
                }),
            )
            .unwrap();
            let heads = pending_next_step_heads(c).unwrap();
            c.progress_handler(0, None::<fn() -> bool>).unwrap();
            assert_eq!(heads, ["urgent"]);
            steps.load(Ordering::Relaxed)
        };
        let before = count_steps(&mut c);
        c.execute_batch(
            "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<2000)
             INSERT INTO inbox_item SELECT 'head','ordinary-'||i,'pending',0 FROM n;",
        )
        .unwrap();
        let after = count_steps(&mut c);
        assert!(
            after <= before + 8,
            "ordinary pending rows grew discovery work: {before} to {after} steps"
        );
    }
}

#[cfg(test)]
mod pending_next_step_tests {
    use super::*;
    use crate::inbox::runner_delivery::wakes_next_step;

    #[test]
    fn next_step_wake_policy_selects_only_eligible_families_and_sources() {
        for (family, source, expected) in [
            ("ask_wake", "{}", true),
            ("parent_question_reminder", "{}", true),
            ("user_answer", "{}", true),
            ("user_clarification", "{}", true),
            ("review", "{}", true),
            ("user_message", "{}", true),
            ("peer_message", r#"{"urgency":"high"}"#, true),
            ("peer_message", r#"{"urgency":"low"}"#, false),
            ("peer_message", "{}", false),
            ("worker_notice", r#"{"delivered_severity":"urgent"}"#, true),
            (
                "worker_notice",
                r#"{"delivered_severity":"attention"}"#,
                false,
            ),
            ("room_post", r#"{"room_fold":{"urgent":true}}"#, true),
            ("room_post", r#"{"room_fold":{"urgent":1}}"#, false),
            (
                "room_post",
                r#"{"room_fold":{"urgent_user_mention_seq":3}}"#,
                true,
            ),
            (
                "room_post",
                r#"{"room_fold":{"urgent_user_mention_seq":0}}"#,
                false,
            ),
            (
                "room_post",
                r#"{"room_fold":{"urgent_user_mention_seq":3.0}}"#,
                false,
            ),
            (
                "room_post",
                r#"{"room_fold":{"urgent_user_mention_seq":9223372036854775808}}"#,
                false,
            ),
            ("room_post", "{}", false),
            ("unrelated", "{}", false),
        ] {
            assert_eq!(
                wakes_next_step(family, &serde_json::from_str(source).unwrap()),
                expected,
                "wake policy for {family} {source}"
            );
        }
    }

    #[test]
    fn pending_next_step_key_tracks_cleared_room_mentions() {
        let c = Connection::open_in_memory().unwrap();
        c.execute_batch("CREATE TABLE inbox_item(insert_seq INTEGER PRIMARY KEY,item_id TEXT,principal TEXT,delegated_source TEXT,
            target_kind TEXT,target_id TEXT,state TEXT,family TEXT,source_json TEXT,dnd_exempt INTEGER,
            runner_next_step INTEGER NOT NULL DEFAULT 0);
            CREATE INDEX inbox_item_due ON inbox_item(target_kind,target_id,state);
            CREATE INDEX inbox_item_pending_targets ON inbox_item(target_kind,target_id) WHERE state='pending';").unwrap();
        for (head, urgent) in [("mention-only", false), ("still-urgent", true)] {
            let source = serde_json::json!({"room_fold": {
                "room_id":"room", "urgent":urgent, "urgent_user_mention_seq":3
            }});
            // Both items wake a runner: one is urgent, the other mentions the user.
            c.execute("INSERT INTO inbox_item(item_id,principal,delegated_source,target_kind,target_id,state,family,source_json,dnd_exempt,runner_next_step)
                VALUES (?1,'core','room_post','head',?1,'pending','room_post',?2,1,1)",
                params![head, source.to_string()]).unwrap();
        }
        assert_eq!(
            pending_next_step_heads(&c).unwrap(),
            ["mention-only", "still-urgent"]
        );
        super::super::adopt_d::clear_read_urgent_user_mentions_conn(&c, "room", "mention-only", 2)
            .unwrap();
        assert_eq!(
            pending_next_step_heads(&c).unwrap(),
            ["mention-only", "still-urgent"]
        );
        for head in ["mention-only", "still-urgent"] {
            super::super::adopt_d::clear_read_urgent_user_mentions_conn(&c, "room", head, 3)
                .unwrap();
        }
        assert_eq!(pending_next_step_heads(&c).unwrap(), ["still-urgent"]);
    }
}

/// Match the server address recorded by a residence to the address reported by
/// its provider. Local bind and loopback names identify the same server.
pub fn same_opencode_server(residence: &str, provider: &str) -> bool {
    fn endpoint(url: &str) -> Option<(String, String, String)> {
        let (scheme, rest) = url.split_once("://")?;
        let authority = rest.split('/').next()?;
        let (host, port) = authority.rsplit_once(':')?;
        let host = host
            .trim_start_matches('[')
            .trim_end_matches(']')
            .to_ascii_lowercase();
        let host = match host.as_str() {
            "0.0.0.0" | "127.0.0.1" | "localhost" | "::1" | "::" => "loopback".to_owned(),
            _ => host,
        };
        Some((scheme.to_ascii_lowercase(), host, port.to_owned()))
    }
    match (endpoint(residence), endpoint(provider)) {
        (Some(residence), Some(provider)) => residence == provider,
        _ => residence == provider,
    }
}

pub(super) const LAST_LANDED_SQL: &str =
    "SELECT max(terminal_at_ms) FROM inbox_item INDEXED BY inbox_item_sender
     WHERE principal=?1 AND delegated_source=?2 AND target_kind=?3 AND target_id=?4
     AND state='landed'";

/// The persisted residence a claim is checked against: the head's
/// `agent.residence_epoch`, or the worker task's bound session scope epoch.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct InboxResidence {
    pub epoch: i64,
    pub harness: String,
    /// Carries the bound `session` for both target kinds.
    pub address: serde_json::Value,
}
prefrontal_core::held_bytes!(serialized: InboxResidence);

/// Up to `limit` unconfirmed items the target has not yet been told about,
/// oldest first, plus how many such items exist in total.
#[derive(Clone, Debug, PartialEq)]
pub struct UnnamedUnconfirmed {
    pub items: Vec<InboxItem>,
    pub total: usize,
}

/// Pending delivery signals without notice bodies, links or attempt history.
#[derive(Clone, Debug)]
pub struct InboxPendingSignal {
    pub item_id: String,
    pub insert_seq: i64,
    pub family: String,
    pub principal: String,
    pub source: serde_json::Value,
    pub attention: cortexkit_role_agent_inbox::post::Attention,
}

fn pending_signal(row: &rusqlite::Row<'_>) -> rusqlite::Result<InboxPendingSignal> {
    #[cfg(any(test, feature = "test-support"))]
    super::read_metrics::record_row("pending_signal_decode");
    let mut source: serde_json::Value = super::decode(row.get(4)?)?;
    if row.get::<_, bool>(5)? {
        source["result"] = crate::relay_record::retention::cleared_result_refusal();
    }
    Ok(InboxPendingSignal {
        item_id: row.get(0)?,
        insert_seq: row.get(1)?,
        family: row.get(2)?,
        principal: row.get(3)?,
        source,
        attention: super::decode(row.get(6)?)?,
    })
}

fn parse_target(kind: String, id: String) -> InboxTarget {
    if kind == "head" {
        InboxTarget::Head(id)
    } else {
        InboxTarget::Worker(id)
    }
}

fn ids_to_items(c: &Connection, ids: Vec<String>) -> rusqlite::Result<Vec<InboxItem>> {
    ids.iter()
        .filter_map(|id| load_item(c, id).transpose())
        .collect()
}

/// Account-family blocks have their own clocks too. Start at the few block
/// records and look each item up: read the other way round, SQLite visits
/// every message ever sent to a head, which took seconds per scheduler pass.
pub(super) const CONTINUATION_BLOCKS_SQL: &str = "SELECT b.item_id,i.target_id,b.retry_at_ms AS at
           FROM inbox_claim_block b CROSS JOIN inbox_item i USING(item_id)
           WHERE i.family=?3 AND i.target_kind='head' AND b.retry_at_ms>?1 AND b.retry_at_ms<=?2
         UNION ALL SELECT b.item_id,i.target_id,b.created_at_ms+60000 AS at
           FROM inbox_claim_block b CROSS JOIN inbox_item i USING(item_id)
           WHERE i.family=?3 AND i.target_kind='head' AND b.kind='busy' AND b.residence_epoch IS NOT NULL
             AND b.created_at_ms>?1-60000 AND b.created_at_ms<=?2-60000
         ORDER BY at";

/// The next block deadline of a head's pending current continuation, found
/// through the head's indexed reservation.
fn continuation_block_deadline(
    c: &Connection,
    now: i64,
    through: i64,
) -> rusqlite::Result<Option<i64>> {
    let mut stmt = c.prepare_cached(CONTINUATION_BLOCKS_SQL)?;
    let mut rows = stmt.query(params![now, through, super::account_continuation::FAMILY])?;
    let mut current = std::collections::HashMap::new();
    while let Some(row) = rows.next()? {
        let item: String = row.get(0)?;
        let agent: String = row.get(1)?;
        let pending = match current.entry(agent) {
            std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
            std::collections::hash_map::Entry::Vacant(entry) => {
                let evidence =
                    super::account_continuation::AccountContinuations::load(c, entry.key())?;
                entry.insert(evidence.pending_claimable().map(str::to_owned))
            }
        };
        if pending.as_deref() == Some(item.as_str()) {
            return row.get(2).map(Some);
        }
    }
    Ok(None)
}

impl AlfonsoCoreStore {
    pub fn inbox_pending_signals(
        &self,
        target: &InboxTarget,
    ) -> Result<Vec<InboxPendingSignal>, CoreStoreError> {
        let (kind, id) = target_parts(target);
        self.with_read(|c| {
            c.prepare_cached("SELECT item_id,insert_seq,family,principal,source_json,body_cleared,
                    json_quote(json_extract(notice_json,'$.attention')) FROM inbox_item INDEXED BY inbox_item_due
                     WHERE target_kind=?1 AND target_id=?2 AND state='pending' ORDER BY insert_seq")?
                .query_map(params![kind, id], pending_signal)?.collect()
        })
    }

    pub fn inbox_pending_next_step_heads(&self) -> Result<Vec<String>, CoreStoreError> {
        self.with_inbox_reader("pending_next_step_heads", pending_next_step_heads)
    }

    /// Recheck the newest pending item and newest next-step item in one snapshot.
    pub fn inbox_head_wake_sequences(
        &self,
        head: &str,
    ) -> Result<(Option<i64>, Option<i64>), CoreStoreError> {
        self.with_inbox_reader("head_wake_sequences", |c| {
            let continuation = super::account_continuation::AccountContinuations::load(c, head)?;
            let sql = crate::startup_indexes::PENDING_NEXT_STEP_HEADS.sql(c,
                "SELECT
                   (SELECT max(insert_seq) FROM inbox_item INDEXED BY inbox_item_pending_targets
                     WHERE state='pending' AND target_kind='head' AND target_id=?1
                       AND (family<>?2 OR item_id=?3)),
                   (SELECT max(insert_seq) FROM inbox_item INDEXED BY inbox_item_pending_next_step_heads
                     WHERE state='pending' AND target_kind='head' AND target_id=?1 AND runner_next_step=1
                       AND (family<>?2 OR item_id=?3))")?;
            c.prepare_cached(&sql)?.query_row(
                params![head, super::account_continuation::FAMILY, continuation.pending_claimable()],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
        })
    }

    /// Inspect refusal and release holds without clearing them or inventing an
    /// activity reading. Busy, unknown and missing-session waits allow a probe:
    /// fresh host proof can release them. Capability refusals wait for new inputs.
    pub fn inbox_probe_admission(
        &self,
        item: &str,
        epoch: i64,
        now: i64,
    ) -> Result<InboxProbeAdmission, CoreStoreError> {
        use InboxProbeAdmission::*;
        if let Some(admission) = super::read_cache::probe_admission(self, item, epoch, now) {
            return Ok(admission);
        }
        let revision = self.change_feed().current_seq();
        let admission = self.with_read(|c| {
            if super::runner_head_refusals::agent_held(c, item)? {
                return Ok(NotReady);
            }
            let agent_retry = super::runner_head_refusals::agent_retry_at(c, item)?;
            if let Some((code, old_epoch)) = c.prepare_cached(
                "SELECT code,residence_epoch FROM inbox_target_refusal WHERE item_id=?1 AND permanent=1")?.query_row(
                [item], |r| Ok((r.get::<_,String>(0)?, r.get::<_,Option<i64>>(1)?))).optional()? {
                let plan_restored = code == "plan_unavailable" && c.prepare_cached(
                    "SELECT EXISTS(SELECT 1 FROM inbox_item i JOIN manager_task t ON t.background_task_id=i.target_id
                     WHERE i.item_id=?1 AND i.target_kind='worker' AND json_type(
                       CASE WHEN json_valid(t.substrate_run_json) THEN t.substrate_run_json ELSE '{}' END,
                        '$.plan.baseline')='object')")?.query_row([item], |r| r.get::<_,bool>(0))?;
                if !plan_restored && !old_epoch.is_some_and(|old| old != epoch) { return Ok(NotReady) }
            }
            let block = c.prepare_cached("SELECT kind,residence_epoch,retry_at_ms FROM inbox_claim_block WHERE item_id=?1")?.query_row([item],
                |r| Ok((r.get::<_,String>(0)?,r.get::<_,Option<i64>>(1)?,r.get::<_,Option<i64>>(2)?))).optional()?;
            let release = c.prepare_cached(
                "SELECT r.block_kind,r.block_residence_epoch,r.retry_at_ms FROM inbox_release_member m JOIN inbox_release r USING(release_id)
                 WHERE m.item_id=?1 AND r.state='pending' AND r.block_kind IS NOT NULL LIMIT 1")?.query_row([item],
                |r| Ok((r.get::<_,String>(0)?,r.get::<_,Option<i64>>(1)?,r.get::<_,Option<i64>>(2)?))).optional()?;
            let mut due = agent_retry.filter(|at| *at > now);
            for (kind, old_epoch, retry) in block.into_iter().chain(release) {
                match kind.as_str() {
                    "busy" | "activity_unknown" | "target_session_missing" => {},
                    "backoff" => match retry {
                        Some(at) if at > now => due = Some(due.map_or(at, |old: i64| old.max(at))),
                        Some(_) => {},
                        None => return Ok(NotReady),
                    },
                    "capability" if old_epoch != Some(epoch) => {},
                    _ => return Ok(NotReady),
                }
            }
            Ok(due.map_or(Ready, NotReadyUntil))
        })?;
        super::read_cache::remember_probe_admission(self, item, epoch, now, admission, revision);
        Ok(admission)
    }

    /// Future sweep, release and refusal clocks. The completed pass has
    /// already considered elapsed clocks; errors must not acknowledge its revision.
    pub fn inbox_scheduler_next_action_at(&self, now: i64) -> Result<Option<i64>, CoreStoreError> {
        self.with_inbox_reader("scheduler_clock", |c| {
            let action: Option<i64> = self.read_undelivered_inbox(
            "SELECT MIN(at) FROM (
                SELECT created_at_ms+60000 AS at FROM inbox_attempt WHERE phase IN ('claimed','ready')
                UNION ALL SELECT COALESCE(a.settled_at_ms,a.last_report_ms,a.sending_at_ms,a.created_at_ms,i.created_at_ms)+?2
                    FROM inbox_item i INDEXED BY inbox_item_undelivered_state_idx
                    LEFT JOIN inbox_attempt a ON a.attempt_id=i.attempt_id
                    WHERE i.state IN ('pending','in_flight','unconfirmed') AND i.state='unconfirmed'
                 UNION ALL SELECT until_ms FROM inbox_dnd_layer
                 UNION ALL SELECT until_ms FROM inbox_move_hold_claim
                UNION ALL SELECT b.retry_at_ms FROM inbox_claim_block b CROSS JOIN inbox_item i USING(item_id) WHERE i.family<>?4
                UNION ALL SELECT retry_at_ms FROM runner_head_delivery_refusals
                UNION ALL SELECT account_retry_at_ms FROM runner_head_delivery_refusals
                UNION ALL SELECT b.created_at_ms+60000 FROM inbox_claim_block b CROSS JOIN inbox_item i USING(item_id)
                    WHERE b.kind='busy' AND b.residence_epoch IS NOT NULL AND i.family<>?4
                UNION ALL SELECT retry_at_ms FROM inbox_release WHERE state='pending'
                UNION ALL SELECT COALESCE(sending_at_ms,created_at_ms)+?3 FROM inbox_attempt WHERE phase='sending' AND adapter IN ('opencode','pi')
            ) WHERE at>?1",
                |sql| c.query_row(sql, params![now, super::unconfirmed::UNCONFIRMED_BOUND_MS, super::head_status::HEAD_CLOCK_MS, super::account_continuation::FAMILY], |r| r.get(0)),
            )?;
            let account = continuation_block_deadline(c, now, action.unwrap_or(i64::MAX))?;
            Ok(action.into_iter().chain(account).min())
        })
    }

    /// A broad commit revision for deciding whether to skip a later pass.
    /// Keep one read-only connection: pooled readers have independent
    /// data_version counters, and the change feed observes only some tables.
    /// SQLite also counts external commits, including retry deadline changes.
    pub fn inbox_scheduler_revision(&self) -> Result<u64, CoreStoreError> {
        let mut reader = self
            .inbox_scheduler_revision_reader
            .lock()
            .expect("inbox revision reader poisoned");
        if reader.is_none() {
            *reader = Some(self.with_read(|c| {
                let path = c
                    .path()
                    .filter(|path| !path.is_empty())
                    .ok_or(rusqlite::Error::InvalidQuery)?;
                let reader = rusqlite::Connection::open_with_flags(
                    path,
                    // With SQLite's own mutex, so that `connection_memory` can read it.
                    rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
                )?;
                crate::statement_cache::configure_statement_cache(&reader)?;
                Ok(reader)
            })?);
        }
        reader
            .as_ref()
            .expect("initialized inbox revision reader")
            .query_row("PRAGMA data_version", [], |r| crate::sql_int::get(r, 0))
            .map_err(crate::breaker_read_error)
    }

    /// Sweep or retry deadlines crossing the short coalescing window. Already
    /// due work was considered by the completed pass; any receipt or other
    /// state change invalidates its committed revision independently of time.
    /// Scheduler busy notes also become due for a host refresh after 60 seconds.
    pub fn inbox_scheduler_has_timed_work(
        &self,
        now_ms: i64,
        through_ms: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_read(|c| {
            let has_work: bool = self.read_undelivered_inbox(
            "SELECT EXISTS(SELECT 1 FROM inbox_attempt WHERE phase IN ('claimed','ready')
                 AND created_at_ms>?1 AND created_at_ms<=?2)
              OR EXISTS(SELECT 1 FROM inbox_item i INDEXED BY inbox_item_undelivered_state_idx
                 LEFT JOIN inbox_attempt a ON a.attempt_id=i.attempt_id
                 WHERE i.state IN ('pending','in_flight','unconfirmed') AND i.state='unconfirmed'
                 AND COALESCE(a.settled_at_ms,a.last_report_ms,a.sending_at_ms,a.created_at_ms,i.created_at_ms)>?3
                 AND COALESCE(a.settled_at_ms,a.last_report_ms,a.sending_at_ms,a.created_at_ms,i.created_at_ms)<=?4)
              OR EXISTS(SELECT 1 FROM inbox_dnd_layer WHERE until_ms>?5 AND until_ms<=?6)
              OR EXISTS(SELECT 1 FROM inbox_move_hold_claim WHERE until_ms>?5 AND until_ms<=?6)
              OR EXISTS(SELECT 1 FROM inbox_claim_block b CROSS JOIN inbox_item i USING(item_id)
                   WHERE b.retry_at_ms>?5 AND b.retry_at_ms<=?6 AND i.family<>?7)
              OR EXISTS(SELECT 1 FROM inbox_claim_block b CROSS JOIN inbox_item i USING(item_id)
                   WHERE b.kind='busy' AND b.residence_epoch IS NOT NULL
                   AND b.created_at_ms>?1 AND b.created_at_ms<=?2 AND i.family<>?7)",
             |sql| c.query_row(sql,
             params![now_ms.saturating_sub(60_000), through_ms.saturating_sub(60_000),
                 now_ms.saturating_sub(super::unconfirmed::UNCONFIRMED_BOUND_MS),
                  through_ms.saturating_sub(super::unconfirmed::UNCONFIRMED_BOUND_MS), now_ms, through_ms,
                  super::account_continuation::FAMILY], |r| r.get(0)),
          )?;
          Ok(has_work || continuation_block_deadline(c, now_ms, through_ms)?.is_some())
        })
    }

    /// Discover targets from pending rows only. Retained terminal targets do
    /// not belong to this index, so history cannot add one probe per target.
    pub fn inbox_scheduler_targets(&self) -> Result<Vec<InboxTarget>, CoreStoreError> {
        self.with_read(pending_targets)
    }

    /// Only a native OpenCode head can be probed by the inbox activity reader.
    pub fn inbox_native_activity_targets(&self) -> Result<Vec<InboxTarget>, CoreStoreError> {
        self.with_read(|c| {
            // An unadopted OpenCode binding still uses the native adapter. The
            // first-send exception in residence routing applies only to Broca.
            c.prepare_cached(
                "SELECT DISTINCT i.target_id
                 FROM inbox_item i INDEXED BY inbox_item_pending_targets
                 JOIN agent a ON a.agent_id=i.target_id
                 WHERE i.state='pending' AND i.target_kind='head'
                   AND a.terminal_reason IS NULL AND a.residence_state='live'
                   AND a.residence_harness='opencode'
                   AND NOT EXISTS(SELECT 1 FROM runner_head_binding b INDEXED BY runner_head_binding_narrow
                       WHERE b.agent_id=a.agent_id AND b.adopted_at_ms IS NOT NULL)
                 ORDER BY i.target_id",
            )?
            .query_map([], |r| Ok(InboxTarget::Head(r.get(0)?)))?
            .collect()
        })
    }

    /// The target's pending items, across all senders, in insert order. Each
    /// sender's pending cap limits its share of the list; the scheduler
    /// decides delivery order.
    pub fn inbox_pending_items(
        &self,
        target: &InboxTarget,
    ) -> Result<Vec<InboxItem>, CoreStoreError> {
        Ok(
            match Arc::try_unwrap(self.inbox_pending_items_shared(target)?) {
                Ok(items) => items,
                Err(items) => {
                    let _timer =
                        super::read_metrics::ReadTimer::new(target, "pending_items_owned_copy");
                    items.as_ref().clone()
                }
            },
        )
    }

    /// Read pending items without copying decoded notice and source payloads.
    /// A later read in the pass still checks for commits before reusing them.
    pub fn inbox_pending_items_shared(
        &self,
        target: &InboxTarget,
    ) -> Result<Arc<Vec<InboxItem>>, CoreStoreError> {
        super::read_cache::pending(self, target, || {
            let _timer = super::read_metrics::ReadTimer::new(target, "pending_items");
            let (kind, id) = target_parts(target);
            self.with_read(|c| {
                c.prepare_cached(
                    "SELECT * FROM inbox_item INDEXED BY inbox_item_due
                         WHERE target_kind=?1 AND target_id=?2 AND state='pending' ORDER BY insert_seq",
                )?
                .query_map(params![kind, id], super::item::row_to_item)?
                .collect::<rusqlite::Result<Vec<_>>>()
            })
            .map(Arc::new)
        })
    }

    /// Unconfirmed items whose notice state is still `unnamed`, oldest first.
    pub fn inbox_unnamed_unconfirmed(
        &self,
        target: &InboxTarget,
        limit: usize,
    ) -> Result<UnnamedUnconfirmed, CoreStoreError> {
        let (kind, id) = target_parts(target);
        self.with_read(|c| {
            let ids = c
                .prepare(
                    "SELECT item_id FROM inbox_item INDEXED BY inbox_item_due
                     WHERE target_kind=?1 AND target_id=?2 AND state='unconfirmed'
                     AND notice_state='unnamed' ORDER BY insert_seq",
                )?
                .query_map(params![kind, id], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let total = ids.len();
            let items = ids_to_items(c, ids.into_iter().take(limit).collect())?;
            Ok(UnnamedUnconfirmed { items, total })
        })
    }

    /// The persisted residence that `inbox_claim` compares the expected epoch
    /// against, read with the claim transaction's own query. A target this
    /// returns `None` for (a paused, terminal or unbound worker, or a head that
    /// is not live) is refused by the claim as well.
    pub fn inbox_target_residence(
        &self,
        target: &InboxTarget,
    ) -> Result<Option<InboxResidence>, CoreStoreError> {
        if let Some(residence) = super::read_cache::residence(self, target) {
            return Ok(residence);
        }
        let revision = self.change_feed().current_seq();
        let residence = self.with_read(|c| {
            Ok(
                claim::residence(c, target)?.map(|(epoch, harness, address)| InboxResidence {
                    epoch,
                    harness,
                    address,
                }),
            )
        })?;
        super::read_cache::remember_residence(self, target, &residence, revision);
        Ok(residence)
    }

    /// Whether any DND layer is active for a head target, as the claim
    /// transaction judges it. Workers are never held by DND.
    pub fn inbox_dnd_active(&self, target: &InboxTarget) -> Result<bool, CoreStoreError> {
        self.with_read(|c| claim::dnd_active(c, target))
    }

    /// A move hold blocks every item, unlike ordinary do-not-disturb, which lets some
    /// families through. Workers are never held.
    pub fn inbox_move_hold_active(&self, target: &InboxTarget) -> Result<bool, CoreStoreError> {
        self.with_read(|c| claim::move_hold_active(c, target))
    }

    /// When the newest landed item from one sender to one target landed. The
    /// scheduler measures wake cooldown from this time.
    pub fn inbox_last_landed_ms(
        &self,
        target: &InboxTarget,
        principal: &str,
        delegated_source: &str,
    ) -> Result<Option<i64>, CoreStoreError> {
        if let Some(landed) =
            super::read_cache::last_landed(self, target, principal, delegated_source)
        {
            return Ok(landed);
        }
        let _timer = super::read_metrics::ReadTimer::new(target, "last_landed");
        let revision = self.change_feed().current_seq();
        let (kind, id) = target_parts(target);
        let landed = self.with_read(|c| {
            c.prepare_cached(LAST_LANDED_SQL)?
                .query_row(params![principal, delegated_source, kind, id], |r| r.get(0))
        })?;
        super::read_cache::remember_last_landed(
            self,
            target,
            principal,
            delegated_source,
            landed,
            revision,
        );
        Ok(landed)
    }
}
