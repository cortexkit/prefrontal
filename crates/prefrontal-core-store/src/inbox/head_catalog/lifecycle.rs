use super::*;
use crate::inbox::{attempt, InboxContext};
use cortexkit_role_agent_inbox::{
    post::{Attention, Content, Notice},
    read::ItemState,
};
use rusqlite::{Transaction, TransactionBehavior};

pub(super) fn release_eligible(
    c: &Connection,
    scope: &HeadCatalogScope,
    kind: HeadCatalogKind,
    now: i64,
) -> rusqlite::Result<bool> {
    let target = InboxTarget::Head(scope.agent_id.clone());
    Ok(scope.is_current(c)?
        && !claim::move_hold_active(c, &target)?
        && (kind == HeadCatalogKind::PendingInbox
            || !claim::dnd_hold_at(c, &target, now)?.is_active()))
}

fn matches(c: &Connection, expected: &HeadCatalogHold) -> rusqlite::Result<bool> {
    Ok(expected.scope.is_current(c)?
        && scoped(c, &expected.scope, expected.kind)?.as_ref() == Some(expected))
}

pub(super) fn retire(
    tx: &Transaction<'_>,
    hold: &HeadCatalogHold,
    now: i64,
) -> rusqlite::Result<()> {
    if !delete(tx, hold)? {
        return Ok(());
    }
    if let Some(item) = hold.continuation_item_id.as_deref() {
        if let Some(item) = crate::inbox::load_item(tx, item)? {
            if matches!(
                item.state,
                ItemState::Pending | ItemState::InFlight | ItemState::Unconfirmed
            ) {
                attempt::retire(tx, &item, "obsolete", now)?;
            }
        }
        if let Some(bound) = hold.claimed_attempt_id.as_deref() {
            attempt::abandon(tx, bound, now)?;
        }
    }
    Ok(())
}

pub(crate) fn retire_head(tx: &Transaction<'_>, agent: &str, now: i64) -> rusqlite::Result<()> {
    for kind in [HeadCatalogKind::StoppedTurn, HeadCatalogKind::PendingInbox] {
        if let Some(hold) = load(tx, agent, kind)? {
            retire(tx, &hold, now)?;
        }
    }
    Ok(())
}

impl AlfonsoCoreStore {
    /// Record a candidate stop (unverified) or an authorized stopped turn
    /// (waiting). The caller must prove which send started the turn and that
    /// its run awaits the caller before writing a waiting policy. Replacing a
    /// row requires its exact token, even when progress starts a new episode.
    pub fn inbox_head_catalog_record_stop(
        &self,
        hold: &HeadCatalogHold,
        expected: Option<&HeadCatalogHold>,
    ) -> Result<HeadCatalogChange, CoreStoreError> {
        use HeadCatalogChange::*;
        self.with_inbox_writer("head_catalog_stop", |c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            if !hold.scope.is_current(&tx)? {
                return Ok(Stale);
            }
            if hold.kind != HeadCatalogKind::StoppedTurn
                || !matches!(
                    hold.policy.state,
                    HeadCatalogState::Waiting | HeadCatalogState::Unverified
                )
                || hold.triggering_run_id.is_none()
                || hold.triggering_run_id != hold.policy.stopped_run_id
                || hold.claimed_attempt_id.is_some()
                || hold.claimed_send_id.is_some()
                || hold.continuation_item_id.is_some()
                || !hold.snapshot_supported()
            {
                return Ok(Ineligible);
            }
            if let Some(old) = load(&tx, &hold.scope.agent_id, hold.kind)? {
                if old.scope == hold.scope {
                    if Some(&old) != expected {
                        return Ok(Stale);
                    }
                    if old.triggering_run_id == hold.triggering_run_id
                        && (matches!(
                            old.policy.state,
                            HeadCatalogState::Waiting | HeadCatalogState::Released
                        ) || old.policy.state == HeadCatalogState::Unverified
                            && hold.policy.state == HeadCatalogState::Unverified)
                    {
                        return Ok(Stale);
                    }
                    if !old.snapshot_supported()
                        || old.policy.hold_id == hold.policy.hold_id
                            && old.policy.revision >= hold.policy.revision
                    {
                        return Ok(Ineligible);
                    }
                } else if expected.is_some() {
                    return Ok(Stale);
                }
                retire(&tx, &old, hold.updated_at_ms)?;
            } else if expected.is_some() {
                return Ok(Stale);
            }
            insert(&tx, hold)?;
            tx.commit()?;
            Ok(Applied)
        })
    }

    /// Apply a caller-computed trust check. The first release of a stopped
    /// turn posts its continuation item; a release after refusal reuses that item.
    pub fn inbox_head_catalog_apply_check(
        &self,
        expected: &HeadCatalogHold,
        next: &HeadCatalogPolicyRecord,
        continuation_text: Option<&str>,
        now: i64,
    ) -> Result<HeadCatalogChange, CoreStoreError> {
        use HeadCatalogChange::*;
        self.with_inbox_writer("head_catalog_check", |c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            if !matches(&tx, expected)? {
                return Ok(Stale);
            }
            if expected.policy.state != HeadCatalogState::Waiting
                || !expected.snapshot_supported()
                || !next.supported()
                || next.hold_id != expected.policy.hold_id
                || next.revision <= expected.policy.revision
                || next.blocked_send_id != expected.policy.blocked_send_id
                || next.blocked_run_id != expected.policy.blocked_run_id
                || next.stopped_run_id != expected.policy.stopped_run_id
                || !matches!(next.state, HeadCatalogState::Waiting | HeadCatalogState::Released)
            {
                return Ok(Ineligible);
            }
            let mut item = expected.continuation_item_id.clone();
            if next.state == HeadCatalogState::Released {
                if !release_eligible(&tx, &expected.scope, expected.kind, now)? {
                    return Ok(Ineligible);
                }
                if expected.kind == HeadCatalogKind::StoppedTurn {
                    if let Some(id) = &item {
                        if !crate::inbox::load_item(&tx, id)?.is_some_and(|item| {
                            item.state == ItemState::Pending || item.state == ItemState::InFlight
                                && item.attempt_id == expected.claimed_attempt_id
                        }) {
                            return Ok(Ineligible);
                        }
                    } else {
                        let Some(text) = continuation_text.filter(|text| !text.trim().is_empty()) else {
                            return Ok(Ineligible);
                        };
                        let target = InboxTarget::Head(expected.scope.agent_id.clone());
                        let key = format!("head-catalog:{}", next.hold_id);
                        let notice = Notice::new(key, Content::text(text), Attention::Wake);
                        let context = InboxContext::core(HEAD_CATALOG_CONTINUATION, Attention::Wake);
                        item = crate::inbox::item::insert_tx(&tx, &context, &target, &notice, &[], now)?
                            .ok().and_then(|reply| reply.item_id);
                        if item.is_none() {
                            return Ok(Ineligible);
                        }
                    }
                }
            }
            let changed = tx.execute(
                "UPDATE head_catalog_hold SET revision=?4,state=?5,snapshot_version=?6,policy_snapshot_json=?7,
                    continuation_item_id=?8,updated_at_ms=?9 WHERE hold_id=?1 AND revision=?2 AND state=?3",
                params![next.hold_id, expected.policy.revision, expected.policy.state.token(), next.revision,
                    next.state.token(), next.snapshot_version, next.snapshot, item, now],
            )?;
            if changed != 1 {
                return Ok(Stale);
            }
            tx.commit()?;
            Ok(Applied)
        })
    }

    /// Retire an obsolete or manually stopped continuation, or a finished
    /// episode, without altering another hold or replaying the old turn.
    pub fn inbox_head_catalog_retire(
        &self,
        expected: &HeadCatalogHold,
        now: i64,
    ) -> Result<HeadCatalogChange, CoreStoreError> {
        self.with_inbox_writer("head_catalog_retire", |c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            if !matches(&tx, expected)? {
                return Ok(HeadCatalogChange::Stale);
            }
            if !expected.snapshot_supported() {
                return Ok(HeadCatalogChange::Ineligible);
            }
            retire(&tx, expected, now)?;
            tx.commit()?;
            Ok(HeadCatalogChange::Applied)
        })
    }
}
