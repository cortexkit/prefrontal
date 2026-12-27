use rusqlite::{params, Connection, OptionalExtension};
#[cfg(any(test, feature = "test-support"))]
use serde_json::Value;

use super::{sidekick_request_id_from_work_ref, BoardEtaSource, BoardLaneItemState};
#[cfg(any(test, feature = "test-support"))]
use super::{BoardItemResolver, BoardItemTarget};
use crate::board_records::{ItemWaitHops, ItemWaitTarget};

#[cfg(any(test, feature = "test-support"))]
fn blocked_wait_ref(item: &Value) -> Option<&str> {
    (item["state"] == "blocked")
        .then(|| item.pointer("/wait/ref").and_then(Value::as_str))
        .flatten()
}

#[cfg(any(test, feature = "test-support"))]
pub(super) fn board_item_eta(
    conn: &Connection,
    item: &Value,
    limited: bool,
    resolver: &mut BoardItemResolver,
) -> rusqlite::Result<Option<(i64, BoardEtaSource)>> {
    Ok(match board_item_date(conn, item, limited, resolver)? {
        Some(WaitDate::Due(eta)) => Some(eta),
        Some(WaitDate::OpenUserAsk) | None => None,
    })
}

#[cfg(any(test, feature = "test-support"))]
fn board_item_date(
    conn: &Connection,
    item: &Value,
    limited: bool,
    resolver: &mut BoardItemResolver,
) -> rusqlite::Result<Option<WaitDate<(i64, BoardEtaSource)>>> {
    let manual = item["eta_ms"]
        .as_i64()
        .map(|eta| (eta, BoardEtaSource::Manual));
    if limited {
        return Ok(manual.map(WaitDate::Due));
    }

    // Follow item refs before deciding which fallback wins. A target's resolved
    // due counts as wait-derived for its caller, even if that target uses a manual ETA.
    let mut seen = Vec::new();
    let mut target: Option<BoardItemTarget> = None;
    let mut target_fallback = None;
    let mut last_wait_since = None;
    let mut no_eta_due = None;
    let leaf_eta = loop {
        let current = target.as_ref().map_or(item, |target| &target.item);
        let reference = blocked_wait_ref(current);
        let Some(reference_id) = reference.and_then(|r| r.strip_prefix("item:")) else {
            if target.is_some() && current["state"] != "done" && inherits_peer_deadline(reference) {
                no_eta_due = last_wait_since.map(|since| item_no_eta_due(since, seen.len() == 1));
            }
            break match wait_due(conn, reference, resolver.decision_wait_delay_ms)? {
                Some(WaitDate::OpenUserAsk) => return Ok(Some(WaitDate::OpenUserAsk)),
                Some(WaitDate::Due(at)) => Some((at, BoardEtaSource::Wait)),
                None => local_item_eta(conn, current)?,
            };
        };
        if seen.len() >= 64 || seen.iter().any(|id| id == reference_id) {
            return Ok(manual.map(WaitDate::Due));
        }
        if target.is_some() {
            target_fallback = current["eta_ms"].as_i64().or(target_fallback);
        }
        seen.push(reference_id.to_owned());
        let Some(next) = resolver.target(conn, reference_id)? else {
            break None;
        };
        if next.block.retired && next.item["state"] != "done" {
            break None;
        }
        last_wait_since = current
            .get("wait")
            .filter(|wait| wait["resolved_at_ms"].is_null() || wait["resolution"].is_null())
            .and_then(|wait| wait["since_ms"].as_i64());
        target = Some(next);
    };
    if target.is_none() {
        return Ok(leaf_eta.or(manual).map(WaitDate::Due));
    }
    Ok(leaf_eta
        .map(|(eta, _)| eta)
        .or(target_fallback)
        .map(|eta| (eta, BoardEtaSource::Wait))
        .or(no_eta_due)
        .or(manual)
        .map(WaitDate::Due))
}

#[cfg(any(test, feature = "test-support"))]
fn local_item_eta(
    conn: &Connection,
    item: &Value,
) -> rusqlite::Result<Option<(i64, BoardEtaSource)>> {
    let manual = item["eta_ms"]
        .as_i64()
        .map(|eta| (eta, BoardEtaSource::Manual));
    let reference = blocked_wait_ref(item);
    if manual.is_some() || item["state"] != "blocked" || is_derived_wait(reference) {
        return Ok(manual);
    }
    Ok(board_peer_eta(conn, item, reference)?.map(|eta| (eta, BoardEtaSource::Manual)))
}

// An open user ask owns the date without supplying one. Unlike an unknown date,
// it must stop both manual and no-ETA fallbacks along the entire item chain.
enum WaitDate<T = i64> {
    Due(T),
    OpenUserAsk,
}

pub(super) const ASK_IS_OPEN_SQL: &str = "answered_at IS NULL AND canceled_at IS NULL
    AND auto_proceeded_at IS NULL AND consumed_at IS NULL";

fn wait_due(
    conn: &Connection,
    reference: Option<&str>,
    decision_wait_delay_ms: i64,
) -> rusqlite::Result<Option<WaitDate>> {
    // Count a closed ask from the moment it closed. Counted from the question,
    // an answer after two days would make the waiting item overdue at once.
    static ASK_DATE_SQL: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
        format!(
            "SELECT COALESCE(answered_at, canceled_at, auto_proceeded_at, consumed_at, updated_at, asked_at),
                 recipient_kind='user' AND ({ASK_IS_OPEN_SQL})
                 FROM ask_requests WHERE request_id=?1"
        )
    });
    Ok(match reference.and_then(|r| r.split_once(':')) {
        Some(("ask", id)) => conn
            .prepare_cached(&ASK_DATE_SQL)?
            .query_row([id], |r| {
                if r.get::<_, bool>(1)? {
                    Ok(WaitDate::OpenUserAsk)
                } else {
                    Ok(WaitDate::Due(
                        r.get::<_, i64>(0)?.saturating_add(decision_wait_delay_ms),
                    ))
                }
            })
            .optional()?,
        Some(("work" | "consult", _)) => {
            board_execution_eta(conn, reference.unwrap())?.map(WaitDate::Due)
        }
        Some(("flow", id)) => board_flow_eta(conn, id)?.map(WaitDate::Due),
        _ => None,
    })
}

#[cfg(any(test, feature = "test-support"))]
fn board_peer_eta(
    conn: &Connection,
    item: &Value,
    reference: Option<&str>,
) -> rusqlite::Result<Option<i64>> {
    let Some(on) = item.pointer("/wait/on").and_then(Value::as_str) else {
        return Ok(None);
    };
    let since = item.pointer("/wait/since_ms").and_then(Value::as_i64);
    peer_eta(conn, on, since, reference)
}

const PEER_WAIT_MS: i64 = 6 * 60 * 60 * 1000;

fn peer_wait_deadline(since: i64) -> i64 {
    since.saturating_add(PEER_WAIT_MS)
}

fn item_no_eta_due(since: i64, direct: bool) -> (i64, BoardEtaSource) {
    // Only the wait directly on the item without an ETA nudges its owner.
    // Earlier links in the chain inherit the due time without another nudge.
    let source = if direct {
        BoardEtaSource::WaitItemNoEta
    } else {
        BoardEtaSource::Wait
    };
    (peer_wait_deadline(since), source)
}

fn peer_eta(
    conn: &Connection,
    on: &str,
    since: Option<i64>,
    reference: Option<&str>,
) -> rusqlite::Result<Option<i64>> {
    let eta = since.map(peer_wait_deadline);
    if reference.is_some_and(|r| r.starts_with("peer:")) {
        return Ok(eta);
    }
    if !matches!(on, "user" | "ci" | "external") {
        let normalized = crate::agent_registry::normalize_agent_name(on)
            .ok()
            .map(|n| n.normalized_name);
        let mut statement = conn.prepare("SELECT agent_id,name FROM agent")?;
        let rows = statement.query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?;
        for row in rows {
            let (id, name) = row?;
            if id == on
                || normalized.as_ref().is_some_and(|n| {
                    crate::agent_registry::normalize_agent_name(&name)
                        .is_ok_and(|candidate| candidate.normalized_name == *n)
                })
            {
                return Ok(eta);
            }
        }
    }
    Ok(None)
}

fn is_derived_wait(reference: Option<&str>) -> bool {
    reference
        .and_then(|r| r.split_once(':'))
        .is_some_and(|(kind, _)| matches!(kind, "ask" | "work" | "consult" | "item"))
}

fn inherits_peer_deadline(reference: Option<&str>) -> bool {
    // Tracked dependencies keep their own dating, even if a due time isn't available yet.
    !is_derived_wait(reference) && !reference.is_some_and(|r| r.starts_with("flow:"))
}

pub(super) fn eta_from_wait(
    conn: &Connection,
    state: BoardLaneItemState,
    reference: Option<&str>,
) -> rusqlite::Result<bool> {
    if state != BoardLaneItemState::Blocked {
        return Ok(false);
    }
    if let Some(id) = reference.and_then(|r| r.strip_prefix("flow:")) {
        return board_flow_eta(conn, id).map(|eta| eta.is_some());
    }
    Ok(is_derived_wait(reference))
}

#[cfg(test)]
pub(super) fn board_eta_from_wait(conn: &Connection, item: &Value) -> rusqlite::Result<bool> {
    eta_from_wait(conn, BoardLaneItemState::Blocked, blocked_wait_ref(item))
}

fn board_flow_eta(conn: &Connection, id: &str) -> rusqlite::Result<Option<i64>> {
    conn.prepare_cached(
        "SELECT next_fire_at_ms FROM flow_template_instance WHERE flow_id=?1 AND fire_is_due=1",
    )?
    .query_row([id], |r| r.get::<_, Option<i64>>(0))
    .optional()
    .map(Option::flatten)
}

pub(super) const BOARD_ETA_FROM_WAIT_NOTE: &str = "The board takes this item's date from its wait, not from the eta you sent. An open question to the user has no date. Any other ask is due when its reminder goes out, work or a consult when the stall monitor would flag it, and an item when the item it waits on is due. Your eta is kept, and it counts again when the wait no longer sets the date.";
pub(super) const BOARD_ETA_FALLBACK_NOTE: &str = "This item's wait gives no due time yet, so the board uses the eta you sent. Once the wait gives one, that takes over.";

pub(super) fn board_eta_cap_note(capped_eta: i64) -> Option<String> {
    let time = chrono::DateTime::from_timestamp_millis(capped_eta)?
        .to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true);
    Some(format!("An eta more than 6 hours ahead was set to {time}, 6 hours from now. For a later date, wait on a remind-at timer; the item then takes the timer's date."))
}

#[derive(Default)]
pub(super) struct BoardEtaNotes {
    wait: bool,
    fallback: bool,
    capped_eta: Option<i64>,
}

impl BoardEtaNotes {
    pub(super) fn record_cap(
        &mut self,
        state: BoardLaneItemState,
        eta_ms: Option<i64>,
        eta: Option<&str>,
        now: i64,
    ) {
        if state != BoardLaneItemState::Done {
            if let Ok(mut eta) = super::item_eta_input(eta_ms, eta) {
                self.capped_eta = self.capped_eta.or(super::cap_board_item_eta(&mut eta, now));
            }
        }
    }
    pub(super) fn observe_native(
        &mut self,
        conn: &Connection,
        agent: &str,
        item: &crate::board_records::Item,
        sent_valid_eta: bool,
    ) -> rusqlite::Result<()> {
        let reference = native_wait_ref(item);
        if !eta_from_wait(conn, item.state, reference)? {
            return Ok(());
        }
        if native_wait_overrides_eta(conn, agent, item)? && sent_valid_eta {
            self.wait = true;
        } else if item.eta_ms.is_some() && sent_valid_eta {
            self.fallback = true;
        }
        Ok(())
    }

    pub(super) fn text(&self, capped_eta: Option<i64>) -> Option<String> {
        let mut lines = Vec::new();
        if self.wait {
            lines.push(BOARD_ETA_FROM_WAIT_NOTE.to_owned());
        }
        if self.fallback {
            lines.push(BOARD_ETA_FALLBACK_NOTE.to_owned());
        }
        if let Some(note) = capped_eta.or(self.capped_eta).and_then(board_eta_cap_note) {
            lines.push(note);
        }
        (!lines.is_empty()).then(|| lines.join("\n"))
    }
}

fn native_wait_ref(item: &crate::board_records::Item) -> Option<&str> {
    item.wait
        .as_ref()
        .filter(|_| item.state == BoardLaneItemState::Blocked)
        .and_then(|wait| wait.reference.as_deref())
}

/// `owner` is the agent whose board holds `item`.
pub(super) fn agent_item_eta(
    conn: &Connection,
    owner: &str,
    item: &crate::board_records::Item,
    limited: bool,
    delay: i64,
    mut resolve: impl FnMut(&str) -> rusqlite::Result<ItemWaitTarget>,
) -> rusqlite::Result<Option<(i64, BoardEtaSource)>> {
    let manual = item.eta_ms.map(|eta| (eta, BoardEtaSource::Manual));
    if limited {
        return Ok(manual);
    }

    let mut hops = ItemWaitHops::default();
    let mut target: Option<std::sync::Arc<crate::board_records::Item>> = None;
    let mut target_fallback = None;
    let mut last_wait_since = None;
    let mut no_eta_due = None;
    // Whether the chain ends at another agent's item. Only then does a missing date
    // become one: it's there to get an answer from that agent. An agent's own undated
    // item doesn't make everything behind it look late.
    let mut ends_elsewhere = false;
    // The stall monitor watches the work at the end of the chain, also while it has no
    // date. An eta that an item on the way kept from before would only call it late.
    let mut ends_at_undated_work = false;
    let leaf_eta = loop {
        let current = target.as_deref().unwrap_or(item);
        let reference = native_wait_ref(current);
        let Some(link) = reference.and_then(|r| r.strip_prefix("item:")) else {
            if target.is_some()
                && ends_elsewhere
                && current.state != BoardLaneItemState::Done
                && inherits_peer_deadline(reference)
            {
                no_eta_due = last_wait_since.map(|since| item_no_eta_due(since, hops.len() == 1));
            }
            let manual = current.eta_ms.map(|eta| (eta, BoardEtaSource::Manual));
            match wait_due(conn, reference, delay)? {
                Some(WaitDate::OpenUserAsk) => return Ok(None),
                Some(WaitDate::Due(at)) => break Some((at, BoardEtaSource::Wait)),
                None => {
                    ends_at_undated_work = reference
                        .is_some_and(|r| r.starts_with("work:") || r.starts_with("consult:"));
                }
            }
            if manual.is_some()
                || current.state != BoardLaneItemState::Blocked
                || is_derived_wait(reference)
            {
                break manual;
            }
            break match &current.wait {
                Some(wait) => peer_eta(conn, &wait.on, Some(wait.since), reference)?
                    .map(|eta| (eta, BoardEtaSource::Manual)),
                None => None,
            };
        };
        if !hops.follow(link) {
            return Ok(manual);
        }
        if target.is_some() {
            target_fallback = current.eta_ms.or(target_fallback);
        }
        ends_elsewhere = !is_item_of(owner, link);
        match resolve(link)? {
            ItemWaitTarget::Present(next)
                if next.retired_at.is_some() && next.state != BoardLaneItemState::Done =>
            {
                break None;
            }
            ItemWaitTarget::Present(next) => {
                last_wait_since = open_item_wait_since(current);
                target = Some(next);
            }
            ItemWaitTarget::Unknown if target.is_none() => {
                return Ok(manual.or_else(|| {
                    item.wait.as_ref().map(|wait| {
                        (
                            peer_wait_deadline(wait.since),
                            BoardEtaSource::WaitUnresolved,
                        )
                    })
                }));
            }
            ItemWaitTarget::Removed(_) | ItemWaitTarget::Unknown => break None,
        }
    };
    if target.is_none() {
        return Ok(leaf_eta.or(manual));
    }
    let leaf_eta = leaf_eta.map(|(eta, _)| (eta, BoardEtaSource::Wait));
    if ends_at_undated_work {
        return Ok(leaf_eta);
    }
    Ok(leaf_eta
        .or(target_fallback.map(|eta| (eta, BoardEtaSource::Wait)))
        .or(no_eta_due)
        .or(manual))
}

fn is_item_of(agent: &str, link: &str) -> bool {
    link.split_once('/')
        .is_some_and(|(owner, _)| owner == agent)
}

fn open_item_wait_since(item: &crate::board_records::Item) -> Option<i64> {
    item.wait
        .as_ref()
        .filter(|wait| wait.resolved_at.is_none() || wait.resolution.is_none())
        .map(|wait| wait.since)
}

// ETA notes only distinguish whether the wait overrides the typed date, so
// the ask notification delay does not affect the note.
fn native_wait_overrides_eta(
    conn: &Connection,
    agent: &str,
    item: &crate::board_records::Item,
) -> rusqlite::Result<bool> {
    let mut target = None;
    let mut seen = Vec::new();
    let mut target_has_fallback = false;
    let mut last_wait_since = None;
    let mut ends_elsewhere = false;
    let mut own_hops = true;
    loop {
        let current = target.as_ref().unwrap_or(item);
        let reference = native_wait_ref(current);
        let Some(link) = reference.and_then(|r| r.strip_prefix("item:")) else {
            if wait_due(conn, reference, 0)?.is_some() {
                return Ok(true);
            }
            if target.is_none() {
                return Ok(false);
            }
            if target_has_fallback
                || current.eta_ms.is_some()
                || (ends_elsewhere
                    && last_wait_since.is_some()
                    && current.state != BoardLaneItemState::Done
                    && inherits_peer_deadline(reference))
            {
                return Ok(true);
            }
            return match &current.wait {
                Some(wait)
                    if !is_derived_wait(reference)
                        && current.state == BoardLaneItemState::Blocked =>
                {
                    Ok(peer_eta(conn, &wait.on, Some(wait.since), reference)?.is_some())
                }
                _ => Ok(false),
            };
        };
        if seen.len() >= 64 || seen.iter().any(|seen| seen == link) {
            return Ok(false);
        }
        own_hops &= is_item_of(agent, link);
        if own_hops && seen.len() >= 8 {
            return Ok(false);
        }
        seen.push(link.to_owned());
        ends_elsewhere = !is_item_of(agent, link);
        target_has_fallback |= target.is_some() && current.eta_ms.is_some();
        let Some(next) = crate::board_records::resolve_item(conn, link)? else {
            return Ok(target_has_fallback);
        };
        if next.retired_at.is_some() && next.state != BoardLaneItemState::Done {
            return Ok(target_has_fallback);
        }
        last_wait_since = open_item_wait_since(current);
        own_hops &= next.retired_at.is_none() && next.state == BoardLaneItemState::Blocked;
        target = Some(next);
    }
}

pub(super) const BOARD_EXECUTION_ETA_SQL: &str =
    "SELECT due_at_ms FROM owned_execution_deadline WHERE kind=?1 AND execution_id=?2";
pub(super) const BOARD_WORK_ETA_SQL: &str = "SELECT d.due_at_ms FROM work_item_executions x LEFT JOIN owned_execution_deadline d ON d.kind='task' AND d.execution_id=x.background_task_id WHERE x.work_item_id=?1 ORDER BY x.created_at DESC,x.background_task_id DESC LIMIT 1";

fn board_execution_eta(conn: &Connection, reference: &str) -> rusqlite::Result<Option<i64>> {
    let (kind, id) = if let Some(id) = reference.strip_prefix("consult:") {
        ("consult", id.to_owned())
    } else if let Some(id) = reference.strip_prefix("work:") {
        if let Some(id) = sidekick_request_id_from_work_ref(id) {
            ("sidekick", id)
        } else if id.starts_with("bg_") {
            ("task", id.to_owned())
        } else {
            return conn
                .prepare_cached(BOARD_WORK_ETA_SQL)?
                .query_row([id], |r| r.get::<_, Option<i64>>(0))
                .optional()
                .map(Option::flatten);
        }
    } else {
        return Ok(None);
    };
    let due = conn
        .prepare_cached(BOARD_EXECUTION_ETA_SQL)?
        .query_row(params![kind, id], |r| r.get(0))
        .optional()?;
    Ok(due)
}
