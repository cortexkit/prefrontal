use std::sync::RwLock;

use rusqlite::{params, Connection};

use crate::{inbox::dnd, AlfonsoCoreStore, CoreStoreError};

/// The time that a message whose deadline passes soon after a start or a wake still gets, so
/// that its Fonso can take it. Counted awake, and only once: on a laptop that is never awake
/// for a whole hour, a grace after every wake would keep such a message forever.
const PEER_WAKE_GRACE_MS: i64 = 60 * 60_000;
const KEPT_SLEEPS: usize = 16;
const KEPT_ACCOUNT_PAUSE_AGE_MS: i64 = 14 * 24 * 60 * 60_000;
pub const LONGEST_AWAKE_PASS_GAP_MS: i64 = 3 * 60_000;

#[derive(Default)]
pub(crate) struct Availability(RwLock<Option<Awake>>);

struct Awake {
    started: Option<i64>,
    last_pass: Option<i64>,
    sleeps: Vec<(i64, i64)>,
}

impl Availability {
    pub(crate) fn assume_awake_for_tests(&self) {
        *self.0.write().unwrap() = Some(Awake {
            started: None,
            last_pass: None,
            sleeps: Vec::new(),
        });
    }

    /// The sleeps up to `now`, and whether the computer started or woke less than an hour ago.
    fn sleeps(&self, now: i64) -> Option<(Vec<(i64, i64)>, bool)> {
        let state = self.0.read().unwrap();
        let awake = state.as_ref()?;
        let unnoted = awake
            .last_pass
            .filter(|last| now.saturating_sub(*last) > LONGEST_AWAKE_PASS_GAP_MS);
        let last_wake = awake
            .sleeps
            .iter()
            .rev()
            .find(|(_, end)| *end <= now)
            .map(|(_, end)| *end);
        let just_awake = unnoted.is_some()
            || awake
                .started
                .into_iter()
                .chain(last_wake)
                .any(|start| now.saturating_sub(start) < PEER_WAKE_GRACE_MS);
        let mut sleeps = awake.sleeps.clone();
        sleeps.extend(unnoted.map(|start| (start, now)));
        Some((sleeps, just_awake))
    }

    fn elapsed(&self, c: &Connection, head: &str, since: i64, now: i64) -> rusqlite::Result<i64> {
        let Some((mut spans, _)) = self.sleeps(now) else {
            return Ok(0);
        };
        spans.extend(dnd::dnd_spans(c, head, since, now)?);
        spans.extend(
            dnd::move_hold_started_at(c, &crate::inbox::InboxTarget::Head(head.into()))?
                .map(|start| (start, now)),
        );
        spans.extend(account_spans(c, head, since, now)?);
        Ok(dnd::age_outside(spans, since, now))
    }

    /// When do-not-disturb, Sleep, or a move hold ends, the store adds that time to peer deadlines.
    /// Count new unavailable time only where it does not overlap those holds.
    /// `until` is the latest time at which the existing deadline may be judged
    /// (the earlier of `now` and the beginning of any currently open hold).
    pub(crate) fn peer_expired(
        &self,
        c: &Connection,
        head: Option<&str>,
        since: i64,
        deadline: i64,
        until: i64,
        now: i64,
        dnd_paused: bool,
    ) -> rusqlite::Result<bool> {
        if deadline > until {
            return Ok(false);
        }
        let Some((mut extra, just_awake)) = self.sleeps(now) else {
            return Ok(false);
        };
        let mut credited = Vec::new();
        if let Some(head) = head {
            extra.extend(account_spans(c, head, since, until)?);
            if dnd_paused {
                for span in dnd::dnd_spans(c, head, since, until)? {
                    // A hold beginning after the stored deadline couldn't have moved it.
                    if span.0.max(since) < deadline {
                        credited.push(span);
                    } else {
                        extra.push(span);
                    }
                }
            }
        }
        let awake_outside_holds = dnd::age_outside(credited.clone(), since, until);
        credited.extend(extra);
        let available = dnd::age_outside(credited, since, until);
        let grace = if just_awake { PEER_WAKE_GRACE_MS } else { 0 };
        let reached = until.saturating_sub(awake_outside_holds.saturating_sub(available));
        Ok(reached >= deadline.saturating_add(grace))
    }
}

pub(crate) fn close_account_pause(spans: &mut Vec<(i64, i64)>, start: i64, end: i64) {
    spans.retain(|&(_, stop)| stop >= end.saturating_sub(KEPT_ACCOUNT_PAUSE_AGE_MS));
    if start >= end {
        return;
    }
    if let Some(last) = spans
        .last_mut()
        .filter(|last| start <= last.1.saturating_add(60_000))
    {
        last.0 = last.0.min(start);
        last.1 = last.1.max(end);
    } else {
        spans.push((start, end));
    }
    let excess = spans.len().saturating_sub(KEPT_SLEEPS);
    spans.drain(..excess);
}

fn account_spans(
    c: &Connection,
    head: &str,
    since: i64,
    now: i64,
) -> rusqlite::Result<Vec<(i64, i64)>> {
    let rows = c.prepare_cached(
        "SELECT created_at_ms,coalesce(terminal_at_ms,?3),json_extract(source_json,'$.provider_code')
         FROM inbox_item WHERE principal='core' AND delegated_source='runner_head_account_wait'
           AND target_kind='head' AND target_id=?1 AND family='runner_head_account_wait'
           AND created_at_ms<?3 AND coalesce(terminal_at_ms,?3)>?2",
    )?.query_map(params![head, since, now], |r| Ok((r.get(0)?, r.get(1)?, r.get::<_, Option<String>>(2)?)))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut spans = rows
        .into_iter()
        .filter_map(|(start, end, code)| {
            matches!(
                code.as_deref(),
                Some("account_limit_exhausted" | "account_selection_refused")
            )
            .then_some((start, end))
        })
        .collect::<Vec<_>>();
    let observed = c
        .prepare_cached(
            "SELECT first_refused_at_ms,?2 FROM runner_head_delivery_refusals
         WHERE agent_id=?1 AND account_epoch IS NOT NULL AND first_refused_at_ms<?2
         UNION ALL
         SELECT json_extract(observation_json,'$.paused_run.since_ms'),?2
         FROM runner_head_observation WHERE agent_id=?1
              AND (json_extract(observation_json,'$.paused_run.reason') IN (SELECT value FROM json_each(?5))
                 OR json_type(observation_json,'$.paused_run.waiting_send')='text')
         UNION ALL
         SELECT json_extract(span.value,'$[0]'), json_extract(span.value,'$[1]')
         FROM runner_head_observation o, json_each(o.observation_json,'$.account_pause_spans') span
         WHERE o.agent_id=?1 AND json_extract(span.value,'$[1]')>?3
           AND json_extract(span.value,'$[1]')>=?4",
        )?
        .query_map(
            params![
                head,
                now,
                since,
                now.saturating_sub(KEPT_ACCOUNT_PAUSE_AGE_MS),
                serde_json::json!(std::iter::once("account_limit")
                    .chain(prefrontal_core::spending_wait::SpendingWait::all().map(|wait| wait.reason()))
                    .collect::<Vec<_>>()).to_string(),
            ],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    spans.extend(observed);
    Ok(spans)
}

impl AlfonsoCoreStore {
    #[doc(hidden)]
    pub fn record_head_awake_clock(
        &self,
        started: Option<i64>,
        last_pass: i64,
        sleeps: &[(i64, i64)],
    ) {
        *self.head_availability.0.write().unwrap() = Some(Awake {
            started,
            last_pass: Some(last_pass),
            sleeps: sleeps[sleeps.len().saturating_sub(KEPT_SLEEPS)..].to_vec(),
        });
    }

    /// Time in which the head and this computer could both receive work.
    /// Before the awake timer starts, there is no evidence for counting time.
    pub fn head_available_between(
        &self,
        agent: &str,
        since: i64,
        now: i64,
    ) -> Result<i64, CoreStoreError> {
        self.with_read(|conn| self.head_availability.elapsed(conn, agent, since, now))
    }
}
