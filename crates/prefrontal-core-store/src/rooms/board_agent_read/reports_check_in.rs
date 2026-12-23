use super::*;
use crate::CoreStoreError;
use records::{Item, ItemAspect};
use std::cmp::Reverse;

const ROW_LIMIT: usize = 20;

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Revision {
    seq: i64,
    item_history_tip: Option<i64>,
}

pub type Revisions = BTreeMap<String, Revision>;

pub struct Snapshot {
    pub revisions: Revisions,
    pub reset: bool,
    pub reports: Vec<Value>,
}

impl AlfonsoCoreStore {
    pub fn reports_check_in_snapshot(
        &self,
        supervisor: &str,
        previous: Option<&Revisions>,
        now: i64,
    ) -> Result<Snapshot, CoreStoreError> {
        self.with_read(|conn| {
            let mut query = conn.prepare_cached(
                "SELECT a.agent_id, a.name, COALESCE(b.op_seq, 0)
                 FROM agent_identity_replica_agent a LEFT JOIN board b ON b.agent=a.agent_id
                 WHERE a.supervisor_agent_id=?1 AND a.agent_id<>?1 AND a.terminal_reason IS NULL
                   AND a.role IN ('head', 'workspace_head', 'hiree')
                   AND NOT EXISTS (SELECT 1 FROM entorhinal_residence r
                                   WHERE r.agent_id=a.agent_id AND r.status='archived')
                 ORDER BY a.name, a.agent_id",
            )?;
            let mut roster = query.query([supervisor])?;
            let mut revisions = Revisions::new();
            let mut heads = Vec::new();
            let mut reset = previous.is_none();
            while let Some(row) = roster.next()? {
                let agent: String = row.get(0)?;
                let name: String = row.get(1)?;
                let seq = row.get(2)?;
                let revision = revision_at(conn, &agent, seq)?;
                if let Some(old) = previous
                    .and_then(|rows| rows.get(&agent))
                    .filter(|_| !reset)
                {
                    // This log is append-only except when a move releases local data.
                    // Sequence gaps are normal: not every board op changes an item.
                    reset = old.seq < 0
                        || old.seq > seq
                        || if old.seq == seq {
                            *old != revision
                        } else {
                            *old != revision_at(conn, &agent, old.seq)?
                        };
                }
                revisions.insert(agent.clone(), revision);
                heads.push((agent, name, seq));
            }
            let reports = heads
                .into_iter()
                .map(|(agent, name, seq)| {
                    let old = if reset {
                        None
                    } else {
                        previous.and_then(|rows| rows.get(&agent))
                    };
                    self.check_in_report(conn, agent, name, old, seq, reset, now)
                })
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(Snapshot {
                revisions,
                reset,
                reports,
            })
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn check_in_report(
        &self,
        conn: &Connection,
        agent: String,
        name: String,
        old: Option<&Revision>,
        seq: i64,
        reset: bool,
        now: i64,
    ) -> rusqlite::Result<Value> {
        let mut changed = match old {
            Some(old) if old.seq != seq => item_changes(conn, &agent, old.seq, seq)?,
            _ => Vec::new(),
        };
        let mut overdue = Vec::new();
        let mut blocked = Vec::new();
        let head = crate::residence_session::board_head(conn, &agent)?;
        let mut render = waits::LaneRender::new(
            conn,
            &agent,
            head.as_ref(),
            now,
            self.board_decision_wait_delay_ms(),
        )?
        .with_remote_waits(&self.fleet_board_waits);
        for lane in records::list_live_lanes(conn, &agent)? {
            for item in records::list_live_items(conn, &agent, &lane.id)? {
                if item.state == BoardLaneItemState::Done {
                    continue;
                }
                let blocker = item
                    .wait
                    .clone()
                    .filter(|_| item.state == BoardLaneItemState::Blocked);
                let item = render.item(item)?;
                if let Some(eta) = item.eta_ms.filter(|eta| *eta < now) {
                    overdue.push((
                        eta,
                        item.id.clone(),
                        json!({
                            "lane": lane.title, "item_id": item.id, "text": item.text,
                            "state": item.state, "eta_ms": eta,
                        }),
                    ));
                }
                if let Some(wait) = blocker {
                    // The board display can follow a local wait chain. The digest
                    // identifies the recorded wait rather than the end of that chain.
                    let label = item
                        .wait
                        .filter(|shown| shown.r#ref == wait.reference)
                        .and_then(|shown| shown.display_name.or(shown.sender))
                        .unwrap_or(wait.on);
                    blocked.push((
                        wait.since,
                        item.id.clone(),
                        json!({
                            "lane": lane.title, "item_id": item.id, "text": item.text,
                            "wait": {"ref": wait.reference, "label": label}, "since_ms": wait.since,
                        }),
                    ));
                }
            }
        }
        let (asks, asks_omitted) = open_asks(conn, &agent)?;
        let (changed, changed_omitted) = newest(&mut changed);
        let (overdue, overdue_omitted) = newest(&mut overdue);
        let (blocked, blocked_omitted) = newest(&mut blocked);
        let mut report = json!({
            "agent_id": agent, "name": name,
            "changed": changed, "overdue": overdue, "blocked": blocked, "asks_to_person": asks,
            "omitted": {"changed": changed_omitted, "overdue": overdue_omitted,
                        "blocked": blocked_omitted, "asks_to_person": asks_omitted},
        });
        if !reset && old.is_none() {
            report["reset_report"] = json!(true);
        }
        Ok(report)
    }
}

fn revision_at(conn: &Connection, agent: &str, seq: i64) -> rusqlite::Result<Revision> {
    let item_history_tip = conn
        .prepare_cached(
            "SELECT MAX(seq) FROM board_change_log
         WHERE agent=?1 AND subject_kind='item' AND seq BETWEEN 0 AND ?2",
        )?
        .query_row(params![agent, seq], |row| row.get(0))?;
    Ok(Revision {
        seq,
        item_history_tip,
    })
}

type TimedRow = (i64, String, Value);

fn newest(rows: &mut Vec<TimedRow>) -> (Vec<Value>, usize) {
    rows.sort_unstable_by(|a, b| (Reverse(a.0), &a.1).cmp(&(Reverse(b.0), &b.1)));
    let omitted = rows.len().saturating_sub(ROW_LIMIT);
    let kept = rows
        .drain(..rows.len().min(ROW_LIMIT))
        .map(|(_, _, row)| row)
        .collect();
    (kept, omitted)
}

fn item_changes(
    conn: &Connection,
    agent: &str,
    from: i64,
    to: i64,
) -> rusqlite::Result<Vec<TimedRow>> {
    let mut items = HashMap::new();
    records::visit_item_changes_since(conn, agent, from, to, |entry| {
        let Change::Item {
            aspects,
            before,
            after,
        } = entry.change
        else {
            return;
        };
        if !aspects.iter().any(|aspect| {
            matches!(
                aspect,
                ItemAspect::Created
                    | ItemAspect::Text
                    | ItemAspect::State
                    | ItemAspect::Dropped
                    | ItemAspect::Retired
            )
        }) {
            return;
        }
        let before = before.filter(|item| item.retired_at.is_none());
        let after = after.filter(|item| item.retired_at.is_none());
        let Some(item) = after.as_ref().or(before.as_ref()) else {
            return;
        };
        let present = after.is_some();
        let row: &mut (Option<BoardLaneItemState>, Item, bool, i64) =
            items.entry(item.id.clone()).or_insert_with(|| {
                (
                    before.as_ref().map(|old| old.state),
                    item.clone(),
                    present,
                    entry.occurred_at,
                )
            });
        // Keep the state at the cursor and the last meaningful revision, not
        // one row for every edit to the same item.
        row.1 = item.clone();
        row.2 = present;
        row.3 = entry.occurred_at;
    })?;
    let mut lanes = HashMap::new();
    items
        .into_iter()
        .map(|(id, (previous, item, present, at))| {
            let lane = match lanes.entry(item.lane_id) {
                std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
                std::collections::hash_map::Entry::Vacant(entry) => {
                    let id = entry.key();
                    let title = records::get_lane(conn, agent, id)?
                        .map_or_else(|| id.clone(), |lane| lane.title);
                    entry.insert(title)
                }
            };
            let state = if present {
                json!(item.state)
            } else {
                json!("removed")
            };
            Ok((
                at,
                id.clone(),
                json!({
                    "lane": lane, "item_id": id, "text": item.text, "state": state,
                    "previous_state": previous, "changed_at_ms": at,
                }),
            ))
        })
        .collect()
}

fn open_asks(conn: &Connection, agent: &str) -> rusqlite::Result<(Vec<Value>, usize)> {
    let open = format!(
        "FROM ask_requests WHERE COALESCE(head_agent_id, asker_agent_id)=?1
         AND recipient_kind='user' AND ({})",
        board_eta::ASK_IS_OPEN_SQL,
    );
    let count: usize = conn
        .prepare_cached(&format!("SELECT count(*) {open}"))?
        .query_row([agent], |row| crate::sql_int::get(row, 0))?;
    let mut stmt = conn.prepare_cached(&format!(
        "SELECT request_id, question, asked_at {open} ORDER BY asked_at DESC, request_id LIMIT {ROW_LIMIT}"
    ))?;
    let rows = stmt.query_map([agent], |row| Ok(json!({
        "ask_id": row.get::<_, String>(0)?, "question": row.get::<_, String>(1)?, "filed_at_ms": row.get::<_, i64>(2)?,
    })))?.collect::<rusqlite::Result<Vec<_>>>()?;
    Ok((rows, count.saturating_sub(ROW_LIMIT)))
}
