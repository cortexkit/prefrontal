use super::*;
use std::collections::HashMap;

#[cfg(test)]
#[path = "waits_on_me/tests.rs"]
mod tests;

type WaitKey = [String; 3];

const WAIT_CANDIDATES_SQL: &str = "
    WITH refs AS (
        SELECT agent, lane_id, id, wait_ref
        FROM board_item INDEXED BY board_item_blocked_wait_ref
        WHERE state = 'blocked' AND retired_at IS NULL AND wait_ref IS NOT NULL
          AND wait_ref >= ?1 AND wait_ref < ?2
        UNION ALL
        SELECT agent, lane_id, id, wait_ref
        FROM board_item INDEXED BY board_item_blocked_wait_ref
        WHERE state = 'blocked' AND retired_at IS NULL AND wait_ref IS NOT NULL
          AND wait_ref >= 'peer:' AND wait_ref < 'peer;'
          AND wait_declined_by IS NULL
    )
    SELECT agent, lane_id, id, wait_ref FROM refs
    WHERE ?3 IS NULL OR (agent, lane_id, id) > (?3, ?4, ?5)
    ORDER BY agent, lane_id, id";

const LIVE_WAIT_BOARD_SQL: &str = "
    SELECT a.name, l.title FROM board b
    JOIN agent a ON a.agent_id = b.agent
    JOIN board_lane l ON l.agent = b.agent
    WHERE b.agent = ?1 AND l.id = ?2 AND a.terminal_reason IS NULL AND l.retired_at IS NULL";

struct WaitCandidate {
    key: WaitKey,
    name: String,
    lane_title: String,
    reference: String,
}

impl AlfonsoCoreStore {
    /// Project blocked items waiting on the stamped agent, in cursor order.
    pub fn flow_board_waits_on_agent(
        &self,
        agent: &str,
        after: Option<&WaitKey>,
        take: usize,
        now: i64,
    ) -> Result<Vec<(WaitKey, Value)>, FlowBoardStoreError> {
        self.waits_on_agent(agent, after, take, now, false)
    }

    // The target may be held by the requesting computer; the waiting boards
    // are the records for which this computer must hold the owners.
    pub fn fleet_waits_on_agent(
        &self,
        agent: &str,
        now: i64,
    ) -> Result<Vec<Value>, FlowBoardStoreError> {
        Ok(self
            .waits_on_agent(agent, None, usize::MAX, now, true)?
            .into_iter()
            .map(|(_, row)| row)
            .collect())
    }

    fn waits_on_agent(
        &self,
        agent: &str,
        after: Option<&WaitKey>,
        take: usize,
        now: i64,
        paired: bool,
    ) -> Result<Vec<(WaitKey, Value)>, FlowBoardStoreError> {
        if self.is_read_only() {
            return Err(FlowBoardStoreError::Storage(crate::CoreStoreError::new(
                "board reads require the writable authority store".into(),
            )));
        }
        self.with_flow_board_read(|conn| {
            let mut stmt = conn.prepare_cached(WAIT_CANDIDATES_SQL)?;
            // In binary order the byte after '/' is '0', and the byte after ':' is ';'.
            // These exclusive bounds include every suffix without interpreting it as a pattern.
            let mut rows = stmt.query(params![
                format!("item:{agent}/"),
                format!("item:{agent}0"),
                after.map(|key| &key[0]),
                after.map(|key| &key[1]),
                after.map(|key| &key[2]),
            ])?;
            let mut board = conn.prepare_cached(LIVE_WAIT_BOARD_SQL)?;
            let mut peers = HashMap::new();
            let mut candidates = Vec::new();
            while let Some(row) = rows.next()? {
                let reference: String = row.get(3)?;
                if !names_agent(conn, &reference, agent, &mut peers)? {
                    continue;
                }
                let key: WaitKey = [row.get(0)?, row.get(1)?, row.get(2)?];
                if paired && !crate::entorhinal_residence::claim_held_here(conn, &key[0])? {
                    continue;
                }
                // Only open board and lane rows for refs that actually name the caller.
                let Some((name, lane_title)) = board
                    .query_row(params![key[0], key[1]], |row| {
                        Ok((row.get(0)?, row.get(1)?))
                    })
                    .optional()?
                else {
                    continue;
                };
                candidates.push(WaitCandidate {
                    key,
                    name,
                    lane_title,
                    reference,
                });
                if candidates.len() == take {
                    break;
                }
            }
            let mut matches = Vec::with_capacity(candidates.len());
            for group in candidates.chunk_by(|a, b| a.key[0] == b.key[0]) {
                let owner = &group[0].key[0];
                let head = crate::residence_session::board_head(conn, owner)?;
                let mut render = waits::LaneRender::new(
                    conn,
                    owner,
                    head.as_ref(),
                    now,
                    self.board_decision_wait_delay_ms(),
                )?
                .with_remote_waits(&self.fleet_board_waits);
                for candidate in group {
                    let item = records::get_item(conn, owner, &candidate.key[2])?
                        .ok_or(rusqlite::Error::QueryReturnedNoRows)?;
                    let since = item
                        .wait
                        .as_ref()
                        .ok_or(rusqlite::Error::QueryReturnedNoRows)?
                        .since;
                    let item = render.item(item)?;
                    let mut entry = json!({
                        "agent_id":owner, "name":candidate.name, "lane_title":candidate.lane_title,
                        "item_id":item.id, "text":item.text, "wait_ref":candidate.reference,
                        "eta_ms":item.eta_ms, "waited_ms":now.saturating_sub(since).max(0),
                    });
                    if item.eta_source == Some(BoardEtaSource::WaitItemNoEta)
                        && item.wait.as_ref().is_some_and(|wait| {
                            wait.ref_state == BoardLaneRefState::Pending
                                && wait.r#ref.as_ref() == Some(&candidate.reference)
                        })
                    {
                        entry["eta_source"] = json!(BoardEtaSource::WaitItemNoEta);
                        entry["lane_id"] = json!(candidate.key[1]);
                    }
                    // Report the target named by wait_ref, even when board display follows
                    // a chain of the waiter's own items to a different blocker.
                    if let Some(target) = candidate.reference.strip_prefix("item:") {
                        let target = render.item_ref(target)?;
                        if target.state == BoardLaneRefState::Terminal && target.end.is_none() {
                            entry["ref_state"] = json!(target.state);
                            if let Some(state) = target.target_item_state {
                                entry["resolution"] = json!("ended_without_resolving");
                                entry["target_item_state"] = json!(state);
                            }
                        }
                    }
                    matches.push((candidate.key.clone(), entry));
                }
            }
            Ok(matches)
        })
    }
}

fn names_agent(
    conn: &Connection,
    reference: &str,
    agent: &str,
    peers: &mut HashMap<String, bool>,
) -> rusqlite::Result<bool> {
    if let Some(target) = reference.strip_prefix("item:") {
        return Ok(target
            .split_once('/')
            .is_some_and(|(owner, item)| owner == agent && !item.is_empty()));
    }
    let Some(peer) = reference.strip_prefix("peer:") else {
        return Ok(false);
    };
    if peer == agent {
        return Ok(true);
    }
    if let Some(matches) = peers.get(peer) {
        return Ok(*matches);
    }
    let matches = match resolve_board_peer_id(conn, peer) {
        Ok(id) => id == agent,
        Err(error) if err(&error).code == RoomStoreErrorCode::Validation => false,
        Err(error) => return Err(error),
    };
    peers.insert(peer.to_owned(), matches);
    Ok(matches)
}
