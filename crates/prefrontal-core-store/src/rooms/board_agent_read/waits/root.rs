use super::{
    err, resolve_board_peer_id, BoardLaneItemState, ItemWaitHops, ItemWaitTarget, LaneRender,
    RoomStoreErrorCode,
};
use prefrontal_core::rooms::{
    BoardLaneWait, BoardLaneWaitRoot, BoardLaneWaitRootAsk, BoardLaneWaitRootKind as Kind,
};
use rusqlite::{Connection, OptionalExtension};

fn open_ask(conn: &Connection, id: &str) -> rusqlite::Result<Option<BoardLaneWaitRootAsk>> {
    static SQL: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
        format!(
            "SELECT request_id, question, asked_at FROM ask_requests
                 WHERE request_id=?1 AND ({})",
            super::board_eta::ASK_IS_OPEN_SQL
        )
    });
    conn.prepare_cached(&SQL)?
        .query_row([id], |row| {
            Ok(BoardLaneWaitRootAsk {
                id: row.get(0)?,
                question: row.get(1)?,
                asked_at_ms: row.get(2)?,
            })
        })
        .optional()
}

impl LaneRender<'_> {
    pub(super) fn wait_root(
        &mut self,
        wait: &BoardLaneWait,
        mut hops: ItemWaitHops,
    ) -> rusqlite::Result<Option<BoardLaneWaitRoot>> {
        let Some(mut reference) = wait.r#ref.clone().filter(|r| r.starts_with("item:")) else {
            return Ok(None);
        };
        let mut since = wait.since_ms;
        let mut owner = self.agent.to_owned();
        let mut crossed_owner = false;
        let mut past_first_hop = false;
        let mut target_item_state = None;

        let (kind, agent_id, ask) = loop {
            let Some((kind, id)) = reference.split_once(':') else {
                return Ok(None);
            };
            if kind != "item" {
                if !crossed_owner {
                    return Ok(None);
                }
                let (kind, agent_id) = match kind {
                    "ask" => (Kind::Ask, Some(owner)),
                    "peer" => (Kind::Peer, peer_agent(self.conn, id)?),
                    "work" => (Kind::Work, Some(owner)),
                    "consult" => (Kind::Consult, Some(owner)),
                    "flow" => (Kind::Flow, Some(owner)),
                    "external" => (Kind::External, Some(owner)),
                    _ => return Ok(None),
                };
                let ask = if kind == Kind::Ask {
                    open_ask(self.conn, id)?
                } else {
                    None
                };
                break (kind, agent_id, ask);
            }
            if !hops.follow(id) {
                return Ok(None);
            }
            let agent = id.split_once('/').map(|(agent, _)| agent);
            crossed_owner |= agent.is_some_and(|agent| agent != owner);
            let stop = match self.target(id)? {
                ItemWaitTarget::Present(item) if item.state == BoardLaneItemState::Done => {
                    Kind::Ended
                }
                ItemWaitTarget::Present(item) if item.retired_at.is_some() => {
                    target_item_state = Some(item.state);
                    Kind::Ended
                }
                ItemWaitTarget::Removed(_) => Kind::Ended,
                ItemWaitTarget::Unknown => Kind::Unresolved,
                ItemWaitTarget::Present(item) => {
                    if let Some(next) = item.wait.as_ref().filter(|wait| {
                        item.state == BoardLaneItemState::Blocked && wait.reference.is_some()
                    }) {
                        since = next.since;
                        if let Some(agent) = agent {
                            owner = agent.to_owned();
                        }
                        reference = next.reference.clone().unwrap();
                        past_first_hop = true;
                        continue;
                    }
                    Kind::Peer
                }
            };
            if !past_first_hop || !crossed_owner {
                return Ok(None);
            }
            break (stop, agent.map(str::to_owned), None);
        };
        Ok(Some(BoardLaneWaitRoot {
            kind,
            agent_id,
            r#ref: reference,
            since_ms: since,
            ask,
            target_item_state,
        }))
    }
}

fn peer_agent(conn: &rusqlite::Connection, id: &str) -> rusqlite::Result<Option<String>> {
    match resolve_board_peer_id(conn, id) {
        Ok(agent) => Ok(Some(agent)),
        Err(error) if err(&error).code == RoomStoreErrorCode::Validation => Ok(None),
        Err(error) => Err(error),
    }
}
