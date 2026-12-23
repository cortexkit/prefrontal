use super::{
    err, is_well_formed_item_wait_ref, resolve_board_peer_id, BoardLaneRefState, RefDecoration,
    RoomStoreErrorCode,
};
use rusqlite::{Connection, OptionalExtension};

pub(super) fn ask(conn: &Connection, id: &str) -> rusqlite::Result<RefDecoration> {
    let Some(ask) = crate::ask::get_ask_conn(conn, id)? else {
        // A stored wait outlives its ask when retention prunes the closed row.
        return Ok(RefDecoration {
            state: BoardLaneRefState::Terminal,
            ..RefDecoration::unknown()
        });
    };
    let terminal_at_ms = ask
        .answered_at
        .or(ask.canceled_at)
        .or(ask.auto_proceeded_at);
    Ok(RefDecoration {
        state: if terminal_at_ms.is_some() {
            BoardLaneRefState::Terminal
        } else {
            BoardLaneRefState::Pending
        },
        terminal_at_ms,
        ..RefDecoration::unknown()
    })
}

pub(super) fn item(
    conn: &Connection,
    reference: &str,
    id: &str,
    mut decoration: RefDecoration,
) -> rusqlite::Result<RefDecoration> {
    if decoration.state == BoardLaneRefState::Terminal || !is_well_formed_item_wait_ref(reference) {
        return Ok(decoration);
    }
    if let Some((agent, _)) = id.split_once('/') {
        let terminal = conn
            .prepare_cached(
                "SELECT terminal_at_ms FROM agent WHERE agent_id=?1 AND terminal_reason IS NOT NULL",
            )?
            .query_row([agent], |row| row.get(0))
            .optional()?;
        if let Some(at) = terminal {
            decoration.state = BoardLaneRefState::Terminal;
            decoration.terminal_at_ms = at;
            decoration.agent_id = Some(agent.to_owned());
        }
    }
    Ok(decoration)
}

pub(super) fn peer(conn: &Connection, id: &str) -> rusqlite::Result<RefDecoration> {
    let id = match resolve_board_peer_id(conn, id) {
        Ok(id) => id,
        Err(error) if err(&error).code == RoomStoreErrorCode::Validation => {
            return Ok(RefDecoration::unknown());
        }
        Err(error) => return Err(error),
    };
    let row = conn
        .prepare_cached(
            "SELECT name, terminal_reason IS NOT NULL, terminal_at_ms FROM agent WHERE agent_id=?1",
        )?
        .query_row([&id], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
        .optional()?;
    let Some((display_name, terminal, terminal_at_ms)) = row else {
        return Ok(RefDecoration::unknown());
    };
    Ok(RefDecoration {
        state: if terminal {
            BoardLaneRefState::Terminal
        } else {
            BoardLaneRefState::Pending
        },
        terminal_at_ms: if terminal { terminal_at_ms } else { None },
        agent_id: Some(id),
        display_name: Some(display_name),
        ..RefDecoration::unknown()
    })
}
