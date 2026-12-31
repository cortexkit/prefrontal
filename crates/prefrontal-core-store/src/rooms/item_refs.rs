//! Completes the refs of board waits. A Fonso names a board item by the item's id
//! alone, or, for a Fonso on another computer, as `<name>/<item id>`. Stored links
//! are always `<agent id>/<item id>`.

use super::*;

/// Put the agent ids into a ref that names a peer or a board item another way.
pub(super) fn full_ref(conn: &Connection, reference: &str) -> rusqlite::Result<String> {
    if let Some(peer) = reference.strip_prefix("peer:") {
        return Ok(format!("peer:{}", resolve_board_peer_id(conn, peer)?));
    }
    if let Some(link) = reference.strip_prefix("item:") {
        return Ok(format!("item:{}", full_link(conn, link)?));
    }
    Ok(reference.to_owned())
}

/// Complete the link of an `item:` ref. A link that names its board in a way this
/// store doesn't know stays as it is, and the caller refuses it.
pub(super) fn full_link(conn: &Connection, link: &str) -> rusqlite::Result<String> {
    if let Some((owner, item)) = link.split_once('/') {
        return Ok(match resolve_board_peer_id(conn, owner) {
            Ok(agent) => format!("{agent}/{item}"),
            Err(error) if err(&error).code == RoomStoreErrorCode::Validation => link.to_owned(),
            Err(error) => return Err(error),
        });
    }
    // The key of the table starts with the agent, so this is one lookup per Fonso.
    let owners = conn
        .prepare_cached(
            "SELECT item.agent FROM agent CROSS JOIN board_item item
             WHERE item.agent = agent.agent_id AND item.id = ?1 LIMIT 3",
        )?
        .query_map([link], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    match owners.as_slice() {
        [agent] => Ok(format!("{agent}/{link}")),
        [] => sql_bail(
            RoomStoreErrorCode::Validation,
            format!("no board on this computer has the item {link:?}. Copy the id from the message or board that named it. For an item of a Fonso on another computer, write item:<the Fonso's name>/<item id>."),
        ),
        _ => sql_bail(
            RoomStoreErrorCode::Validation,
            format!("more than one board has an item {link:?}; write item:<the Fonso's name>/<item id>"),
        ),
    }
}
