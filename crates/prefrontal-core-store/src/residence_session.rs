//! One shared residence-session extractor for every registry reader.
//!
//! The registry residence address is a JSON object whose `session` key names
//! the live head session. Several readers parsed that key independently and
//! disagreed: some filtered empty sessions, some did not, and some required
//! the residence to be Live while others read it for display. Every caller
//! now uses one of the two entry points below, so the rules cannot drift
//! apart again:
//! - [`residence_session_for_display`] reads the session for display surfaces
//!   (fleet overviews, peer rosters). It does not require a Live residence.
//! - [`residence_session_when_live`] reads the session for delivery and
//!   authority (browser relay admission, wake delivery routing, status
//!   publication). It additionally requires the residence state to be Live.
//!   Sends and accepts use the display entry and enforce liveness when they
//!   deliver or claim: a message to a moving agent waits and delivers when it
//!   is Live again instead of refusing the send.
//!
//! An empty or whitespace-only session is never a session, on either entry
//! point: a blank address must read as absent rather than as a session that
//! happens to match an empty lookup.

use std::{
    collections::HashMap,
    hash::{DefaultHasher, Hash, Hasher},
    sync::{Mutex, OnceLock},
};

use prefrontal_core::{held_memory, rooms::RoomIdentity};
use rusqlite::{params, Connection};
use serde_json::Value;

use crate::agent_registry::{
    load_board_agent, prepare_identity_cover, validate_agent_row, validate_residence_address,
    AgentRegistryError, AgentResidence, AgentRole, AgentRow, ResidenceHarness, ResidenceState,
    FIND_LIVE_AGENT_BY_RESIDENCE_SESSION_SQL,
};

type BadResidences = HashMap<(String, String), u64>;
static WARNED_BAD_RESIDENCES: OnceLock<Mutex<BadResidences>> = OnceLock::new();

fn residence_key(conn: &Connection, agent: &str) -> (String, String) {
    (conn.path().unwrap_or_default().into(), agent.into())
}

fn clear_residence_warning(conn: &Connection, agent: &str) {
    if let Some(warnings) = WARNED_BAD_RESIDENCES.get() {
        let mut warnings = warnings.lock().expect("bad residence warnings poisoned");
        if !warnings.is_empty() {
            warnings.remove(&residence_key(conn, agent));
        }
    }
}

/// All residence readers share a warning per stored address and epoch, even
/// when a scheduler pass and a board read discover the same row concurrently.
fn warn_bad_residence(
    conn: &Connection,
    agent: &str,
    harness: &str,
    address: &str,
    epoch: i64,
    reason: &AgentRegistryError,
) {
    let mut hash = DefaultHasher::new();
    (harness, address, epoch).hash(&mut hash);
    let stamp = hash.finish();
    let previous = held_memory::once("store.bad_residence_warnings", &WARNED_BAD_RESIDENCES)
        .lock()
        .expect("bad residence warnings poisoned")
        .insert(residence_key(conn, agent), stamp);
    if previous != Some(stamp) {
        tracing::warn!(agent_id=%agent, %reason, "this agent's stored residence can't be read, so prefrontal skips it: its deliveries stay pending, and every other agent's deliveries continue");
    }
}

pub(crate) fn readable_address(
    conn: &Connection,
    agent: &str,
    harness: &str,
    address: &str,
    epoch: i64,
) -> bool {
    let Some(kind) = ResidenceHarness::parse(harness) else {
        return false;
    };
    if let Err(reason) = validate_residence_address(kind, address) {
        warn_bad_residence(conn, agent, harness, address, epoch, &reason);
        return false;
    }
    clear_residence_warning(conn, agent);
    true
}

pub(crate) fn readable_agents(
    conn: &Connection,
    rows: Vec<AgentRow>,
) -> Result<Vec<AgentRow>, AgentRegistryError> {
    let mut readable = Vec::with_capacity(rows.len());
    for row in rows {
        match (validate_agent_row(&row), &row.residence) {
            (Ok(()), _) => {
                clear_residence_warning(conn, &row.agent_id);
                readable.push(row);
            }
            (Err(reason @ AgentRegistryError::InvalidResidence { .. }), Some(residence)) => {
                warn_bad_residence(
                    conn,
                    &row.agent_id,
                    residence.harness.as_str(),
                    &residence.address_json,
                    residence.epoch,
                    &reason,
                );
            }
            (Err(error), _) => return Err(error),
        }
    }
    Ok(readable)
}

/// Board functions addressing several agents ignore just the unreadable board
/// owner. The caller still decides whether an absent owner is an error.
pub(crate) fn board_residence(
    conn: &Connection,
    agent: &str,
) -> rusqlite::Result<Option<(String, String)>> {
    use rusqlite::OptionalExtension;

    let residence: Option<(String, String, i64)> = conn
        .query_row(
            "SELECT residence_harness,residence_address_json,residence_epoch FROM agent
             WHERE agent_id=?1 AND residence_harness IS NOT NULL AND residence_address_json IS NOT NULL",
            [agent],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()?;
    Ok(residence.and_then(|(harness, address, epoch)| {
        board_session(conn, agent, &harness, &address, epoch).map(|session| (harness, session))
    }))
}

pub(crate) fn board_head(conn: &Connection, agent: &str) -> rusqlite::Result<Option<RoomIdentity>> {
    let Some((harness, session)) = board_residence(conn, agent)? else {
        return Ok(None);
    };
    Ok(
        (primary_board_agent_at_conn(conn, &harness, &session)?.as_deref() == Some(agent))
            .then(|| RoomIdentity::new(harness, session)),
    )
}

pub(crate) fn local_board_residence(
    conn: &Connection,
    agent: &str,
) -> rusqlite::Result<Option<(String, String)>> {
    if board_resides_locally(conn, agent)? {
        board_residence(conn, agent)
    } else {
        Ok(None)
    }
}

pub(crate) fn board_resides_locally(conn: &Connection, agent: &str) -> rusqlite::Result<bool> {
    conn.prepare_cached(
        "SELECT EXISTS (SELECT 1 FROM agent a JOIN machine_binding m
             ON m.machine_id = a.residence_machine_id
             WHERE a.agent_id = ?1 AND m.binding_kind = 'local')",
    )?
    .query_row([agent], |row| row.get(0))
}

// Seek by residence session first, then check terminal_reason in the index
// rather than fetching the replica row and walking its avatar genome.
pub(crate) const LIVE_BOARD_SESSION_AGENTS_SQL: &str = "SELECT d.agent_id FROM agent_residence d
    CROSS JOIN agent_identity_replica_agent AS a INDEXED BY replica_agent_list_cover ON a.agent_id=d.agent_id
    WHERE a.terminal_reason IS NULL AND d.residence_harness=?1
      AND json_extract(d.residence_address_json, '$.session')=?2
    ORDER BY d.agent_id LIMIT 2";

/// Return the primary owner's identity, not just whether this session is primary.
/// After an agent is deleted or merged, another Head can use its harness and session.
pub(crate) fn primary_board_agent_at_conn(
    conn: &Connection,
    harness: &str,
    session: &str,
) -> rusqlite::Result<Option<String>> {
    if ResidenceHarness::parse(harness).is_none() || session.is_empty() {
        return Ok(None);
    }
    let agents = prepare_identity_cover(
        conn,
        LIVE_BOARD_SESSION_AGENTS_SQL,
        FIND_LIVE_AGENT_BY_RESIDENCE_SESSION_SQL,
    )?
    .query_map(params![harness, session], |row| row.get::<_, String>(0))?
    .collect::<rusqlite::Result<Vec<_>>>()?;
    let [agent_id] = agents.as_slice() else {
        return Ok(None);
    };
    let Some(agent) = load_board_agent(conn, agent_id)? else {
        return Ok(None);
    };
    validate_agent_row(&agent)
        .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
    if !matches!(
        agent.role,
        AgentRole::Head | AgentRole::WorkspaceHead | AgentRole::Hiree
    ) {
        return Ok(None);
    }
    let managed: bool = conn
        .prepare_cached("SELECT EXISTS(SELECT 1 FROM manager_task WHERE session_id=?1)")?
        .query_row([session], |row| row.get(0))?;
    Ok((!managed).then_some(agent.agent_id))
}

pub(crate) fn board_session(
    conn: &Connection,
    agent: &str,
    harness: &str,
    address: &str,
    epoch: i64,
) -> Option<String> {
    if !readable_address(conn, agent, harness, address, epoch) {
        return None;
    }
    address_session_text(address)
}

/// The session named by a residence for display surfaces (fleet overviews,
/// peer rosters), trimmed. Empty or whitespace-only text reads as absent.
/// Liveness is not checked: use only for display, never to authorize or
/// deliver.
pub fn residence_session_for_display(residence: &AgentResidence) -> Option<String> {
    address_session_text(&residence.address_json)
}

/// The session named by `address_json`'s canonical `session` key, trimmed,
/// and only when the residence is Live. Empty or whitespace-only text reads
/// as absent. Use for delivery and authority; display readers that must show
/// non-live rows use [`residence_session_for_display`].
pub fn residence_session_when_live(residence: &AgentResidence) -> Option<String> {
    if residence.state != ResidenceState::Live {
        return None;
    }
    address_session_text(&residence.address_json)
}

/// The session named by a raw residence `address_json`, trimmed. Empty or
/// whitespace-only text reads as absent. This is the shared primitive both
/// residence entry points build on; the fleet read uses it directly because
/// it joins address strings without holding residence rows. Display
/// semantics: liveness is not checked.
pub fn address_session_text(address_json: &str) -> Option<String> {
    serde_json::from_str::<Value>(address_json)
        .ok()
        .as_ref()
        .and_then(address_value_session)
}

/// The session named by an already-parsed address object (inbox attempt and
/// target addresses), trimmed. Empty or whitespace-only text reads as absent.
/// Address-level display semantics: these addresses were resolved when the
/// attempt or target was created, and liveness is enforced by the claim
/// layer, not the parse.
pub fn address_value_session(address: &Value) -> Option<String> {
    address
        .get("session")?
        .as_str()
        .map(str::trim)
        .filter(|session| !session.is_empty())
        .map(str::to_owned)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent_registry::ResidenceHarness;

    fn residence(state: ResidenceState, address_json: &str) -> AgentResidence {
        AgentResidence {
            machine_id: "machine-test".to_owned(),
            harness: ResidenceHarness::OpenCode,
            address_json: address_json.to_owned(),
            epoch: 1,
            state,
        }
    }

    #[test]
    fn agent_registry_rejects_duplicate_opencode_session_keys() {
        // SQLite locates the first key, while a JSON Value retains the last.
        let address =
            r#"{"server":"local","session":"ses_first","\u0073ession":"ses_last","version":1}"#;
        assert!(validate_residence_address(ResidenceHarness::OpenCode, address).is_err());
    }

    #[test]
    fn display_reads_any_liveness_but_never_a_blank_session() {
        let live = residence(
            ResidenceState::Live,
            r#"{"server":"local","session":"ses_display","version":1}"#,
        );
        assert_eq!(
            residence_session_for_display(&live),
            Some("ses_display".to_owned())
        );
        let migrating = residence(
            ResidenceState::Migrating,
            r#"{"server":"local","session":"ses_moving","version":1}"#,
        );
        assert_eq!(
            residence_session_for_display(&migrating),
            Some("ses_moving".to_owned())
        );
        for blank in ["", "   "] {
            let address = format!(r#"{{"server":"local","session":"{blank}","version":1}}"#);
            assert_eq!(
                residence_session_for_display(&residence(ResidenceState::Live, &address)),
                None,
                "blank session reads as absent for display"
            );
        }
        let missing = residence(ResidenceState::Live, r#"{"server":"local","version":1}"#);
        assert_eq!(residence_session_for_display(&missing), None);
        // The legacy `session_id` spelling no writer produces is not a session.
        let legacy = residence(
            ResidenceState::Live,
            r#"{"server":"local","session_id":"ses_legacy","version":1}"#,
        );
        assert_eq!(residence_session_for_display(&legacy), None);
        assert_eq!(residence_session_when_live(&legacy), None);
    }

    #[test]
    fn live_entry_requires_a_live_residence_and_a_non_blank_session() {
        let live = residence(
            ResidenceState::Live,
            r#"{"server":"local","session":"ses_live","version":1}"#,
        );
        assert_eq!(
            residence_session_when_live(&live),
            Some("ses_live".to_owned())
        );
        let migrating = residence(
            ResidenceState::Migrating,
            r#"{"server":"local","session":"ses_moving","version":1}"#,
        );
        assert_eq!(residence_session_when_live(&migrating), None);
        let blank = residence(
            ResidenceState::Live,
            r#"{"server":"local","session":"  ","version":1}"#,
        );
        assert_eq!(residence_session_when_live(&blank), None);
    }
}
