use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MoveHoldOwner {
    Person,
    Restart,
    Move,
    Replaced,
}

impl MoveHoldOwner {
    pub(super) fn as_str(self) -> &'static str {
        match self {
            Self::Person => "person",
            Self::Restart => "restart",
            Self::Move => "move",
            Self::Replaced => "replaced",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MoveHoldClaim {
    pub claim: MoveHoldOwner,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub until_ms: Option<i64>,
}

pub(crate) fn move_hold_claims(
    c: &Connection,
    agent: &str,
) -> rusqlite::Result<Vec<MoveHoldClaim>> {
    c.prepare_cached(
        "SELECT claim,until_ms FROM inbox_move_hold_claim WHERE agent_id=?1
         ORDER BY CASE claim WHEN 'person' THEN 0 WHEN 'restart' THEN 1 WHEN 'move' THEN 2 ELSE 3 END",
    )?
    .query_map([agent], |r| {
        let claim = match r.get::<_, String>(0)?.as_str() {
            "person" => MoveHoldOwner::Person,
            "restart" => MoveHoldOwner::Restart,
            "move" => MoveHoldOwner::Move,
            "replaced" => MoveHoldOwner::Replaced,
            _ => return Err(rusqlite::Error::InvalidQuery),
        };
        Ok(MoveHoldClaim {
            claim,
            until_ms: r.get(1)?,
        })
    })?
    .collect()
}

pub(super) fn set(
    c: &Connection,
    agent: &str,
    owner: MoveHoldOwner,
    until_ms: Option<i64>,
    now: i64,
) -> rusqlite::Result<Option<i64>> {
    let claim = owner.as_str();
    let previous = c
        .query_row(
            "SELECT until_ms FROM inbox_move_hold_claim WHERE agent_id=?1 AND claim=?2",
            params![agent, claim],
            |r| r.get::<_, Option<i64>>(0),
        )
        .optional()?
        .flatten();
    // The person's claim may travel. Preserve the beginning of the continuous
    // hold, even if a local claim started pausing the carried items first.
    // Each claim kind has its own row, so setting `set_at_ms` here records only
    // this claim's latest setting and never moves another kind's timestamp.
    c.execute(
        "INSERT INTO inbox_move_hold_claim(agent_id,claim,until_ms,created_at_ms,set_at_ms)
         VALUES (?1,?2,?3,coalesce((SELECT created_at_ms FROM inbox_dnd_layer
            WHERE layer='move_hold' AND agent_id=?1),?4),?4)
         ON CONFLICT(agent_id,claim) DO UPDATE SET until_ms=excluded.until_ms,
            set_at_ms=excluded.set_at_ms",
        params![agent, claim, until_ms, now],
    )?;
    Ok(previous)
}

pub(super) fn deadline(claims: &[MoveHoldClaim]) -> Option<i64> {
    let mut latest = None;
    for claim in claims {
        latest = latest.max(Some(claim.until_ms?));
    }
    latest
}
