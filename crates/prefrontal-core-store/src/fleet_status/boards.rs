use std::collections::{BTreeMap, BTreeSet};

use prefrontal_core::rooms::{types::RoomIdentity, BoardLaneItemState};
use rusqlite::Connection;

use super::{
    read_heads, FleetAgent, FleetBoardLanes, FleetBoardPart, FleetGroup, FleetGroupFailure,
    FleetLaneSummary,
};
use crate::board_generations::{agent_generations, AgentGenerations};
use crate::board_records;
use crate::rooms::on_user_waits::OnUserWaits;

/// Identifies the inputs behind the held fleet board summaries.
#[derive(Debug)]
pub struct FleetBoardStamp {
    generations: AgentGenerations,
    on_user: OnUserWaits,
    local_boards: BTreeSet<String>,
}

#[derive(Default)]
pub(super) struct BoardRead {
    pub(super) rebuilt: BTreeMap<String, FleetBoardPart>,
    pub(super) reused: BTreeSet<String>,
    pub(super) stamp: Option<FleetBoardStamp>,
}

pub(super) fn read(
    c: &Connection,
    agents: &[FleetAgent],
    failures: &mut Vec<FleetGroupFailure>,
    held: Option<&FleetBoardStamp>,
) -> rusqlite::Result<BoardRead> {
    if agents.is_empty() {
        return Ok(BoardRead::default());
    }
    let on_user = OnUserWaits::load(c)?;
    let local_boards = local_boards_in(c)?;
    let generations = agent_generations(c)?;
    let mut reused = BTreeSet::new();
    // A non-local commit can race a board wake and already be visible in
    // this snapshot. Neither the kept-ask set nor item-target visibility is
    // established by matching the fleet roster and owner generations alone.
    if let (Some(held), Some(current)) = (held, &generations) {
        if held.generations.incarnation == current.incarnation
            && held.on_user == on_user
            && held.local_boards == local_boards
        {
            for agent in agents {
                let id = &agent.agent_id;
                if current
                    .by_agent
                    .get(id)
                    .is_some_and(|generation| held.generations.by_agent.get(id) == Some(generation))
                {
                    reused.insert(id.clone());
                }
            }
        }
    }
    let rebuilt = read_heads(agents, FleetGroup::Board, failures, |agents| {
        agents
            .iter()
            .filter(|agent| !reused.contains(&agent.agent_id))
            .map(|agent| {
                let id = &agent.agent_id;
                Ok((
                    id.clone(),
                    board_in(c, agent, &on_user, local_boards.contains(id))?,
                ))
            })
            .collect()
    })?;
    let stamp = generations.map(|mut generations| {
        // A failed or missing board must be attempted again, even if its generation did not move.
        generations
            .by_agent
            .retain(|agent, _| reused.contains(agent) || rebuilt.contains_key(agent));
        FleetBoardStamp {
            generations,
            on_user,
            local_boards,
        }
    });
    Ok(BoardRead {
        rebuilt,
        reused,
        stamp,
    })
}

fn local_boards_in(c: &Connection) -> rusqlite::Result<BTreeSet<String>> {
    // Same visibility rule as board_resides_locally, read once for the pass.
    c.prepare_cached(
        "SELECT a.agent_id FROM agent a JOIN machine_binding m
         ON m.machine_id = a.residence_machine_id WHERE m.binding_kind = 'local'",
    )?
    .query_map([], |r| r.get(0))?
    .collect()
}

fn board_in(
    c: &Connection,
    agent: &FleetAgent,
    on_user: &OnUserWaits,
    local: bool,
) -> rusqlite::Result<FleetBoardPart> {
    let status = match (&agent.harness, &agent.session) {
        (Some(harness), Some(session)) => crate::rooms::fleet_board_status_for_agent(
            c,
            &agent.agent_id,
            &RoomIdentity::new(harness, session),
        )?,
        _ => None,
    };
    Ok(FleetBoardPart {
        status,
        lanes: board_lanes_in(c, &agent.agent_id, on_user, local)?,
    })
}

/// Summarize typed lanes without building generated ask and work cards.
fn board_lanes_in(
    c: &Connection,
    agent: &str,
    on_user: &OnUserWaits,
    local: bool,
) -> rusqlite::Result<FleetBoardLanes> {
    let mut lanes = board_records::list_live_lanes(c, agent)?;
    lanes.sort_by(|a, b| {
        b.updated_at
            .cmp(&a.updated_at)
            .then_with(|| a.id.cmp(&b.id))
    });
    let mut summaries = Vec::with_capacity(lanes.len());
    for lane in lanes {
        let mut summary = FleetLaneSummary {
            lane_id: lane.id,
            title: lane.title,
            pending: 0,
            active: 0,
            blocked: 0,
            done: 0,
            on_user: 0,
        };
        for (state, reference) in
            board_records::list_live_item_summary_inputs(c, agent, &summary.lane_id)?
        {
            match state {
                BoardLaneItemState::Pending => summary.pending += 1,
                BoardLaneItemState::Active => summary.active += 1,
                BoardLaneItemState::Blocked => {
                    summary.blocked += 1;
                    summary.on_user +=
                        i64::from(wait_is_on_user(c, agent, reference, on_user, local)?);
                }
                BoardLaneItemState::Done => summary.done += 1,
            }
        }
        summaries.push(summary);
    }
    summaries.sort_by_key(|lane| lane.on_user == 0);
    let truncated = summaries.len() > 20;
    summaries.truncate(20);
    Ok(FleetBoardLanes {
        lanes: summaries,
        truncated,
    })
}

fn wait_is_on_user(
    c: &Connection,
    agent: &str,
    mut reference: Option<String>,
    on_user: &OnUserWaits,
    local: bool,
) -> rusqlite::Result<bool> {
    let mut seen = BTreeSet::new();
    for _ in 0..8 {
        if on_user.includes(reference.as_deref()) {
            return Ok(true);
        }
        let Some(link) = reference
            .take()
            .and_then(|r| r.starts_with("item:").then_some(r))
        else {
            break;
        };
        if !local || seen.contains(&link) {
            break;
        }
        reference = board_records::local_blocked_wait_ref(c, agent, &link["item:".len()..])?;
        if reference.is_none() {
            break;
        }
        seen.insert(link);
    }
    Ok(false)
}

#[cfg(test)]
mod tests;
