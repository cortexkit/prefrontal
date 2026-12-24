//! Program admission is per journal generation, not per shared plan body.

use std::collections::BTreeSet;

use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{
    content, encode, error, journal, optional_json, state, BoundHead, HeadState, PreparedPlan,
};
use crate::{runner_head::RunnerHeadBinding, AlfonsoCoreStore, CoreStoreError};

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RouteProjection {
    pub selected_groups: BTreeSet<String>,
    pub unticked_tools: BTreeSet<String>,
    pub head_program_tools: bool,
    pub protected: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum PlanRoutes {
    #[default]
    Unmarked,
    Legacy,
    Protected(Option<RouteProjection>),
    Projected(Option<RouteProjection>),
}

/// A plan with the routes and generation it was accepted under. `generation` is
/// 0 when only the binding's own plan is known.
#[derive(Debug, Clone, PartialEq)]
pub struct HeadProgramPlan {
    pub generation: i64,
    /// Without the texts of its message templates, which are stored apart. So
    /// `identity` can't be computed from it.
    pub plan: Value,
    /// The identity of the plan as the runner received it.
    pub identity: String,
    pub routes: PlanRoutes,
}

impl PlanRoutes {
    pub fn from_projection(projection: Option<RouteProjection>) -> Self {
        if projection.as_ref().is_some_and(|p| p.protected) {
            Self::Protected(projection)
        } else {
            Self::Projected(projection)
        }
    }

    fn stage(&self, conn: &Connection, agent: &str, generation: i64) -> rusqlite::Result<()> {
        let (mode, projection) = match self {
            Self::Unmarked | Self::Legacy => ("legacy", None),
            Self::Protected(projection) => ("protected", projection.as_ref()),
            Self::Projected(projection) => ("projected", projection.as_ref()),
        };
        let projection = projection.map(encode).transpose()?;
        conn.execute(
            "UPDATE runner_head_journal SET route_mode=?3,route_projection_json=?4
             WHERE agent_id=?1 AND generation=?2",
            params![agent, generation, mode, projection],
        )?;
        Ok(())
    }
}

fn read(conn: &Connection, agent: &str, generation: i64) -> rusqlite::Result<Option<PlanRoutes>> {
    conn.query_row(
        "SELECT route_marked,route_mode,route_projection_json FROM runner_head_journal
         WHERE agent_id=?1 AND generation=?2",
        params![agent, generation],
        |r| {
            if !r.get::<_, bool>(0)? {
                return Ok(PlanRoutes::Unmarked);
            }
            Ok(match r.get::<_, Option<String>>(1)?.as_deref() {
                Some("legacy") => PlanRoutes::Legacy,
                Some("protected") => PlanRoutes::Protected(optional_json(r, 2)?),
                _ => PlanRoutes::Projected(optional_json(r, 2)?),
            })
        },
    )
    .optional()
}

pub(super) fn stage(
    conn: &Connection,
    agent: &str,
    generation: i64,
    plan: &PreparedPlan,
) -> rusqlite::Result<()> {
    let routes = if plan.inherit_routes {
        accepted(conn, agent)?
    } else {
        PlanRoutes::from_projection(plan.route_projection.clone())
    };
    routes.stage(conn, agent, generation)
}

fn accepted(conn: &Connection, agent: &str) -> rusqlite::Result<PlanRoutes> {
    let generation = conn
        .query_row(
            "SELECT generation FROM runner_head_journal WHERE agent_id=?1 AND outcome='accepted'
             ORDER BY generation DESC LIMIT 1",
            [agent],
            |r| r.get(0),
        )
        .optional()?;
    Ok(match generation {
        Some(generation) => read(conn, agent, generation)?.unwrap_or(PlanRoutes::Projected(None)),
        None => PlanRoutes::Unmarked,
    })
}

pub(super) fn mark(conn: &Connection, agent: &str, generation: i64) -> rusqlite::Result<()> {
    conn.execute(
        "UPDATE runner_head_journal SET route_marked=1,route_mode=COALESCE(route_mode,'legacy')
         WHERE agent_id=?1 AND generation=?2",
        params![agent, generation],
    )?;
    Ok(())
}

impl AlfonsoCoreStore {
    pub fn accepted_head_routes(&self, agent: &str) -> Result<PlanRoutes, CoreStoreError> {
        self.with_read(|conn| accepted(conn, agent)).map_err(error)
    }

    /// Fetch the applied plan and its admission metadata from the same read snapshot.
    pub fn applied_head_route_plan(
        &self,
        binding: &RunnerHeadBinding,
    ) -> Result<(Value, PlanRoutes), CoreStoreError> {
        self.with_read(|conn| {
            let state = bound_state(conn, binding)?;
            applied(conn, binding, state.as_ref())
        })
        .map(|plan| (plan.plan, plan.routes))
        .map_err(error)
    }

    /// The plan this head's code programs follow: the newest one the model has
    /// been told about. That is the newest accepted plan still waiting to apply
    /// that the runner accepted with `notes_until_rebuild`, because the
    /// runner announces such a plan in a note while the cached prompt stays.
    /// It keeps counting when the runner is later asked to apply it sooner, and
    /// when a newer plan the model hasn't heard of waits on top of it.
    ///
    /// Without such a plan, or when the runner reports that applying it failed,
    /// programs follow the applied plan.
    ///
    /// A run already in progress when the plan is accepted can see the new tool
    /// list before its model reads the note, which comes at the start of the
    /// next run. That is harmless: the list is only what programs may call.
    pub fn head_program_plan(
        &self,
        binding: &RunnerHeadBinding,
    ) -> Result<HeadProgramPlan, CoreStoreError> {
        self.with_read(|conn| {
            let state = bound_state(conn, binding)?;
            if let Some(state) = &state {
                if let Some(plan) = announced(conn, &binding.agent_id, state)? {
                    return Ok(plan);
                }
            }
            applied(conn, binding, state.as_ref())
        })
        .map_err(error)
    }
}

fn bound_state(
    conn: &Connection,
    binding: &RunnerHeadBinding,
) -> rusqlite::Result<Option<HeadState>> {
    if !BoundHead::read(conn, &binding.agent_id)?
        .is_some_and(|head| !head.terminal && head.matches_plan(binding))
    {
        return Err(rusqlite::Error::QueryReturnedNoRows);
    }
    state::read(conn, &binding.agent_id)
}

fn applied(
    conn: &Connection,
    binding: &RunnerHeadBinding,
    state: Option<&HeadState>,
) -> rusqlite::Result<HeadProgramPlan> {
    let agent = &binding.agent_id;
    let Some(generation) = state.and_then(|state| state.applied_ref) else {
        return Ok(HeadProgramPlan {
            generation: 0,
            plan: binding.plan.clone(),
            identity: binding.plan_identity.clone(),
            routes: accepted(conn, agent)?,
        });
    };
    Ok(
        at_generation(conn, agent, generation)?.unwrap_or_else(|| HeadProgramPlan {
            generation: 0,
            plan: binding.plan.clone(),
            identity: binding.plan_identity.clone(),
            routes: PlanRoutes::Projected(None),
        }),
    )
}

fn announced(
    conn: &Connection,
    agent: &str,
    state: &HeadState,
) -> rusqlite::Result<Option<HeadProgramPlan>> {
    let Some(generation) =
        journal::newest_announced(conn, agent, state.observed_applied_generation())?
    else {
        return Ok(None);
    };
    if state
        .details
        .pending_failure
        .as_ref()
        .is_some_and(|failure| failure.generation == generation)
    {
        return Ok(None);
    }
    at_generation(conn, agent, generation)
}

/// `None` when the plan of that generation is no longer stored.
fn at_generation(
    conn: &Connection,
    agent: &str,
    generation: i64,
) -> rusqlite::Result<Option<HeadProgramPlan>> {
    let Some(key) = journal::plan_key(conn, agent, generation)? else {
        return Ok(None);
    };
    let Some((plan, identity)) = content::identified_body_in(conn, &key)? else {
        return Ok(None);
    };
    Ok(Some(HeadProgramPlan {
        generation,
        plan,
        identity,
        routes: read(conn, agent, generation)?.unwrap_or(PlanRoutes::Projected(None)),
    }))
}
