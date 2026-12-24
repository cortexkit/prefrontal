//! Read agent-keyed boards, with session projections only for the current head.

use super::*;
use crate::board_records::{self as records, Board, Change, SubjectKind};
use serde::{Deserialize, Serialize};
use std::sync::Mutex;

#[cfg(test)]
mod cover_tests;
mod flight;
pub mod reports_check_in;
#[cfg(test)]
mod tests;
mod waits;
#[path = "flow_board_sink/waits_on_me.rs"]
mod waits_on_me;
pub(super) use waits::present_item_ref;
#[cfg(any(test, feature = "test-support"))]
pub(super) use waits::project_wait;

#[derive(Default)]
pub(crate) struct AgentBoardCache {
    entries: Mutex<HashMap<String, Arc<CachedBoardState>>>,
    renders: flight::Renders,
}

prefrontal_core::held_bytes!(CachedBoardState {
    marker,
    version,
    reply
});
prefrontal_core::held_bytes!(super::CachedRoomSnapshot { snapshot });

impl AgentBoardCache {
    /// `renders` holds a slot only while a caller waits for that render.
    pub(crate) fn held_memory(&self, report: &mut prefrontal_core::held_memory::HeldReport) {
        report.collection("store.agent_boards", &self.entries);
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentBoardState {
    pub agent_id: String,
    pub vocabulary: String,
    pub served_seq: i64,
    pub version: String,
    pub lane_blocks: Vec<BoardLaneElement>,
    pub blocks: Vec<LiveBoardBlock>,
    pub served_blocks: i64,
    pub total_blocks: i64,
    pub health: BoardHealthBlock,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub work_summary: Option<BoardWorkSummary>,
}

#[derive(Debug, Serialize)]
#[serde(untagged)]
pub enum AgentBoardStateReply {
    #[serde(rename_all = "camelCase")]
    Unchanged {
        agent_id: String,
        unchanged: bool,
        version: String,
    },
    State(AgentBoardState),
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentBoardHealth {
    pub agent_id: String,
    pub head_seq: i64,
    pub human_seen_seq: i64,
    pub open_asks: Vec<BoardOpenAsk>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub health_block: Option<Value>,
}

#[derive(Default)]
pub struct BoardNoticeWaiters {
    pub direct: Vec<(String, String)>,
    pub indirect_count: usize,
}

impl AgentBoardState {
    fn fingerprint(&self) -> rusqlite::Result<String> {
        let mut stable = self.clone();
        for block in &mut stable.blocks {
            if block.kind == "ask" {
                if let Some(props) = block.props.as_object_mut() {
                    props.remove("ageMs");
                }
            }
        }
        for lane in &mut stable.lane_blocks {
            if let BoardLaneElement::Lane(lane) = lane {
                for wait in lane.items.iter_mut().filter_map(|item| item.wait.as_mut()) {
                    wait.rotten = false;
                }
            }
        }
        let mut stable = serde_json::to_value(stable).map_err(json_err)?;
        stable.as_object_mut().unwrap().remove("version");
        crate::board_versions::rendered_version(&stable)
    }
}

impl AlfonsoCoreStore {
    /// Resolve only the named head's live board. Do not search other boards
    /// for items that happen to carry the same wait reference.
    pub fn board_waiting_items(
        &self,
        owner: &RoomIdentity,
        references: &[String],
    ) -> Result<BoardNoticeWaiters, RoomStoreError> {
        self.with_read(|conn| {
            let Some(agent) = crate::residence_session::primary_board_agent_at_conn(
                conn,
                &owner.harness,
                &owner.session_id,
            )?
            else {
                return Ok(BoardNoticeWaiters::default());
            };
            let mut work_items = BTreeSet::new();
            for id in references.iter().filter_map(|r| r.strip_prefix("work:")) {
                if let Some(item) = work_wait_item_id(conn, id)? {
                    work_items.insert(item);
                }
            }
            let mut projection = waits::LaneRender::new(
                conn,
                &agent,
                Some(owner),
                now_ms(),
                self.board_decision_wait_delay_ms(),
            )?;
            let mut matches = BoardNoticeWaiters::default();
            let mut lanes = records::list_live_lanes(conn, &agent)?;
            lanes.sort_by(|a, b| a.id.cmp(&b.id));
            for lane in lanes {
                for item in projection.items(&lane)? {
                    let Some(wait) = item
                        .wait
                        .filter(|_| item.state == BoardLaneItemState::Blocked)
                    else {
                        continue;
                    };
                    let Some(reference) = wait.r#ref else {
                        continue;
                    };
                    let matched = if let Some(id) = reference.strip_prefix("work:") {
                        wait.ref_state == BoardLaneRefState::Terminal
                            && work_wait_item_id(conn, id)?
                                .is_some_and(|item| work_items.contains(&item))
                    } else {
                        references.contains(&reference)
                    };
                    if matched {
                        // The projection shows the effective blocker; a via hop
                        // means the item still waits on another board item.
                        if wait.via.is_some() {
                            matches.indirect_count += 1;
                        } else {
                            matches.direct.push((lane.title.clone(), item.text));
                        }
                    }
                }
            }
            Ok(matches)
        })
        .map_err(err)
    }

    /// Advance only the human seen cursor, without changing the board's version.
    pub fn board_agent_ack(&self, agent: &str, seq: i64) -> Result<i64, RoomStoreError> {
        if seq < 0 {
            return Err(room_error(
                RoomStoreErrorCode::InvalidRequest,
                "seq must be nonnegative",
            ));
        }
        self.with_conn(|conn| {
            let tx = rusqlite::Transaction::new_unchecked(
                conn,
                rusqlite::TransactionBehavior::Immediate,
            )?;
            let target = seq.min(require_board_agent(&tx, agent)?.op_seq);
            if target > 0 {
                tx.execute(
                    "INSERT INTO board_seen (agent, seen_seq) VALUES (?1, ?2)
                     ON CONFLICT (agent) DO UPDATE SET seen_seq = excluded.seen_seq
                     WHERE excluded.seen_seq > board_seen.seen_seq",
                    params![agent, target],
                )?;
            }
            let seen = board_seen_seq(&tx, agent)?;
            tx.commit()?;
            Ok(seen)
        })
        .map_err(err)
    }

    pub fn board_agent_state(
        &self,
        agent: &str,
        input: &BoardStateInput,
    ) -> Result<AgentBoardStateReply, RoomStoreError> {
        let entry = self.read_agent_board(|conn, delay, pending| {
            self.agent_board_entry(conn, agent, input.include_retired, delay, pending)
        })?;
        if input.if_version.as_deref() == Some(&entry.version) {
            return Ok(AgentBoardStateReply::Unchanged {
                agent_id: agent.into(),
                unchanged: true,
                version: entry.version.clone(),
            });
        }
        agent_state_at(&entry, input.now.unwrap_or_else(now_ms))
            .map(AgentBoardStateReply::State)
            .map_err(err)
    }

    /// Read the board and change-feed cursor from the same committed snapshot.
    pub fn board_agent_state_with_change_seq(
        &self,
        agent: &str,
        now: i64,
    ) -> Result<(i64, AgentBoardState), RoomStoreError> {
        self.read_agent_board(|conn, delay, pending| {
            self.agent_board_snapshot(conn, agent, now, delay, pending)
        })
    }

    fn agent_board_snapshot<'a>(
        &'a self,
        conn: &Connection,
        agent: &str,
        now: i64,
        delay: i64,
        pending: &mut PendingEntries<'a>,
    ) -> rusqlite::Result<(i64, AgentBoardState)> {
        let seq = conn.query_row(
            "SELECT COALESCE((SELECT seq FROM board_change_seq WHERE agent_id=?1),0)",
            [agent],
            |row| row.get(0),
        )?;
        let entry = self.agent_board_entry(conn, agent, false, delay, pending)?;
        Ok((seq, agent_state_at(&entry, now)?))
    }

    pub fn read_flow_board_with_authority(
        &self,
        _stamp: &crate::flow_install::FlowBoardStamp,
        agent: &str,
        now: i64,
        _authority: crate::flow_install::FlowSinkAuthority<'_>,
    ) -> Result<(Value, Option<String>), FlowBoardStoreError> {
        if self.is_read_only() {
            return Err(FlowBoardStoreError::Storage(crate::CoreStoreError::new(
                "board reads require the writable authority store".into(),
            )));
        }
        let delay = self.board_decision_wait_delay_ms();
        let mut pending = PendingEntries::new();
        let reply = self.with_flow_board_read(|conn| {
            let name: Option<String> = conn
                .query_row(
                    "SELECT NULLIF(name, '') FROM agent WHERE agent_id = ?1 AND terminal_reason IS NULL",
                    [&agent],
                    |row| row.get(0),
                )
                .optional()?
                .flatten();
            let (_, mut state) = self.agent_board_snapshot(conn, &agent, now, delay, &mut pending)
                .map_err(|error| {
                    if err(&error).code == RoomStoreErrorCode::NotFound {
                        flow_board_refuse("board_read_target_not_granted")
                    } else {
                        error
                    }
                })?;
            // Keep the native live lanes as rendered, including done items: a
            // lane can stay live after its last item is finished. Other board
            // blocks can crowd lanes out of a flow's byte-limited reply.
            state.blocks.retain(|block| block.lane == BoardLane::Status);
            state.served_blocks = state.blocks.len() as i64;
            state.total_blocks = state.served_blocks;
            state.work_summary = None;
            let board = serde_json::to_value(state);
            Ok((board.map_err(json_err)?, name))
        });
        if !pending.is_empty() {
            self.publish_agent_board_entries(pending);
        }
        reply
    }

    pub fn board_agent_versions(
        &self,
        agents: &[&str],
    ) -> Result<Vec<Result<String, RoomStoreError>>, RoomStoreError> {
        self.agent_versions_in_snapshot(agents, |_| {})
    }

    /// As with the room-backed watch, an untargeted watch lists initialized live boards.
    pub fn board_agent_watch_ids(&self) -> Result<Vec<String>, RoomStoreError> {
        self.with_read(initialized_board_agents).map_err(err)
    }

    /// Read only the generation keys a board watch uses to decide which
    /// entries need rendering, without loading any board projections.
    pub fn board_agent_watch_generations(
        &self,
        requested: Option<&[String]>,
    ) -> Result<Vec<(String, Option<String>)>, RoomStoreError> {
        self.with_read(|conn| {
            let initialized;
            let agents = match requested {
                Some(agents) => agents,
                None => {
                    initialized = initialized_board_agents(conn)?;
                    &initialized
                }
            };
            agents
                .iter()
                .map(|agent| {
                    let key = crate::board_generations::agent_validator(conn, agent)?;
                    Ok((agent.clone(), key))
                })
                .collect()
        })
        .map_err(err)
    }

    fn agent_versions_in_snapshot(
        &self,
        agents: &[&str],
        mut after_entry: impl FnMut(usize),
    ) -> Result<Vec<Result<String, RoomStoreError>>, RoomStoreError> {
        self.read_agent_board(|conn, delay, pending| {
            Ok(agents
                .iter()
                .enumerate()
                .map(|(index, agent)| {
                    let version = self
                        .agent_board_entry(conn, agent, false, delay, pending)
                        .map(|entry| entry.version.clone())
                        .map_err(err);
                    after_entry(index);
                    version
                })
                .collect())
        })
    }

    pub fn board_agent_health(&self, agent: &str) -> Result<AgentBoardHealth, RoomStoreError> {
        self.with_read(|conn| {
            let board = require_board_agent(conn, agent)?;
            let human_seen_seq = board_seen_seq(conn, agent)?;
            let head = crate::residence_session::board_head(conn, agent)?;
            let open_asks = match head {
                Some(head) => open_head_asks(conn, &head.session_id)?,
                None => Vec::new(),
            };
            Ok(AgentBoardHealth {
                agent_id: agent.into(),
                head_seq: board.op_seq,
                human_seen_seq,
                open_asks,
                health_block: board.health_present.then(|| health_props(&board)),
            })
        })
        .map_err(err)
    }

    pub fn board_agent_detail(
        &self,
        agent: &str,
        input: &BoardDetailInput,
    ) -> Result<BoardDetailOutcome, RoomStoreError> {
        self.with_read(|conn| {
            require_board_agent(conn, agent)?;
            agent_detail(
                conn,
                agent,
                input,
                now_ms(),
                self.board_decision_wait_delay_ms(),
                &self.fleet_board_waits,
            )
        })
        .map_err(err)
    }

    pub fn board_agent_show(
        &self,
        owner: &RoomIdentity,
        now: i64,
    ) -> Result<AgentBoardState, RoomStoreError> {
        let entry = self.read_agent_board(|conn, delay, pending| {
            let agent = board_owner::require_head(conn, owner)?;
            self.agent_board_entry(conn, &agent, false, delay, pending)
        })?;
        agent_state_at(&entry, now).map_err(err)
    }

    pub fn board_agent_show_detail(
        &self,
        owner: &RoomIdentity,
        input: &BoardDetailInput,
        now: i64,
    ) -> Result<BoardDetailOutcome, RoomStoreError> {
        self.with_read(|conn| {
            let agent = board_owner::require_head(conn, owner)?;
            agent_detail(
                conn,
                &agent,
                input,
                now,
                self.board_decision_wait_delay_ms(),
                &self.fleet_board_waits,
            )
        })
        .map_err(err)
    }

    fn read_agent_board<'a, T>(
        &'a self,
        read: impl FnOnce(&Connection, i64, &mut PendingEntries<'a>) -> rusqlite::Result<T>,
    ) -> Result<T, RoomStoreError> {
        let delay = self.board_decision_wait_delay_ms();
        let mut pending = PendingEntries::new();
        let reply = self
            .with_read(|conn| read(conn, delay, &mut pending))
            .map_err(err)?;
        if !pending.is_empty() {
            self.publish_agent_board_entries(pending);
        }
        Ok(reply)
    }

    fn publish_agent_board_entries(&self, pending: PendingEntries<'_>) {
        // Cache publication must not replace a newer entry when an older read
        // finishes late. Lock before establishing the fresh snapshot so that
        // no other publisher can install an entry between validation and insert.
        // Publication is optional; a failed recheck cannot invalidate the reply.
        let delay = self.board_decision_wait_delay_ms();
        let _ = self.with_read(|conn| {
            let mut cache = self.agent_board_state_cache.entries.lock().unwrap();
            for (agent, (entry, _flight)) in pending {
                if agent_marker(conn, &agent, delay)?.as_deref() == Some(&entry.marker) {
                    retain_board_state(&mut cache, agent, entry);
                }
            }
            Ok(())
        });
    }

    fn agent_board_entry<'a>(
        &'a self,
        conn: &Connection,
        agent: &str,
        include_retired: bool,
        delay: i64,
        pending: &mut PendingEntries<'a>,
    ) -> rusqlite::Result<Arc<CachedBoardState>> {
        // Eligibility is checked even when a version is warm.
        let board = require_board_agent(conn, agent)?;
        let marker = if include_retired {
            None
        } else {
            agent_marker(conn, agent, delay)?
        };
        let Some(marker) = marker else {
            return self.build_agent_board_entry(conn, agent, board, include_retired, delay, "");
        };
        if let Some((entry, _)) = pending.get(agent) {
            return Ok(entry.clone());
        }
        if let Some(entry) = self.cached_agent_board_entry(agent, &marker) {
            return Ok(entry);
        }

        let flight = self.agent_board_state_cache.renders.join(agent, &marker);
        let entry = flight.resolve(|| {
            // A renderer could have published between the cache miss and join.
            if let Some(entry) = self.cached_agent_board_entry(agent, &marker) {
                return Ok(entry);
            }
            self.build_agent_board_entry(conn, agent, board, include_retired, delay, &marker)
        })?;
        pending.insert(agent.into(), (entry.clone(), flight));
        Ok(entry)
    }

    fn cached_agent_board_entry(&self, agent: &str, marker: &str) -> Option<Arc<CachedBoardState>> {
        let cache = self.agent_board_state_cache.entries.lock().unwrap();
        let entry = cache.get(agent).filter(|entry| entry.marker == marker)?;
        touch_board_state(entry);
        Some(Arc::clone(entry))
    }

    fn build_agent_board_entry(
        &self,
        conn: &Connection,
        agent: &str,
        board: Board,
        include_retired: bool,
        delay: i64,
        marker: &str,
    ) -> rusqlite::Result<Arc<CachedBoardState>> {
        let state = self.build_agent_board(conn, agent, board, include_retired, delay)?;
        let metadata = state
            .blocks
            .iter()
            .map(|block| (block.last_seq, block.retired))
            .collect::<Vec<_>>();
        let reply = serde_json::to_vec(&(&state, metadata))
            .map_err(json_err)?
            .into_boxed_slice();
        let bytes = reply.len() + marker.len() + state.version.len() + agent.len();
        Ok(Arc::new(CachedBoardState {
            marker: marker.into(),
            version: state.version,
            reply,
            bytes,
            last_used: AtomicU64::new(0),
        }))
    }
}

type PendingEntries<'a> = BTreeMap<String, (Arc<CachedBoardState>, flight::Flight<'a>)>;

fn agent_marker(conn: &Connection, agent: &str, delay: i64) -> rusqlite::Result<Option<String>> {
    // A cached remote projection can expire without a local board mutation.
    if fleet_waits::has_remote_refs(conn, agent)? {
        return Ok(None);
    }
    Ok(crate::board_generations::agent_validator(conn, agent)?
        .map(|generation| format!("{generation}/decision-wait:{delay}")))
}

fn agent_state_at(entry: &CachedBoardState, now: i64) -> rusqlite::Result<AgentBoardState> {
    let (mut state, metadata): (AgentBoardState, Vec<(i64, bool)>) =
        serde_json::from_slice(&entry.reply).map_err(json_err)?;
    for (block, (last_seq, retired)) in state.blocks.iter_mut().zip(metadata) {
        block.last_seq = last_seq;
        block.retired = retired;
    }
    age_board_projection(&mut state.blocks, &mut state.lane_blocks, now);
    Ok(state)
}

fn require_board_agent(conn: &Connection, agent: &str) -> rusqlite::Result<Board> {
    let role: Option<String> = conn
        .query_row("SELECT role FROM agent WHERE agent_id=?1", [agent], |row| {
            row.get(0)
        })
        .optional()?;
    const NOT_FOUND: &str =
        "This agent has no board: only a head has one, and no head by this id is known here.";
    let Some(role) = role else {
        return sql_bail(RoomStoreErrorCode::NotFound, NOT_FOUND);
    };
    match records::get_board(conn, agent)? {
        Some(board) => Ok(board),
        None if matches!(role.as_str(), "head" | "workspace_head" | "hiree") => {
            Ok(Board::default())
        }
        None => sql_bail(RoomStoreErrorCode::NotFound, NOT_FOUND),
    }
}

fn board_seen_seq(conn: &Connection, agent: &str) -> rusqlite::Result<i64> {
    conn.query_row(
        "SELECT COALESCE((SELECT seen_seq FROM board_seen WHERE agent = ?1), 0)",
        [agent],
        |row| row.get(0),
    )
}

// Walk the initialized boards in key order and check liveness without opening
// the replica rows, whose terminal_reason follows the avatar genome.
const COVERED_BOARD_ROSTER_SQL: &str = "SELECT b.agent FROM board b
    CROSS JOIN agent_identity_replica_agent AS a INDEXED BY replica_agent_list_cover ON a.agent_id=b.agent
    WHERE a.terminal_reason IS NULL ORDER BY b.agent";
const LEGACY_BOARD_ROSTER_SQL: &str =
    "SELECT b.agent FROM board b JOIN agent a ON a.agent_id=b.agent
    WHERE a.terminal_reason IS NULL ORDER BY b.agent";

pub(super) fn initialized_board_agents(conn: &Connection) -> rusqlite::Result<Vec<String>> {
    let mut query = crate::agent_registry::prepare_identity_cover(
        conn,
        COVERED_BOARD_ROSTER_SQL,
        LEGACY_BOARD_ROSTER_SQL,
    )?;
    let rows = query.query_map([], |row| row.get(0))?;
    rows.collect()
}

fn health_props(board: &Board) -> Value {
    json!({
        "rung2Counters": {"turnFinalQuestionsWithoutAsk": board.turn_final_questions_without_ask},
        "rung3Counters": {"nudges": board.nudges, "staleChipShown": board.stale_chip_shown != 0},
        "statusTruncations": board.status_truncations,
    })
}

fn head_asks(conn: &Connection, head: Option<&RoomIdentity>) -> rusqlite::Result<Vec<AskRequest>> {
    head.map(|head| crate::ask::list_board_asks_conn(conn, &head.session_id))
        .transpose()
        .map(Option::unwrap_or_default)
}

fn open_head_asks(conn: &Connection, session: &str) -> rusqlite::Result<Vec<BoardOpenAsk>> {
    let mut stmt = conn.prepare_cached(
        "SELECT request_id, asked_at, urgency, blocking FROM ask_requests
         WHERE asker_session_id = ?1 AND recipient_kind = 'user'
               AND answered_at IS NULL AND canceled_at IS NULL AND auto_proceeded_at IS NULL
         ORDER BY asked_at, request_id",
    )?;
    let rows = stmt.query_map([session], |row| {
        Ok(BoardOpenAsk {
            request_id: row.get(0)?,
            asked_at: row.get(1)?,
            urgency: row.get(2)?,
            blocking: row.get(3)?,
        })
    })?;
    rows.collect()
}

fn projected_ask(
    conn: &Connection,
    request: &AskRequest,
    now: i64,
) -> rusqlite::Result<LiveBoardBlock> {
    let props = board_ask_props_with_projection(conn, request, true, now)?;
    Ok(LiveBoardBlock {
        block_id: format!("ask-{}", request.request_id),
        lane: BoardLane::Asks,
        kind: "ask".into(),
        rev: if board_ask_state(request).status == BoardAskStatus::Pending {
            1
        } else {
            2
        },
        updated_at_ms: request.asked_at,
        digest: None,
        props,
        last_seq: request.asked_at,
        retired: false,
    })
}

fn project_block(block: records::Block) -> rusqlite::Result<LiveBoardBlock> {
    let props = serde_json::from_str(&block.props).map_err(json_err)?;
    Ok(LiveBoardBlock {
        block_id: block.block_id,
        lane: block.lane,
        digest: Some(board_digest(&block.kind, &props)),
        kind: block.kind,
        rev: block.rev,
        props,
        updated_at_ms: block.updated_at,
        last_seq: block.last_seq,
        retired: block.retired_at.is_some(),
    })
}

impl AlfonsoCoreStore {
    pub(crate) fn workspace_board_in(
        &self,
        conn: &Connection,
        agent: &str,
        now: i64,
    ) -> rusqlite::Result<AgentBoardState> {
        let board = require_board_agent(conn, agent)?;
        let mut state = self.build_agent_board(
            conn,
            agent,
            board,
            false,
            self.board_decision_wait_delay_ms(),
        )?;
        age_board_projection(&mut state.blocks, &mut state.lane_blocks, now);
        Ok(state)
    }

    fn build_agent_board(
        &self,
        conn: &Connection,
        agent: &str,
        board: Board,
        include_retired: bool,
        delay: i64,
    ) -> rusqlite::Result<AgentBoardState> {
        #[cfg(feature = "test-support")]
        {
            let ms = self.board_build_delay_ms.load(Ordering::Relaxed);
            if ms != 0 {
                std::thread::sleep(std::time::Duration::from_millis(ms));
            }
        }
        self.board_state_read_calls.fetch_add(1, Ordering::Relaxed);
        let head = crate::residence_session::board_head(conn, agent)?;
        let stored = if include_retired {
            records::list_blocks(conn, agent)?
        } else {
            records::list_live_blocks(conn, agent)?
        };
        let mut blocks = stored
            .into_iter()
            .map(project_block)
            .collect::<rusqlite::Result<Vec<_>>>()?;
        for request in head_asks(conn, head.as_ref())? {
            blocks.push(projected_ask(conn, &request, 0)?);
        }
        blocks.sort_by(|left, right| left.block_id.cmp(&right.block_id));
        add_board_ask_answer_photos(conn, &mut blocks)?;
        let work_summary = if let Some(head) = &head {
            blocks.extend(project_work_lane(self, conn, head, include_retired)?);
            board_work_summary(conn, head)?
        } else {
            None
        };
        blocks.sort_by_key(|block| block.last_seq);
        let count = blocks.len() as i64;
        let mut render = waits::LaneRender::new(conn, agent, head.as_ref(), 0, delay)?
            .with_remote_waits(&self.fleet_board_waits);
        let mut lanes = records::list_live_lanes(conn, agent)?
            .into_iter()
            .map(|lane| render.lane(&lane))
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let on_user = on_user_waits::OnUserWaits::load(conn)?;
        lanes.sort_by_key(|lane| {
            (
                std::cmp::Reverse(lane.items.iter().any(|item| {
                    item.wait
                        .as_ref()
                        .is_some_and(|wait| on_user.includes(wait.r#ref.as_deref()))
                })),
                std::cmp::Reverse(lane.updated_at_ms),
                lane.id.clone(),
            )
        });
        let mut state = AgentBoardState {
            agent_id: agent.into(),
            vocabulary: BOARD_VOCABULARY.into(),
            served_seq: board.op_seq,
            version: String::new(),
            lane_blocks: lanes.into_iter().map(BoardLaneElement::Lane).collect(),
            blocks,
            served_blocks: count,
            total_blocks: count,
            health: BoardHealthBlock {
                kind: "health".into(),
                props: health_props(&board),
            },
            work_summary,
        };
        state.version = state.fingerprint()?;
        Ok(state)
    }
}

fn agent_detail(
    conn: &Connection,
    agent: &str,
    input: &BoardDetailInput,
    now: i64,
    delay: i64,
    remote_waits: &fleet_waits::Cache,
) -> rusqlite::Result<BoardDetailOutcome> {
    let head = crate::residence_session::board_head(conn, agent)?;
    let mut asks = BTreeMap::new();
    for request in head_asks(conn, head.as_ref())? {
        let id = format!("ask-{}", request.request_id);
        if input.block_ids.contains(&id) {
            let mut block = projected_ask(conn, &request, now)?;
            // A projected ask has no persisted revisions in detail.
            block.rev = 1;
            asks.insert(id, block);
        }
    }
    let mut blocks = Vec::new();
    let mut missing = Vec::new();
    let mut render = waits::LaneRender::new(conn, agent, head.as_ref(), now, delay)?
        .with_remote_waits(remote_waits);
    for id in &input.block_ids {
        let (block, lineage) = if let Some(lane) = records::get_lane(conn, agent, id)? {
            let items = render.items(&lane)?;
            let attach = records::list_attachments(conn, agent, &lane.id)?;
            let props = json!({"title": lane.title, "status": lane.status, "items": items, "attach": attach});
            (
                LiveBoardBlock {
                    block_id: lane.id,
                    kind: "lane".into(),
                    lane: BoardLane::Lanes,
                    rev: lane.rev,
                    updated_at_ms: lane.updated_at,
                    digest: Some(board_digest("lane", &props)),
                    props,
                    last_seq: lane.last_seq,
                    retired: lane.retired_at.is_some(),
                },
                revision_lineage(conn, agent, id)?,
            )
        } else if let Some(block) = records::get_block(conn, agent, id)? {
            (project_block(block)?, revision_lineage(conn, agent, id)?)
        } else if let Some(ask) = asks.get(id) {
            (ask.clone(), Vec::new())
        } else {
            missing.push(id.clone());
            continue;
        };
        blocks.push(BoardDetailBlock {
            last_seq: block.last_seq,
            retired: block.retired,
            block,
            revision_lineage: lineage,
        });
    }
    add_board_ask_answer_photos(conn, blocks.iter_mut().map(|entry| &mut entry.block))?;
    Ok(BoardDetailOutcome { blocks, missing })
}

fn revision_lineage(conn: &Connection, agent: &str, id: &str) -> rusqlite::Result<Vec<Value>> {
    // Lanes and blocks share an id namespace; a historical revision may have
    // had a different kind from the row that holds the id today.
    let mut changes = records::read_subject_changes(conn, agent, SubjectKind::Lane, id)?;
    changes.extend(records::read_subject_changes(
        conn,
        agent,
        SubjectKind::Block,
        id,
    )?);
    changes.sort_by_key(|entry| (entry.seq, entry.ordinal));
    Ok(changes
        .into_iter()
        .filter_map(|entry| {
            let (rev, retired, supersedes) = match entry.change {
                Change::Lane { after, .. } => (
                    after.value.lane.rev,
                    after.value.lane.retired_at.is_some(),
                    after.supersedes,
                ),
                Change::Block { after, .. } => (
                    after.value.rev,
                    after.value.retired_at.is_some(),
                    after.supersedes,
                ),
                Change::Item { .. } => return None,
            };
            Some(
                json!({"seq": entry.seq, "rev": rev, "retired": retired, "supersedes": supersedes}),
            )
        })
        .collect())
}
