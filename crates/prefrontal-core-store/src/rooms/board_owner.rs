//! Owner operations on the agent-keyed board.

use super::*;
use crate::board_manifest::RECEIPT_WINDOW_MS;
use crate::board_records::{
    self as records, Actor, Block, BlockAspect, Change, ChangeOp, Origin, Revision,
};
use serde::de::DeserializeOwned;

mod blocks;
mod flow;
mod lanes;

#[cfg(test)]
mod tests;

const RECEIPT_PRUNE_BATCH: i64 = 512;
const HEAD_REQUIRED: &str = "Only this agent's current head session can change or show its board, and this session isn't it. Nothing changed.";

pub(super) fn finish_flow_wait(
    conn: &Connection,
    flow: &str,
    outcome: &str,
    note: Option<&str>,
    now: i64,
) -> rusqlite::Result<usize> {
    let Some(agent) = flow_wait::flow_owner(conn, flow)? else {
        return Ok(0);
    };
    let Ok(owner) = flow_board_owner(conn, &agent, false) else {
        return Ok(0);
    };
    let op = WriteOp {
        conn,
        owner: &owner,
        agent: &agent,
        now,
        fleet_waits: None,
    };
    let reference = format!("flow:{flow}");
    let mut count = 0;
    for lane in records::list_live_lanes(conn, &agent)? {
        let items = records::list_live_items(conn, &agent, &lane.id)?;
        count += finish_wait_lane(&op, lane, items, &reference, flow, outcome, note)?;
    }
    Ok(count)
}

pub(super) fn finish_selected_flow_waits(
    conn: &Connection,
    agent: &str,
    flow: &str,
    ids: &[&str],
    resolution: &str,
    now: i64,
) -> rusqlite::Result<()> {
    let Ok(owner) = flow_board_owner(conn, agent, false) else {
        return Ok(());
    };
    let op = WriteOp {
        conn,
        owner: &owner,
        agent,
        now,
        fleet_waits: None,
    };
    let reference = format!("flow:{flow}");
    let mut by_lane = std::collections::BTreeMap::<_, Vec<_>>::new();
    for id in ids {
        if let Some(item) = records::get_item(conn, agent, id)? {
            by_lane.entry(item.lane_id.clone()).or_default().push(item);
        }
    }
    for (id, items) in by_lane {
        if let Some(lane) =
            records::get_lane(conn, agent, &id)?.filter(|lane| lane.retired_at.is_none())
        {
            finish_wait_lane(&op, lane, items, &reference, flow, resolution, None)?;
        }
    }
    Ok(())
}

fn finish_wait_lane(
    op: &WriteOp<'_>,
    lane: records::Lane,
    items: Vec<records::Item>,
    reference: &str,
    flow: &str,
    resolution: &str,
    note: Option<&str>,
) -> rusqlite::Result<usize> {
    let mut changes = Vec::new();
    for before in items {
        if before.state != BoardLaneItemState::Blocked || before.retired_at.is_some() {
            continue;
        }
        let mut after = before.clone();
        let Some(wait) = after.wait.as_mut().filter(|wait| {
            wait.reference.as_deref() == Some(reference) && wait.resolution.is_none()
        }) else {
            continue;
        };
        wait.resolution = Some(resolution.to_owned());
        wait.resolved_at = Some(op.now);
        wait.resolution_note = note.map(str::to_owned);
        if let Some(change) = lanes::items::put(op, Some(&before), &after)? {
            changes.push(change);
        }
    }
    let count = changes.len();
    if count > 0 {
        let before = records::LaneValue {
            attachments: records::list_attachments(op.conn, op.agent, &lane.id)?,
            lane,
        };
        let (outcome, lane_change) = lanes::revise(op, Some(before.clone()), before)?;
        op.log_as(
            outcome.seq,
            Actor::Flow {
                flow_id: flow.to_owned(),
            },
            std::iter::once(lane_change).chain(changes).collect(),
        )?;
    }
    Ok(count)
}

impl AlfonsoCoreStore {
    #[cfg(any(test, feature = "test-support"))]
    #[doc(hidden)]
    pub fn seed_board_boot_agent_for_tests(
        &self,
        agent: &str,
        session: &str,
        role: crate::agent_registry::AgentRole,
    ) -> Result<(), crate::CoreStoreError> {
        self.seed_board_agent_for_tests(agent, &RoomIdentity::new("opencode", session), role)
    }

    #[cfg(any(test, feature = "test-support"))]
    #[doc(hidden)]
    pub fn seed_board_agent_for_tests(
        &self,
        agent: &str,
        owner: &RoomIdentity,
        role: crate::agent_registry::AgentRole,
    ) -> Result<(), crate::CoreStoreError> {
        use crate::agent_registry::AgentRole;

        let machine = self
            .ensure_local_machine_binding()
            .map_err(|error| crate::CoreStoreError::new(error.to_string()))?;
        let project = matches!(role, AgentRole::Head | AgentRole::Hiree).then_some(agent);
        let workspace = (role == AgentRole::WorkspaceHead).then_some(agent);
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let address = json!({"version":1,"server":"server","session":owner.session_id}).to_string();
            if self.is_agent_identity_cut() {
                tx.execute("INSERT INTO agent_identity_replica_agent (agent_id,name,name_version,name_normalization_version,tag,labels_json,role,project_id,workspace_id,created_at_ms,updated_at_ms,generation,row_json)
                         VALUES (?1,?1,1,1,'test','[]',?2,?3,?4,1,1,1,'{}')", params![agent, role.as_str(), project, workspace])?;
                tx.execute("INSERT INTO agent_residence (agent_id,residence_machine_id,residence_harness,residence_address_json,residence_epoch,residence_state,updated_at_ms)
                         VALUES (?1,?2,?3,?4,1,'live',1)", params![agent, machine.machine_id, owner.harness, address])?;
            } else {
                tx.execute("INSERT INTO agent(agent_id,name,tag,role,project_id,workspace_id,residence_machine_id,residence_harness,residence_address_json,residence_epoch,residence_state,created_at_ms,updated_at_ms)
                            VALUES (?1,?1,'test',?2,?3,?4,?5,?6,?7,1,'live',1,1)",
                            params![agent, role.as_str(), project, workspace, machine.machine_id, owner.harness, address])?;
            }
            tx.commit()
        })
    }

    pub fn board_owner_post(
        &self,
        owner: &RoomIdentity,
        input: &BoardPostInput,
    ) -> Result<Value, RoomStoreError> {
        let outcome =
            self.native_board_write(owner, |op| blocks::post(op, input, false), input.now)?;
        serde_json::to_value(outcome).map_err(err)
    }

    pub fn board_owner_retire(
        &self,
        owner: &RoomIdentity,
        input: &BoardRetireInput,
    ) -> Result<BoardRetireOutcome, RoomStoreError> {
        let result = self.native_board_write(owner, |op| blocks::retire(op, input), input.now)?;
        Ok(BoardRetireOutcome { seq: result.seq })
    }

    pub fn board_owner_update(
        &self,
        owner: &RoomIdentity,
        input: &BoardUpdateInput,
    ) -> Result<BoardUpdateOutcome, RoomStoreError> {
        self.board_update_with_fleet_waits(owner, input, false, None)
    }

    /// The update the agent's own `board` tool makes. A lane op that supplies
    /// `items` must name omitted open items in `drop` to avoid losing work when
    /// restating a list from memory. Omitting `items` removes only the named
    /// `drop` ids. Other callers keep the plain replace.
    pub fn board_owner_tool_update(
        &self,
        owner: &RoomIdentity,
        input: &BoardUpdateInput,
    ) -> Result<BoardUpdateOutcome, RoomStoreError> {
        self.board_update_with_fleet_waits(owner, input, true, None)
    }

    pub fn board_owner_ask(
        &self,
        owner: &RoomIdentity,
        input: &RecordAskInput,
        send_id: &str,
        fingerprint: &str,
        now: i64,
    ) -> Result<BoardAskOutcome, RoomStoreError> {
        self.board_owner_ask_with_autonomy(
            owner,
            input,
            send_id,
            fingerprint,
            now,
            None::<fn(_) -> _>,
        )
    }

    pub fn board_owner_ask_with_autonomy(
        &self,
        owner: &RoomIdentity,
        input: &RecordAskInput,
        send_id: &str,
        fingerprint: &str,
        now: i64,
        prepare: Option<impl FnOnce(Result<Option<f64>, String>) -> RecordAskInput>,
    ) -> Result<BoardAskOutcome, RoomStoreError> {
        let result = self.native_board_write(
            owner,
            |op| op.ask(input, send_id, fingerprint, prepare),
            Some(now),
        )?;
        Ok(BoardAskOutcome {
            seq: result.seq,
            block_id: result.block_id,
            request_id: result.request_id,
        })
    }

    pub fn board_owner_counters(
        &self,
        owner: &RoomIdentity,
        input: &BoardEnforcementCountersInput,
    ) -> Result<BoardEnforcementCountersOutcome, RoomStoreError> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let result = match head_for_write(&tx, owner)? {
                Some(agent) => savepoint(&tx, || {
                    require_board_writable(&tx, &agent)?;
                    WriteOp {
                        conn: &tx,
                        owner,
                        agent: &agent,
                        now: input.now.unwrap_or_else(now_ms),
                        fleet_waits: None,
                    }
                    .counters(input)
                })?,
                None => BoardEnforcementCountersOutcome {
                    seq: 0,
                    question_leak_recorded: false,
                },
            };
            tx.commit()?;
            Ok(result)
        })
        .map_err(err)
    }

    pub fn register_board_owner(
        &self,
        owner: &RoomIdentity,
        _now: i64,
    ) -> Result<bool, RoomStoreError> {
        self.with_read(|conn| Ok(head_at(conn, owner)?.is_some()))
            .map_err(err)
    }

    pub fn authorize_board_tool_show(&self, owner: &RoomIdentity) -> Result<(), RoomStoreError> {
        self.with_read(|conn| require_head(conn, owner).map(|_| ()))
            .map_err(err)
    }

    /// Drain expired receipts while releasing the writer between batches.
    pub fn prune_board_receipts(&self, now: i64) -> Result<usize, RoomStoreError> {
        let cutoff = now.saturating_sub(RECEIPT_WINDOW_MS);
        let mut pruned = 0;
        loop {
            let count = self
                .with_conn(|conn| {
                    let mut tx = crate::board_generations::transaction(conn)?;
                    let count = tx.delete_expired_receipts(cutoff, RECEIPT_PRUNE_BATCH)?;
                    tx.commit()?;
                    Ok(count)
                })
                .map_err(err)?;
            pruned += count;
            if count < RECEIPT_PRUNE_BATCH as usize {
                return Ok(pruned);
            }
        }
    }

    fn native_board_write<T>(
        &self,
        owner: &RoomIdentity,
        apply: impl FnOnce(&WriteOp<'_>) -> rusqlite::Result<T>,
        now: Option<i64>,
    ) -> Result<T, RoomStoreError> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let agent = head_for_write(&tx, owner)?.ok_or_else(|| {
                sql_room_error(room_error(RoomStoreErrorCode::Forbidden, HEAD_REQUIRED))
            })?;
            require_board_writable(&tx, &agent)?;
            let op = WriteOp {
                conn: &tx,
                owner,
                agent: &agent,
                now: now.unwrap_or_else(now_ms),
                fleet_waits: None,
            };
            let result = savepoint(&tx, || apply(&op))?;
            tx.commit()?;
            Ok(result)
        })
        .map_err(err)
    }

    pub fn board_update_with_fleet_waits(
        &self,
        owner: &RoomIdentity,
        input: &BoardUpdateInput,
        agent_tool: bool,
        fleet_waits: Option<&fleet_waits::Admissions>,
    ) -> Result<BoardUpdateOutcome, RoomStoreError> {
        // Refuse an oversized batch before taking the shared writer.
        super::check_board_update_counts(&input.ops)?;
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let agent = head_at(&tx, owner)?;
            if input.ops.is_empty() {
                return sql_bail(
                    RoomStoreErrorCode::InvalidRequest,
                    "board.update requires at least one op",
                );
            }
            let now = input.now.unwrap_or_else(now_ms);
            let mut results = Vec::with_capacity(input.ops.len());
            let mut refused_count = 0;
            let cap_note = board_eta_cap_note(now.saturating_add(BOARD_ITEM_ETA_MAX_AHEAD_MS));
            let mut cap_reported = false;
            for (index, raw) in input.ops.iter().enumerate() {
                let name = raw.get("op").and_then(Value::as_str).unwrap_or("unknown");
                let result = savepoint(&tx, || {
                    if name != "decline" && agent.is_none() {
                        refuse_released_head(&tx, owner)?;
                        return sql_bail(RoomStoreErrorCode::Forbidden, HEAD_REQUIRED);
                    }
                    let write = || {
                        let Some(agent) = agent.as_deref() else {
                            return sql_bail(RoomStoreErrorCode::Forbidden, HEAD_REQUIRED);
                        };
                        require_board_writable(&tx, agent)?;
                        Ok(WriteOp {
                            conn: &tx,
                            owner,
                            agent,
                            now,
                            fleet_waits,
                        })
                    };
                    if agent_tool && name == "lane" {
                        let input = super::board_update_input::decode_tool_lane(index, raw)?;
                        let outcome = lanes::replace_tool(&write()?, input)?;
                        return Ok(json!({"index": index, "op": name, "result": outcome}));
                    }
                    let operation = decode_board_update_operation(index, raw)?;
                    if let BoardUpdateOperation::Decline(input) = operation {
                        let outcome = lanes::decline(&tx, owner, input, now)?;
                        return Ok(json!({"index": index, "op": name, "result": outcome}));
                    }
                    let op = write()?;
                    let outcome = match operation {
                        BoardUpdateOperation::Post(input) => {
                            serde_json::to_value(blocks::post(&op, &input, true)?)
                        }
                        BoardUpdateOperation::Retire(input) => {
                            serde_json::to_value(blocks::retire(&op, &input)?)
                        }
                        BoardUpdateOperation::Lane(input) => {
                            serde_json::to_value(lanes::replace(&op, input)?)
                        }
                        BoardUpdateOperation::AddItem(input) => {
                            serde_json::to_value(lanes::add_item(&op, input, agent_tool)?)
                        }
                        BoardUpdateOperation::Item {
                            patch,
                            send_id,
                            fingerprint,
                        } => serde_json::to_value(lanes::patch(
                            &op,
                            patch,
                            send_id.as_deref(),
                            &fingerprint,
                        )?),
                        BoardUpdateOperation::RetireLane(selector) => {
                            serde_json::to_value(lanes::retire_selected(&op, selector)?)
                        }
                        BoardUpdateOperation::Decline(_) => unreachable!(),
                    }
                    .map_err(json_err)?;
                    Ok(json!({"index": index, "op": name, "result": outcome}))
                });
                match result {
                    Ok(mut value) => {
                        if let (Some(cap), Some(result)) = (
                            cap_note.as_deref(),
                            value.get_mut("result").and_then(Value::as_object_mut),
                        ) {
                            if let Some(note) = result.get("note").and_then(Value::as_str) {
                                let other = note
                                    .lines()
                                    .filter(|line| *line != cap)
                                    .collect::<Vec<_>>()
                                    .join("\n");
                                if other.len() != note.len() {
                                    if !cap_reported {
                                        cap_reported = true;
                                    } else if other.is_empty() {
                                        result.remove("note");
                                    } else {
                                        result.insert("note".into(), json!(other));
                                    }
                                }
                            }
                        }
                        results.push(value);
                    }
                    Err(error) => {
                        let refusal = err(&error);
                        if refusal.code == RoomStoreErrorCode::Storage {
                            return Err(error);
                        }
                        let mut result =
                            board_update_refusal(index, name, refusal.code, refusal.message);
                        if let Some(ms) = refusal.retry_after_ms {
                            result["refused"]["retryAfterMs"] = json!(ms);
                        }
                        results.push(result);
                        refused_count += 1;
                    }
                }
            }
            // Lane acknowledgements must describe the committed batch, not an
            // intermediate state before subsequent item or retirement ops.
            if let Some(agent) = agent.as_deref() {
                for entry in &mut results {
                    if entry.get("op").and_then(Value::as_str) != Some("lane") {
                        continue;
                    }
                    if let Some(result) = entry.get_mut("result").and_then(Value::as_object_mut) {
                        if let Some(id) = result.get("blockId").and_then(Value::as_str) {
                            match lanes::final_items(&tx, agent, id)? {
                                Some(items) => {
                                    result.insert("items".into(), items);
                                }
                                None => {
                                    result.remove("items");
                                }
                            }
                        }
                    }
                }
            }
            tx.commit()?;
            Ok(BoardUpdateOutcome {
                results,
                refused_count,
            })
        })
        .map_err(err)
    }
}

fn head_for_write(conn: &Connection, owner: &RoomIdentity) -> rusqlite::Result<Option<String>> {
    let agent = head_at(conn, owner)?;
    if agent.is_none() {
        refuse_released_head(conn, owner)?;
    }
    Ok(agent)
}

fn refuse_released_head(conn: &Connection, owner: &RoomIdentity) -> rusqlite::Result<()> {
    // The move tombstone identifies the destination but does not authorize writes here.
    let mut stmt = conn.prepare_cached(
        "SELECT DISTINCT t.destination_machine_id FROM agent_move_tombstone t
         JOIN entorhinal_head_session_end e ON e.agent_id=t.agent_id
         WHERE e.harness=?1 AND e.native_session=?2 AND e.release_reason='moved'
           AND e.released_at_ms IS NOT NULL LIMIT 2",
    )?;
    let holders = stmt
        .query_map(params![owner.harness, owner.session_id], |r| {
            r.get::<_, String>(0)
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if let [holder] = holders.as_slice() {
        return sql_bail(
            RoomStoreErrorCode::InvalidState,
            crate::agent_move::released_refusal(holder),
        );
    }
    Ok(())
}

fn require_board_writable(conn: &Connection, agent: &str) -> rusqlite::Result<()> {
    use crate::{agent_move, CoreStoreErrorKind::Refused, StoreRefusal};
    crate::agent_move::agent_write(conn, agent).map_err(|error| {
        match crate::CoreStoreErrorKind::of_driver_error(&error) {
            Refused(StoreRefusal::AgentMoveFrozen) => sql_room_error(RoomStoreError::rate_limited(
                agent_move::FROZEN_REFUSAL,
                3_000,
            )),
            Refused(StoreRefusal::AgentMoveReleased) => {
                let holder = match &error {
                    rusqlite::Error::InvalidParameterName(payload) => payload.split_once(": "),
                    _ => None,
                };
                match holder {
                    Some((_, holder)) => sql_room_error(room_error(
                        RoomStoreErrorCode::InvalidState,
                        agent_move::released_refusal(holder),
                    )),
                    None => error,
                }
            }
            _ => error,
        }
    })
}

fn head_at(conn: &Connection, owner: &RoomIdentity) -> rusqlite::Result<Option<String>> {
    let Some(agent) = crate::residence_session::primary_board_agent_at_conn(
        conn,
        &owner.harness,
        &owner.session_id,
    )?
    else {
        return Ok(None);
    };
    Ok(crate::residence_session::board_residence(conn, &agent)?
        .filter(|(harness, session)| harness == &owner.harness && session == &owner.session_id)
        .map(|_| agent))
}

pub(super) fn require_head(conn: &Connection, owner: &RoomIdentity) -> rusqlite::Result<String> {
    head_at(conn, owner)?
        .ok_or_else(|| sql_room_error(room_error(RoomStoreErrorCode::Forbidden, HEAD_REQUIRED)))
}

fn savepoint<T>(
    conn: &Connection,
    apply: impl FnOnce() -> rusqlite::Result<T>,
) -> rusqlite::Result<T> {
    conn.execute_batch("SAVEPOINT board_owner_op")?;
    let result = apply();
    if result.is_err() {
        conn.execute_batch("ROLLBACK TO SAVEPOINT board_owner_op")?;
    }
    conn.execute_batch("RELEASE SAVEPOINT board_owner_op")?;
    result
}

struct WriteOp<'a> {
    conn: &'a Connection,
    owner: &'a RoomIdentity,
    agent: &'a str,
    now: i64,
    fleet_waits: Option<&'a fleet_waits::Admissions>,
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct AskReceipt {
    seq: i64,
    block_id: String,
    request_id: String,
}

impl WriteOp<'_> {
    fn replay<T: DeserializeOwned>(
        &self,
        send_id: &str,
        fingerprint: &str,
    ) -> rusqlite::Result<Option<T>> {
        let hit: Option<(String, String)> = self
            .conn
            .query_row(
                "SELECT fingerprint, outcome FROM board_request_receipt
             WHERE agent = ?1 AND send_id = ?2 AND written_at > ?3",
                params![
                    self.agent,
                    send_id,
                    self.now.saturating_sub(RECEIPT_WINDOW_MS)
                ],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        let Some((stored, outcome)) = hit else {
            return Ok(None);
        };
        if !request_fingerprints_match(&stored, fingerprint) {
            return sql_bail(
                RoomStoreErrorCode::InvalidRequest,
                format!("sendId {send_id:?} was already used for a different board request"),
            );
        }
        serde_json::from_str(&outcome).map(Some).map_err(json_err)
    }

    fn record<T: serde::Serialize>(
        &self,
        send_id: &str,
        fingerprint: &str,
        outcome: T,
    ) -> rusqlite::Result<T> {
        self.conn.execute(
            "INSERT INTO board_request_receipt (agent, send_id, fingerprint, written_at, outcome)
             VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT (agent, send_id) DO UPDATE SET fingerprint = excluded.fingerprint,
                 written_at = excluded.written_at, outcome = excluded.outcome",
            params![
                self.agent,
                send_id,
                fingerprint,
                self.now,
                serde_json::to_string(&outcome).map_err(json_err)?
            ],
        )?;
        Ok(outcome)
    }

    fn advance(&self, update: impl FnOnce(&mut records::Board)) -> rusqlite::Result<i64> {
        let mut board = records::get_board(self.conn, self.agent)?.unwrap_or_default();
        board.op_seq = board
            .op_seq
            .checked_add(1)
            .ok_or_else(|| json_err("board op_seq exhausted"))?;
        update(&mut board);
        records::put_board(self.conn, self.agent, &board)?;
        Ok(board.op_seq)
    }

    fn actor(&self) -> Actor {
        Actor::Agent {
            agent: self.agent.to_string(),
            session: self.owner.session_id.clone(),
        }
    }

    fn log(&self, seq: i64, changes: Vec<Change>) -> rusqlite::Result<()> {
        self.log_as(seq, self.actor(), changes)
    }

    fn log_as(&self, seq: i64, actor: Actor, changes: Vec<Change>) -> rusqlite::Result<()> {
        records::append_changes(
            self.conn,
            self.agent,
            ChangeOp {
                seq,
                origin: Origin::Native,
                actor,
                occurred_at: self.now,
                changes,
            },
        )
    }

    fn ask(
        &self,
        input: &RecordAskInput,
        send_id: &str,
        fingerprint: &str,
        prepare: Option<impl FnOnce(Result<Option<f64>, String>) -> RecordAskInput>,
    ) -> rusqlite::Result<AskReceipt> {
        validate_board_send_id(send_id)?;
        if let Some(outcome) = self.replay(send_id, fingerprint)? {
            return Ok(outcome);
        }
        if input.recipient_kind != AskRecipientKind::User
            || input.asker_session_id != self.owner.session_id
        {
            return sql_bail(
                RoomStoreErrorCode::InvalidRequest,
                "board.ask can show only an ask this agent filed, and this ask isn't one. Nothing changed.",
            );
        }
        use crate::agent_registry::AgentRole;
        use crate::ask::FilingHead;
        let creator = match crate::agent_registry::load_agent(self.conn, self.agent) {
            Ok(Some(agent)) if agent.terminal.is_none() => match agent.role {
                AgentRole::Head | AgentRole::WorkspaceHead | AgentRole::Hiree => {
                    FilingHead::Trusted(self.agent.to_owned())
                }
                AgentRole::Assistant => FilingHead::Inherited,
            },
            _ => FilingHead::Unavailable,
        };
        let prepared = prepare.map(|prepare| {
            prepare(match &creator {
                FilingHead::Trusted(head) => {
                    crate::agent_configuration::autonomy_level_in(self.conn, head)
                        .map_err(|error| error.to_string())
                }
                FilingHead::Inherited => Ok(None),
                FilingHead::Unavailable => Err("filing_head_unavailable".into()),
            })
        });
        let request = crate::ask::record_ask_conn(self.conn, prepared.as_ref().unwrap_or(input))?;
        crate::ask::record_filing_head(self.conn, &request.request_id, &creator)?;
        let seq = self.advance(|_| {})?;
        self.record(
            send_id,
            fingerprint,
            AskReceipt {
                block_id: format!("ask-{}", request.request_id),
                request_id: request.request_id,
                seq,
            },
        )
    }

    fn counters(
        &self,
        input: &BoardEnforcementCountersInput,
    ) -> rusqlite::Result<BoardEnforcementCountersOutcome> {
        #[derive(serde::Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct CounterReceipt {
            seq: i64,
            #[serde(default)]
            question_leak_recorded: bool,
        }
        validate_board_send_id(&input.send_id)?;
        let fingerprint = request_fingerprint(json!({
            "operation": "board.enforcement_counters",
            "turnFinalQuestionsWithoutAsk": input.turn_final_questions_without_ask,
            "rung3Nudges": input.rung3_nudges,
        }));
        if let Some(outcome) = self.replay::<CounterReceipt>(&input.send_id, &fingerprint)? {
            return Ok(BoardEnforcementCountersOutcome {
                seq: outcome.seq,
                question_leak_recorded: outcome.question_leak_recorded,
            });
        }
        if input.turn_final_questions_without_ask < 0 || input.rung3_nudges < 0 {
            return sql_bail(
                RoomStoreErrorCode::InvalidRequest,
                "Board enforcement counters only count up, so a negative change was refused. Nothing changed.",
            );
        }
        let seq = self.advance(|board| {
            board.health_present = true;
            board.turn_final_questions_without_ask = board
                .turn_final_questions_without_ask
                .saturating_add(input.turn_final_questions_without_ask);
            board.nudges = board.nudges.saturating_add(input.rung3_nudges);
        })?;
        self.record(
            &input.send_id,
            &fingerprint,
            BoardEnforcementCountersOutcome {
                seq,
                question_leak_recorded: input.turn_final_questions_without_ask > 0,
            },
        )
    }
}
