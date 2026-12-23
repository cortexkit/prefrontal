use super::*;
use crate::flow_install::FlowSinkAuthority;
use records::{Item, LaneValue};

impl AlfonsoCoreStore {
    /// Commit the flow provenance, lane history, and replay receipt together.
    pub fn commit_flow_board_with_authority(
        &self,
        stamp: &crate::flow_install::FlowBoardStamp,
        agent: &str,
        key: &str,
        digest: &str,
        operation: &FlowBoardOperation,
        now: i64,
        _authority: FlowSinkAuthority<'_>,
    ) -> Result<Value, FlowBoardStoreError> {
        let _announce = crate::bus_outbox::RoomAnnounceScope::system("board");
        let _timing = slow_room_write::Scope::board(agent);
        self.with_flow_board_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            step(Step::FlowAuth);
            let agent = crate::flow_install::resolve_agent(&tx, agent)?;
            crate::agent_move::agent_write(&tx, &agent)?;
            let original: Option<(String, String)> = tx.query_row(
                "SELECT payload_digest,reply_json FROM flow_sink_receipt WHERE request_key=?1",
                [key], |r| Ok((r.get(0)?, r.get(1)?)),
            ).optional()?;
            if let Some((hash, reply)) = original {
                if hash != digest { return Err(flow_board_refuse("sink_input_conflict")); }
                let mut reply: Value = serde_json::from_str(&reply).map_err(json_err)?;
                reply["replayed"] = json!(true);
                return Ok(reply);
            }
            let title = records::get_lane(&tx, &agent, &format!("virtual:flow:{}", stamp.flow_id))?
                .filter(|lane| lane.retired_at.is_none())
                .map(|lane| lane.title)
                .unwrap_or_else(|| stamp.flow_id.chars().take(BOARD_LANE_TITLE_CAP).collect::<String>());
            if title.trim().is_empty() || title.chars().count() > BOARD_LANE_TITLE_CAP {
                return Err(flow_board_refuse("sink_board_text_cap"));
            }
            let reply = apply(&tx, &agent, &stamp.flow_id, title, operation, now)?;
            step(Step::Receipt);
            tx.execute("INSERT INTO flow_sink_receipt(request_key,payload_digest,reply_json,created_at) VALUES(?1,?2,?3,?4)", params![key,digest,reply.to_string(),crate::now_ms()])?;
            tx.commit()?;
            Ok(reply)
        })
    }
}

fn apply(
    conn: &Connection,
    agent: &str,
    flow_id: &str,
    title: String,
    operation: &FlowBoardOperation,
    now: i64,
) -> rusqlite::Result<Value> {
    step(Step::FlowLoad);
    let owner = flow_board_owner(conn, agent, false)?;
    let op = WriteOp {
        conn,
        owner: &owner,
        agent,
        now,
        fleet_waits: None,
    };
    let lane_id = format!("virtual:flow:{flow_id}");
    let current = records::get_lane(conn, agent, &lane_id)?;
    if current
        .as_ref()
        .is_some_and(|lane| lane.owning_flow.as_deref() != Some(flow_id))
        || records::get_block(conn, agent, &lane_id)?.is_some()
    {
        return Err(flow_board_refuse("sink_board_lane_missing"));
    }
    let actor = Actor::Flow {
        flow_id: flow_id.to_owned(),
    };
    let live = current.as_ref().filter(|lane| lane.retired_at.is_none());
    step(Step::FlowEdit);
    if matches!(operation, FlowBoardOperation::Retire {}) {
        let lane = live.ok_or_else(|| flow_board_refuse("sink_board_lane_missing"))?;
        return Ok(reply(
            "retired",
            None,
            lanes::retire(&op, lane.clone(), actor)?,
        ));
    }
    let (before_item, item, disposition, capped_eta) = match operation {
        FlowBoardOperation::Append { text } => {
            if text.trim().is_empty() || text.chars().any(char::is_control) {
                return Err(flow_board_refuse(
                    "sink_item_invalid: operation.text: empty or contains a control character",
                ));
            }
            if text.chars().count() > BOARD_LANE_ITEM_TEXT_CAP {
                return Err(flow_board_refuse("sink_board_text_cap"));
            }
            if live.is_none() && records::list_live_lanes(conn, agent)?.len() >= BOARD_LANE_CAP {
                return Err(flow_board_refuse("sink_board_lane_cap"));
            }
            let items = records::list_live_items(conn, agent, &lane_id)?;
            if items.len() >= BOARD_LANE_ITEM_CAP {
                return Err(flow_board_refuse("sink_board_item_cap"));
            }
            let item = Item {
                id: records::mint_item_id(conn, agent)?,
                lane_id: lane_id.clone(),
                position: items
                    .last()
                    .map_or(0, |item| item.position.saturating_add(1)),
                text: text.clone(),
                state: BoardLaneItemState::Pending,
                eta_ms: None,
                eta_pushback_count: 0,
                follow_up: None,
                note_ref: None,
                changed_at: now,
                content_changed_at: Some(now),
                owning_flow: Some(flow_id.to_owned()),
                retired_at: None,
                wait: None,
            };
            (None, item, "appended", None)
        }
        FlowBoardOperation::SetState {
            item_id,
            state,
            wait,
            eta_ms,
        } => {
            let previous = records::get_item(conn, agent, item_id)?
                .filter(|item| {
                    live.is_some()
                        && item.retired_at.is_none()
                        && item.lane_id == lane_id
                        && item.owning_flow.as_deref() == Some(flow_id)
                })
                .ok_or_else(|| flow_board_refuse("sink_board_item_not_owned"))?;
            let (item, capped_eta) = set_state(&op, &previous, *state, wait.as_ref(), *eta_ms)?;
            (Some(previous), item, "state_changed", capped_eta)
        }
        FlowBoardOperation::Retire {} => unreachable!(),
    };
    let before = current
        .map(|lane| {
            let attachments = records::list_attachments(conn, agent, &lane.id)?;
            Ok::<_, rusqlite::Error>(LaneValue { lane, attachments })
        })
        .transpose()?;
    let mut lane = if let Some(before) = &before {
        before.lane.clone()
    } else {
        lanes::new_lane(
            lane_id,
            String::new(),
            lanes::next_lane_position(&op)?,
            Some(flow_id.to_owned()),
        )
    };
    lane.title = title;
    lane.status.clear();
    lane.retired_at = None;
    let (outcome, lane_change) = lanes::revise(
        &op,
        before,
        LaneValue {
            lane,
            attachments: Vec::new(),
        },
    )?;
    let item_change = lanes::items::put(&op, before_item.as_ref(), &item)?;
    op.log_as(
        outcome.seq,
        actor,
        std::iter::once(lane_change).chain(item_change).collect(),
    )?;
    let mut reply = reply(disposition, Some(&item.id), outcome);
    if let Some(note) = capped_eta.and_then(board_eta_cap_note) {
        reply["note"] = json!(note);
    }
    Ok(reply)
}

fn reply(disposition: &str, item_id: Option<&str>, outcome: blocks::Outcome) -> Value {
    json!({"disposition": disposition, "lane_id": outcome.block_id, "item_id": item_id,
        "seq": outcome.seq, "rev": outcome.rev, "replayed": false})
}

fn set_state(
    op: &WriteOp<'_>,
    previous: &Item,
    state: BoardLaneItemState,
    wait: Option<&FlowBoardWait>,
    eta_ms: Option<i64>,
) -> rusqlite::Result<(Item, Option<i64>)> {
    let wait_error =
        |error| flow_board_refuse(&format!("sink_board_wait_invalid: {}", err(error).message));
    let mut item = previous.clone();
    let mut supplied_eta = item_eta_input(eta_ms, None).map_err(wait_error)?;
    let capped_eta = (state != BoardLaneItemState::Done)
        .then(|| cap_board_item_eta(&mut supplied_eta, op.now))
        .flatten();
    item.eta_ms = supplied_eta.or(previous.eta_ms);
    if (state == BoardLaneItemState::Blocked) != wait.is_some() {
        return Err(flow_board_refuse("sink_board_wait_invalid"));
    }
    item.state = state;
    item.wait = if let Some(wait) = wait {
        let reference = &wait.r#ref;
        if reference.trim().is_empty()
            || reference.len() > 256
            || reference.chars().any(char::is_control)
        {
            return Err(flow_board_refuse("sink_board_wait_invalid"));
        }
        let input = LaneWaitInput {
            on: wait_label(op.conn, reference).map_err(wait_error)?,
            r#ref: Some(reference.clone()),
        };
        validate_board_wait(
            op.conn,
            op.owner,
            state,
            Some(&input),
            false,
            item.eta_ms.is_some(),
        )
        .map_err(wait_error)?;
        let mut next = lanes::items::inherited_wait(op.now, Some(previous), state, input);
        // The sink explicitly sets a fresh wait; it keeps the prior wait's age
        // and resolution, but not its decline.
        next.declined_by = None;
        next.declined_at = None;
        next.declined_reason = None;
        Some(next)
    } else {
        None
    };
    lanes::items::set_item_timestamps(op.now, Some(previous), &mut item);
    Ok((item, capped_eta))
}
