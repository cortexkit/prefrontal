use super::*;
use crate::rooms::board_update_input::{
    lane_item_cap_refusal, validate_lane_header, validate_lane_item, ToolLaneItemInput,
};
use records::{Item, ItemAspect, Lane, LaneAspect, LaneValue, Wait};

pub(super) mod items;

#[derive(serde::Serialize, serde::Deserialize)]
struct ItemSummary {
    id: String,
    text: String,
}

#[derive(serde::Serialize, serde::Deserialize)]
pub(super) struct UpdateOutcome {
    #[serde(flatten)]
    outcome: blocks::Outcome,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    items: Option<Vec<ItemSummary>>,
    /// The item an add_item op created.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    item: Option<ItemSummary>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    note: Option<String>,
}

fn lane_by_id(op: &WriteOp<'_>, id: &str) -> rusqlite::Result<Option<Lane>> {
    Ok(records::get_lane(op.conn, op.agent, id)?.filter(|lane| lane.retired_at.is_none()))
}

fn lane_by_title(op: &WriteOp<'_>, title: &str) -> rusqlite::Result<Option<Lane>> {
    let key = normalize_lane_item_text(title);
    let mut matches = records::list_live_lanes(op.conn, op.agent)?
        .into_iter()
        .filter(|lane| normalize_lane_item_text(&lane.title) == key)
        .collect::<Vec<_>>();
    match matches.len() {
        0 | 1 => Ok(matches.pop()),
        _ => {
            let mut ids = matches.into_iter().map(|lane| lane.id).collect::<Vec<_>>();
            ids.sort();
            Err(ambiguous_lane_title_error(title, &ids))
        }
    }
}

fn no_lane(selector: &str) -> rusqlite::Error {
    sql_room_error(room_error(
        RoomStoreErrorCode::UnknownBlock,
        no_lane_message(selector),
    ))
}

fn no_lane_message(selector: &str) -> String {
    format!("no live lane matches {selector:?}; board(show) lists each lane's id and title")
}

pub(super) fn next_lane_position(op: &WriteOp<'_>) -> rusqlite::Result<i64> {
    op.conn.query_row(
        "SELECT COALESCE(MAX(position) + 1, 0) FROM board_lane WHERE agent = ?1",
        [op.agent],
        |row| row.get(0),
    )
}

pub(super) fn new_lane(
    id: String,
    title: String,
    position: i64,
    owning_flow: Option<String>,
) -> Lane {
    Lane {
        id,
        title,
        status: String::new(),
        position,
        rev: 0,
        last_seq: 0,
        updated_at: 0,
        owning_flow,
        retired_at: None,
    }
}

fn lane_value(op: &WriteOp<'_>, lane: Lane) -> rusqlite::Result<LaneValue> {
    let attachments = records::list_attachments(op.conn, op.agent, &lane.id)?;
    Ok(LaneValue { lane, attachments })
}

pub(super) fn revise(
    op: &WriteOp<'_>,
    before: Option<LaneValue>,
    mut after: LaneValue,
) -> rusqlite::Result<(blocks::Outcome, Change)> {
    let mut aspects = BTreeSet::new();
    let seq = op.advance(|_| {})?;
    let lane = &mut after.lane;
    let prior = before.as_ref();
    lane.rev = prior
        .map_or(0, |prior| prior.lane.rev)
        .checked_add(1)
        .ok_or_else(|| json_err("board lane rev exhausted"))?;
    lane.last_seq = seq;
    lane.updated_at = op.now;
    if let Some(prior) = prior {
        for (changed, aspect) in [
            (prior.lane.title != lane.title, LaneAspect::Title),
            (prior.lane.status != lane.status, LaneAspect::Status),
            (prior.lane.position != lane.position, LaneAspect::Position),
            (
                prior.attachments != after.attachments,
                LaneAspect::Attachments,
            ),
            (
                prior.lane.retired_at != lane.retired_at && lane.retired_at.is_some(),
                LaneAspect::Retired,
            ),
        ] {
            if changed {
                aspects.insert(aspect);
            }
        }
        if aspects.is_empty() {
            aspects.insert(LaneAspect::Revised);
        }
    } else {
        aspects.insert(LaneAspect::Created);
    }
    records::put_lane(op.conn, op.agent, lane)?;
    if prior.map_or(&[][..], |value| &value.attachments) != after.attachments {
        records::replace_attachments(op.conn, op.agent, &lane.id, &after.attachments)?;
    }
    let outcome = blocks::Outcome {
        seq,
        block_id: Some(lane.id.clone()),
        rev: Some(lane.rev),
        superseded: prior.is_some(),
    };
    let supersedes = prior.map(|value| value.lane.last_seq);
    Ok((
        outcome,
        Change::Lane {
            aspects,
            before,
            after: Revision {
                value: after,
                supersedes,
            },
        },
    ))
}

pub(super) fn replace(
    op: &WriteOp<'_>,
    mut input: LaneReplaceInput,
) -> rusqlite::Result<UpdateOutcome> {
    for wait in input
        .items
        .iter_mut()
        .flatten()
        .filter_map(|item| item.wait.as_mut())
    {
        ask_wait::prepare(op, wait)?;
    }
    validate_lane_input(op.conn, &input)?;
    replace_with(op, input, false, |_, items| Ok(items))
}

pub(super) fn replace_tool(
    op: &WriteOp<'_>,
    input: LaneReplaceInput<ToolLaneItemInput>,
) -> rusqlite::Result<UpdateOutcome> {
    validate_lane_header(&input)?;
    replace_with(op, input, true, |old, inputs| items::merge(op, old, inputs))
}

fn replace_with<I>(
    op: &WriteOp<'_>,
    input: LaneReplaceInput<I>,
    agent_tool: bool,
    prepare: impl FnOnce(&[Item], Vec<I>) -> rusqlite::Result<Vec<LaneItemInput>>,
) -> rusqlite::Result<UpdateOutcome> {
    let current = match input.id.as_deref() {
        Some(id) => Some(lane_by_id(op, id)?.ok_or_else(|| no_lane(id))?),
        None => lane_by_title(op, &input.title)?,
    };
    let before = current.map(|lane| lane_value(op, lane)).transpose()?;
    let mut lane = if let Some(before) = &before {
        before.lane.clone()
    } else {
        if records::list_live_lanes(op.conn, op.agent)?.len() >= BOARD_LANE_CAP {
            return sql_bail(
                RoomStoreErrorCode::Validation,
                format!(
                    "board.lanes exceeds the {BOARD_LANE_CAP}-lane cap; retire a closed lane first"
                ),
            );
        }
        new_lane(
            records::mint_unused_id(op.conn, op.agent, "ln")?,
            String::new(),
            next_lane_position(op)?,
            None,
        )
    };
    for attachment in &input.attach {
        if !attachment_exists(op.conn, attachment)? {
            return sql_bail(
                RoomStoreErrorCode::Validation,
                format!("lane.attach references unknown target {attachment:?}"),
            );
        }
    }
    lane.title = input.title;
    lane.status = input.status;
    let lane_id = lane.id.clone();
    let old_items = records::list_live_items(op.conn, op.agent, &lane_id)?;
    let inputs = input
        .items
        .map(|items| prepare(&old_items, items))
        .transpose()?;
    validate_lane_item_count(&inputs, !old_items.is_empty())?;
    if agent_tool {
        validate_lane_drops(&old_items, inputs.as_deref(), &input.drop)?;
    }
    let (outcome, change) = revise(
        op,
        before,
        LaneValue {
            lane,
            attachments: input.attach,
        },
    )?;
    let mut changes = vec![change];
    let mut notes = BoardEtaNotes::default();
    let replacement = inputs.is_some();
    let mut items = match inputs {
        Some(inputs) => items::replace(
            op,
            &lane_id,
            old_items,
            inputs,
            agent_tool,
            &mut changes,
            &mut notes,
        )?,
        None if agent_tool && !input.drop.is_empty() => {
            items::drop_named(op, old_items, &input.drop, &mut changes)?
        }
        None => old_items,
    };
    let evicted = if agent_tool && replacement {
        items::prune_done(op, &mut items, &mut changes)?
    } else {
        Vec::new()
    };
    op.log(outcome.seq, changes)?;
    Ok(update_outcome(outcome, items, notes).with_evictions(evicted))
}

pub(super) fn patch(
    op: &WriteOp<'_>,
    patch: LaneItemPatchInput,
    send_id: Option<&str>,
    fingerprint: &str,
) -> rusqlite::Result<UpdateOutcome> {
    if let Some(send_id) = send_id {
        validate_board_send_id(send_id)?;
        if let Some(outcome) = op.replay(send_id, fingerprint)? {
            return Ok(outcome);
        }
    }
    let (lane, mut items, target) = find_item(op, &patch)?;
    let mut notes = BoardEtaNotes::default();
    let eta_note = board_eta_note_input(patch.eta_ms, &patch.eta);
    let eta = patch.eta.as_deref().map(str::to_owned);
    let eta_ms = patch.eta_ms;
    let item = items::patch(op, &items[target], patch)?;
    let reference = item
        .wait
        .as_ref()
        .and_then(|wait| wait.reference.as_deref());
    if !eta_from_wait(op.conn, item.state, reference)? {
        notes.record_cap(item.state, eta_ms, eta.as_deref(), op.now);
    }
    let change = items::put(op, Some(&items[target]), &item)?;
    items[target] = item;
    let before = lane_value(op, lane)?;
    let (outcome, lane_change) = revise(op, Some(before.clone()), before)?;
    if let Some(valid) = eta_note {
        notes.observe_native(op.conn, op.agent, &items[target], valid)?;
    }
    op.log(
        outcome.seq,
        std::iter::once(lane_change).chain(change).collect(),
    )?;
    let outcome = update_outcome(outcome, items, notes);
    match send_id {
        Some(send_id) => op.record(send_id, fingerprint, outcome),
        None => Ok(outcome),
    }
}

/// The live item that an item op names, with its lane and the lane's items. An item's id
/// names it on the whole board, so the lane counts only for an item named by its text: an
/// agent that has the id often leaves the lane out, or names the one it looked at last.
fn find_item(
    op: &WriteOp<'_>,
    patch: &LaneItemPatchInput,
) -> rusqlite::Result<(Lane, Vec<Item>, usize)> {
    let named = match &patch.lane {
        Some(name) => lane_by_id(op, name)?
            .map(|lane| Ok(Some(lane)))
            .unwrap_or_else(|| lane_by_title(op, name))?,
        None => None,
    };
    if let Some(lane) = &named {
        let items = records::list_live_items(op.conn, op.agent, &lane.id)?;
        let key = normalize_lane_item_text(&patch.item);
        let target = items
            .iter()
            .position(|item| normalize_lane_item_text(&item.text) == key)
            .or_else(|| items.iter().position(|item| item.id == patch.item));
        if let Some(target) = target {
            return Ok((lane.clone(), items, target));
        }
    }
    let by_id = records::get_item(op.conn, op.agent, &patch.item)?;
    if let Some(item) = &by_id {
        if let Some(lane) = lane_by_id(op, &item.lane_id)? {
            let items = records::list_live_items(op.conn, op.agent, &lane.id)?;
            if let Some(target) = items.iter().position(|other| other.id == item.id) {
                return Ok((lane, items, target));
            }
        }
    }
    let refusal = match (&patch.lane, &named) {
        (_, Some(lane)) => format!(
            "lane {:?} has no item {:?} (address an item by its id or exact text)",
            lane.title, patch.item
        ),
        (Some(name), None) => no_lane_message(name),
        (None, None) => format!(
            "no item on your board has the id {:?}; an item named by its text also needs its lane (id or title)",
            patch.item
        ),
    };
    Err(item_gone(op, named.is_some(), &patch.item, by_id, refusal)?)
}

/// The refusal for an item op that names no live item. If the selector is the id of an
/// item that was removed, or whose lane was retired, it says so: nothing else tells that
/// to a caller with an id from an earlier reply. `refusal` is the message without that.
fn item_gone(
    op: &WriteOp<'_>,
    lane_found: bool,
    selector: &str,
    item: Option<Item>,
    refusal: String,
) -> rusqlite::Result<rusqlite::Error> {
    let refuse =
        |message: String| sql_room_error(room_error(RoomStoreErrorCode::UnknownBlock, message));
    let Some(item) = item else {
        // An unknown lane stays the main fault when the item isn't found either.
        return Ok(refuse(if lane_found {
            format!(
                "{refusal}; no lane on your board, retired lanes included, holds an item with id {selector:?}"
            )
        } else {
            refusal
        }));
    };
    let Some(home) = records::get_lane(op.conn, op.agent, &item.lane_id)? else {
        return Ok(refuse(refusal));
    };
    if home.retired_at.is_none() {
        return Ok(refuse(format!(
            "{refusal}; item {:?} ({:?}) was removed from lane {:?} ({}). To track it again, add it with an add_item op",
            item.id, item.text, home.title, home.id
        )));
    }
    Ok(refuse(format!(
        "{refusal}; item {:?} ({:?}) is in retired lane {:?} ({}), which can't be changed. To keep tracking it, add it to a live lane with an add_item op",
        item.id, item.text, home.title, home.id
    )))
}

/// Every `drop` id must name an item in the lane. A replacement list may omit
/// done items freely, but may only omit an open item by naming it in `drop`.
fn validate_lane_drops(
    old_items: &[Item],
    inputs: Option<&[LaneItemInput]>,
    drop: &[String],
) -> rusqlite::Result<()> {
    let unknown = drop
        .iter()
        .filter(|id| !old_items.iter().any(|item| &item.id == *id))
        .map(String::as_str)
        .collect::<Vec<_>>();
    if !unknown.is_empty() {
        return sql_bail(
            RoomStoreErrorCode::Validation,
            format!(
                "lane.drop names ids this lane doesn't hold: {}. Send board(verb=\"show\", lane=...) for its item ids.",
                unknown.join(", ")
            ),
        );
    }
    let Some(inputs) = inputs else {
        return Ok(());
    };
    let (claimed, _) = items::claims(old_items, inputs, true);
    let dropped = old_items
        .iter()
        .zip(claimed)
        .filter(|(item, claimed)| {
            !claimed && item.state != BoardLaneItemState::Done && !drop.contains(&item.id)
        })
        .map(|(item, _)| format!("{} {:?}", item.id, item.text))
        .collect::<Vec<_>>();
    if !dropped.is_empty() {
        return sql_bail(
            RoomStoreErrorCode::Validation,
            format!(
                "this lane op leaves out open items: {}. Restate each one in lane.items, or name its id in lane.drop to remove it. To add one item, use add_item.",
                dropped.join("; ")
            ),
        );
    }
    Ok(())
}

/// Append one item to a live lane; the agent tool can evict done items for space.
pub(super) fn add_item(
    op: &WriteOp<'_>,
    input: LaneItemAddInput,
    agent_tool: bool,
) -> rusqlite::Result<UpdateOutcome> {
    let LaneItemAddInput { lane, mut item } = input;
    if let Some(wait) = item.wait.as_mut() {
        ask_wait::prepare(op, wait)?;
    }
    validate_lane_item(op.conn, &item)?;
    let lane = match lane_by_id(op, &lane)? {
        Some(found) => found,
        None => lane_by_title(op, &lane)?.ok_or_else(|| no_lane(&lane))?,
    };
    let mut items = records::list_live_items(op.conn, op.agent, &lane.id)?;
    // A same-text item already means "this item" to a lane op, so a second one
    // would make the text ambiguous.
    let key = normalize_lane_item_text(&item.text);
    if let Some(existing) = items
        .iter()
        .find(|old| normalize_lane_item_text(&old.text) == key)
    {
        return sql_bail(
            RoomStoreErrorCode::Validation,
            format!(
                "the lane already has this item: {} {:?}. Change it with the item op instead.",
                existing.id, existing.text
            ),
        );
    }
    if !agent_tool && items.len() >= BOARD_LANE_ITEM_CAP {
        return lane_item_cap_refusal();
    }
    let position = items
        .iter()
        .map(|old| old.position.saturating_add(1))
        .max()
        .unwrap_or(0);
    let mut changes = Vec::new();
    let mut notes = BoardEtaNotes::default();
    let (added, eta_note) = items::write(
        op,
        &lane.id,
        None,
        usize::try_from(position).unwrap_or(items.len()),
        item,
        &mut changes,
        &mut notes,
    )?;
    let before = lane_value(op, lane)?;
    let (outcome, lane_change) = revise(op, Some(before.clone()), before)?;
    if let Some(valid) = eta_note {
        notes.observe_native(op.conn, op.agent, &added, valid)?;
    }
    let summary = ItemSummary {
        id: added.id.clone(),
        text: added.text.clone(),
    };
    items.push(added);
    let evicted = if agent_tool {
        items::prune_done(op, &mut items, &mut changes)?
    } else {
        Vec::new()
    };
    op.log(
        outcome.seq,
        std::iter::once(lane_change).chain(changes).collect(),
    )?;
    let mut outcome = update_outcome(outcome, items, notes).with_evictions(evicted);
    outcome.item = Some(summary);
    Ok(outcome)
}

impl UpdateOutcome {
    fn with_evictions(mut self, evicted: Vec<String>) -> Self {
        if !evicted.is_empty() {
            let note = self.note.get_or_insert_with(String::new);
            if !note.is_empty() {
                note.push('\n');
            }
            note.push_str(&format!(
                "removed done items to stay within 25: {}",
                evicted.join(", ")
            ));
        }
        self
    }
}

fn update_outcome(
    outcome: blocks::Outcome,
    items: Vec<Item>,
    notes: BoardEtaNotes,
) -> UpdateOutcome {
    UpdateOutcome {
        outcome,
        items: Some(
            items
                .into_iter()
                .map(|item| ItemSummary {
                    id: item.id,
                    text: item.text,
                })
                .collect(),
        ),
        item: None,
        note: notes.text(None),
    }
}

pub(super) fn final_items(
    conn: &Connection,
    agent: &str,
    lane_id: &str,
) -> rusqlite::Result<Option<Value>> {
    if records::get_lane(conn, agent, lane_id)?.is_none_or(|lane| lane.retired_at.is_some()) {
        return Ok(None);
    }
    let items = records::list_live_items(conn, agent, lane_id)?
        .into_iter()
        .map(|item| ItemSummary {
            id: item.id,
            text: item.text,
        })
        .collect::<Vec<_>>();
    Ok(Some(serde_json::to_value(items).map_err(json_err)?))
}

pub(super) fn retire_selected(
    op: &WriteOp<'_>,
    selector: LaneSelector,
) -> rusqlite::Result<blocks::Outcome> {
    let lane = match selector {
        LaneSelector::Id(id) => lane_by_id(op, &id)?.ok_or_else(|| no_lane(&id))?,
        LaneSelector::Title(title) => lane_by_title(op, &title)?.ok_or_else(|| no_lane(&title))?,
    };
    retire(op, lane, op.actor())
}

pub(super) fn retire(
    op: &WriteOp<'_>,
    lane: Lane,
    actor: Actor,
) -> rusqlite::Result<blocks::Outcome> {
    if let Some(owner) = lane.owning_flow.as_deref() {
        if !matches!(&actor, Actor::Flow { flow_id } if flow_id == owner) {
            return sql_bail(
                RoomStoreErrorCode::Forbidden,
                "Only the flow that created this lane can retire it. Nothing changed.",
            );
        }
    }
    let before = lane_value(op, lane)?;
    let mut after = before.clone();
    after.lane.retired_at = Some(op.now);
    let mut changes = Vec::new();
    for item in records::list_live_items(op.conn, op.agent, &after.lane.id)? {
        let mut retired = item.clone();
        retired.retired_at = Some(op.now);
        changes.extend(items::put(op, Some(&item), &retired)?);
    }
    let (outcome, lane_change) = revise(op, Some(before), after)?;
    changes.push(lane_change);
    op.log_as(outcome.seq, actor, changes)?;
    Ok(outcome)
}

pub(super) fn decline(
    conn: &Connection,
    caller: &RoomIdentity,
    input: PeerWaitDeclineInput,
    now: i64,
) -> rusqlite::Result<blocks::Outcome> {
    // The item must still name the agent whose session made the request.
    // Check both in the writer transaction, even for a repeated decline.
    let link = input.r#ref.strip_prefix("item:").unwrap_or_default();
    let item_missing = || {
        sql_room_error(room_error(
            RoomStoreErrorCode::ItemNotFound,
            "item not found",
        ))
    };
    let target = match item_refs::full_link(conn, link) {
        Ok(target) => target,
        Err(error) if err(&error).code == RoomStoreErrorCode::Validation => {
            return Err(item_missing())
        }
        Err(error) => return Err(error),
    };
    let item = records::resolve_item(conn, &target)?
        .filter(|item| item.retired_at.is_none())
        .ok_or_else(item_missing)?;
    let (waiting_agent, _) = target.split_once('/').expect("resolved item ref");
    let op = WriteOp {
        conn,
        owner: caller,
        agent: waiting_agent,
        now,
        fleet_waits: None,
    };
    let lane = lane_by_id(&op, &item.lane_id)?.ok_or_else(item_missing)?;
    // An owner can end the wait (done, active, or another wait) before the
    // decline arrives; say so rather than calling it a non-peer wait.
    if item.state != BoardLaneItemState::Blocked || item.wait.is_none() {
        return sql_bail(
            RoomStoreErrorCode::NotAPeerWait,
            "this item no longer waits on anyone, so there is nothing to decline",
        );
    }
    // A wait on an item of another board is a wait on the agent who owns that item.
    let Some((wait, peer)) = item.wait.as_ref().and_then(|wait| {
        let reference = wait.reference.as_deref()?;
        let peer = reference.strip_prefix("peer:").or_else(|| {
            let (agent, _) = reference.strip_prefix("item:")?.split_once('/')?;
            (agent != waiting_agent).then_some(agent)
        })?;
        Some((wait, peer))
    }) else {
        return sql_bail(
            RoomStoreErrorCode::NotAPeerWait,
            "only a wait on an agent, or on an item of that agent's board, can be declined",
        );
    };
    let waited_on = match resolve_board_peer_id(conn, peer) {
        Ok(id) => Some(id),
        Err(error) if err(&error).code == RoomStoreErrorCode::Validation => None,
        Err(error) => return Err(error),
    };
    let caller_agent = live_agent_id_for_residence(conn, caller)?;
    let Some(caller_agent) = caller_agent.filter(|agent| Some(agent) == waited_on.as_ref()) else {
        return sql_bail(
            RoomStoreErrorCode::NotWaitedOn,
            "this wait does not name you or an item of your board",
        );
    };
    if crate::residence_session::local_board_residence(conn, &caller_agent)?
        .as_ref()
        .is_none_or(|(harness, session)| {
            *harness != caller.harness || *session != caller.session_id
        })
    {
        return sql_bail(
            RoomStoreErrorCode::NotWaitedOn,
            "this wait does not name you or an item of your board",
        );
    }
    require_board_writable(conn, waiting_agent)?;
    if wait.declined_by.as_deref() == Some(&caller_agent) {
        return Ok(blocks::Outcome {
            seq: lane.last_seq,
            block_id: Some(lane.id),
            rev: Some(lane.rev),
            superseded: false,
        });
    }
    let mut changed = item.clone();
    changed.wait = Some(Wait {
        declined_by: Some(caller_agent.clone()),
        declined_at: Some(now),
        declined_reason: Some(input.reason),
        ..wait.clone()
    });
    items::set_item_timestamps(now, Some(&item), &mut changed);
    let item_change = items::put(&op, Some(&item), &changed)?;
    let lane = lane_value(&op, lane)?;
    let (outcome, lane_change) = revise(&op, Some(lane.clone()), lane)?;
    op.log_as(
        outcome.seq,
        Actor::Agent {
            agent: caller_agent,
            session: caller.session_id.clone(),
        },
        std::iter::once(lane_change).chain(item_change).collect(),
    )?;
    Ok(outcome)
}
