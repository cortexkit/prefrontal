use super::*;

pub(super) fn merge(
    op: &WriteOp<'_>,
    old_items: &[Item],
    inputs: Vec<ToolLaneItemInput>,
) -> rusqlite::Result<Vec<LaneItemInput>> {
    let mut ids = BTreeSet::new();
    inputs
        .into_iter()
        .map(|input| {
            let old = if let Some(id) = input.id.as_deref() {
                let Some(old) = old_items.iter().find(|old| old.id == id) else {
                    return sql_bail(
                        RoomStoreErrorCode::Validation,
                        format!("item {id:?} is not in this lane; send only ids of this lane's items, or a new item without an id"),
                    );
                };
                if !ids.insert(old.id.as_str()) {
                    return sql_bail(
                        RoomStoreErrorCode::Validation,
                        format!("item {id:?} appears more than once in items; send each item once"),
                    );
                }
                Some(old)
            } else {
                None
            };
            let Some(text) = input.text.or_else(|| old.map(|old| old.text.clone())) else {
                return sql_bail(
                    RoomStoreErrorCode::InvalidRequest,
                    "a new item needs text",
                );
            };
            let Some(state) = input.state.or_else(|| old.map(|old| old.state)) else {
                return sql_bail(
                    RoomStoreErrorCode::InvalidRequest,
                    "a new item needs a state: pending, active, blocked or done",
                );
            };
            let wait = match input.wait {
                Some(mut wait) => {
                    if let Some(wait) = wait.as_mut() {
                        label_board_wait(op.conn, wait)?;
                    }
                    wait
                }
                // A stored wait carries over only while the item stays blocked: closing
                // or unblocking an item by id drops it, as the item op does.
                None => old
                    .filter(|_| state == BoardLaneItemState::Blocked)
                    .and_then(|old| old.wait.as_ref())
                    .map(|wait| LaneWaitInput {
                        on: wait.on.clone(),
                        r#ref: wait.reference.clone(),
                    }),
            };
            let keep_eta = old.is_some() && input.eta_ms.is_none() && input.eta.0.is_none();
            let eta = if input.eta.0.is_none() && input.eta_ms == Some(None) {
                ItemTextPatch(Some(None))
            } else {
                input.eta
            };
            let merged = LaneItemInput {
                echoed_id: input.id,
                keep_eta,
                text,
                state,
                reopen: input.reopen,
                wait,
                eta_ms: input.eta_ms.flatten(),
                eta,
                follow_up: input.follow_up,
                note_ref: input
                    .note_ref
                    .unwrap_or_else(|| old.and_then(|old| old.note_ref.clone())),
            };
            validate_lane_item(op.conn, &merged)?;
            Ok(merged)
        })
        .collect()
}

/// Match each input to the existing item it keeps. Explicit id claims across
/// the whole input are reserved before a text match can take an item named by a
/// later input; only the first claim of an id wins. Returns which old items are
/// kept and, per input, the index of the old item it keeps.
pub(super) fn claims(
    old_items: &[Item],
    inputs: &[LaneItemInput],
    agent_tool: bool,
) -> (Vec<bool>, Vec<Option<usize>>) {
    let mut claimed = vec![false; old_items.len()];
    let mut matches = inputs
        .iter()
        .map(|input| {
            let id = input.echoed_id.as_deref()?;
            let index = old_items.iter().enumerate().position(|(index, old)| {
                !claimed[index] && (agent_tool || old.owning_flow.is_none()) && old.id == id
            })?;
            claimed[index] = true;
            Some(index)
        })
        .collect::<Vec<_>>();
    for (input, matched) in inputs.iter().zip(&mut matches) {
        if matched.is_some() {
            continue;
        }
        let key = normalize_lane_item_text(&input.text);
        if let Some(index) = old_items
            .iter()
            .enumerate()
            .position(|(index, old)| !claimed[index] && normalize_lane_item_text(&old.text) == key)
        {
            claimed[index] = true;
            *matched = Some(index);
        }
    }
    (claimed, matches)
}

pub(super) fn replace(
    op: &WriteOp<'_>,
    lane_id: &str,
    old_items: Vec<Item>,
    inputs: Vec<LaneItemInput>,
    agent_tool: bool,
    changes: &mut Vec<Change>,
    notes: &mut BoardEtaNotes,
) -> rusqlite::Result<Vec<Item>> {
    let (claimed, matches) = claims(&old_items, &inputs, agent_tool);
    let mut items = Vec::with_capacity(inputs.len());
    let mut eta_notes = Vec::new();
    for (position, (input, matched)) in inputs.into_iter().zip(matches).enumerate() {
        let old = matched.map(|index| &old_items[index]);
        let (item, eta_note) = write(op, lane_id, old, position, input, changes, notes)?;
        items.push(item);
        if let Some(valid) = eta_note {
            eta_notes.push((position, valid));
        }
    }
    for (old, claimed) in old_items.into_iter().zip(claimed) {
        if !claimed {
            changes.push(remove(op, old)?);
        }
    }
    for (position, valid) in eta_notes {
        notes.observe_native(op.conn, op.agent, &items[position], valid)?;
    }
    Ok(items)
}

pub(super) fn drop_named(
    op: &WriteOp<'_>,
    old_items: Vec<Item>,
    drop: &[String],
    changes: &mut Vec<Change>,
) -> rusqlite::Result<Vec<Item>> {
    let mut kept = Vec::with_capacity(old_items.len());
    for item in old_items {
        if drop.contains(&item.id) {
            changes.push(remove(op, item)?);
        } else {
            kept.push(item);
        }
    }
    Ok(kept)
}

fn remove(op: &WriteOp<'_>, item: Item) -> rusqlite::Result<Change> {
    delete(op, &item.id)?;
    Ok(dropped(item))
}

fn delete(op: &WriteOp<'_>, id: &str) -> rusqlite::Result<()> {
    op.conn.execute(
        "DELETE FROM board_item WHERE agent = ?1 AND id = ?2",
        params![op.agent, id],
    )?;
    records::reserve_item_id(op.conn, op.agent, id)
}

fn dropped(item: Item) -> Change {
    Change::Item {
        aspects: [ItemAspect::Dropped].into(),
        before: Some(item),
        after: None,
    }
}

/// Trim the prospective list after writes have established each item's change time.
pub(super) fn prune_done(
    op: &WriteOp<'_>,
    items: &mut Vec<Item>,
    changes: &mut Vec<Change>,
) -> rusqlite::Result<Vec<String>> {
    let excess = items.len().saturating_sub(BOARD_LANE_ITEM_CAP);
    if excess == 0 {
        return Ok(Vec::new());
    }
    let mut done: Vec<_> = items
        .iter()
        .filter(|item| item.state == BoardLaneItemState::Done)
        .collect();
    if done.len() < excess {
        return sql_bail(
            RoomStoreErrorCode::Validation,
            format!(
                "{} open items; the cap is {BOARD_LANE_ITEM_CAP}. Mark finished items done or move some to another lane",
                items.len() - done.len()
            ),
        );
    }
    done.sort_by_key(|item| item.changed_at);
    let mut evicted = Vec::with_capacity(excess);
    for item in done.into_iter().take(excess) {
        delete(op, &item.id)?;
        evicted.push(item.id.clone());
        // History records one change per id: a drop of the original item,
        // or no change if it did not exist before this op.
        let prior = changes.iter().position(|change| {
            matches!(change,
            Change::Item { after: Some(after), .. } if after.id == item.id)
        });
        let before = match prior.map(|index| changes.remove(index)) {
            Some(Change::Item { before, .. }) => before,
            _ => Some(item.clone()),
        };
        changes.extend(before.map(dropped));
    }
    items.retain(|item| !evicted.contains(&item.id));
    Ok(evicted)
}

/// Write one input item at `position`, keeping `old` when it names an existing
/// item and minting a new item otherwise. Returns the written item and whether
/// the input supplied an ETA worth a note once every item of the op is written.
pub(super) fn write(
    op: &WriteOp<'_>,
    lane_id: &str,
    old: Option<&Item>,
    position: usize,
    input: LaneItemInput,
    changes: &mut Vec<Change>,
    notes: &mut BoardEtaNotes,
) -> rusqlite::Result<(Item, Option<bool>)> {
    let mut item = match old {
        Some(old) => old.clone(),
        None => Item {
            id: records::mint_item_id(op.conn, op.agent)?,
            lane_id: lane_id.to_owned(),
            position: 0,
            text: String::new(),
            state: BoardLaneItemState::Pending,
            eta_ms: None,
            eta_pushback_count: 0,
            follow_up: None,
            note_ref: None,
            changed_at: op.now,
            content_changed_at: Some(op.now),
            owning_flow: None,
            retired_at: None,
            wait: None,
        },
    };
    validate_board_item_reopen(
        &item.id,
        item.state == BoardLaneItemState::Done,
        input.state,
        input.reopen,
    )?;
    let reference = input.wait.as_ref().and_then(|wait| wait.r#ref.as_deref());
    let derived = eta_from_wait(op.conn, input.state, reference)?;
    let eta_ms = if input.keep_eta {
        old.and_then(|old| old.eta_ms)
    } else {
        eta_for_update(
            op,
            input.state,
            input.eta_ms,
            &input.eta,
            old,
            reference,
            derived,
        )?
    };
    let unchanged_pm = reference.is_some_and(|reference| reference.starts_with("pm:"))
        && old.is_some_and(|old| old.state == input.state && wait_ref(old) == reference);
    fleet_waits::validate_board_wait_with_fleet(
        op.conn,
        op.owner,
        input.state,
        input.wait.as_ref(),
        unchanged_pm,
        eta_ms.is_some(),
        fleet_waits::WriteAdmission {
            fresh: op.fleet_waits,
            unchanged: old.is_some_and(|old| wait_ref(old) == reference),
        },
    )?;
    let wait = if unchanged_pm {
        item.wait.clone()
    } else {
        input
            .wait
            .map(|wait| inherited_wait(op.now, old, input.state, wait))
    };
    item.position = position as i64;
    item.text = input.text;
    item.state = input.state;
    item.wait = wait;
    item.eta_ms = eta_ms;
    count_eta_pushback(old, &mut item);
    item.follow_up = input.follow_up.or_else(|| item.follow_up.take());
    item.note_ref = input.note_ref;
    set_item_timestamps(op.now, old, &mut item);
    changes.extend(put(op, old, &item)?);
    if !derived {
        notes.record_cap(input.state, input.eta_ms, input.eta.as_deref(), op.now);
    }
    Ok((item, board_eta_note_input(input.eta_ms, &input.eta)))
}

pub(super) fn patch(
    op: &WriteOp<'_>,
    old: &Item,
    mut patch: LaneItemPatchInput,
) -> rusqlite::Result<Item> {
    patch.validate_changes()?;
    if let Some(wait) = patch.wait.as_mut() {
        label_board_wait(op.conn, wait)?;
    }
    // Repeating the state of a blocked item changes nothing, so it keeps its wait.
    if patch.state == Some(BoardLaneItemState::Blocked)
        && old.state == BoardLaneItemState::Blocked
        && patch.wait.is_none()
    {
        patch.state = None;
    }
    let state = patch.state.unwrap_or(old.state);
    validate_board_item_reopen(
        &old.id,
        old.state == BoardLaneItemState::Done,
        state,
        patch.reopen,
    )?;
    let reference = if patch.state.is_some() {
        patch.wait.as_ref().and_then(|wait| wait.r#ref.as_deref())
    } else {
        wait_ref(old)
    };
    let derived = eta_from_wait(op.conn, state, reference)?;
    validate_item_metadata(
        patch.eta_ms.filter(|_| !derived),
        patch.eta.as_deref().filter(|_| !derived),
        patch.follow_up.as_deref(),
        patch.note_ref.as_deref(),
    )?;
    let eta_ms = eta_for_update(
        op,
        state,
        patch.eta_ms,
        &patch.eta,
        Some(old),
        reference,
        derived,
    )?;
    let mut item = old.clone();
    if let Some(text) = patch.text {
        item.text = text;
    }
    if patch.state.is_some() {
        fleet_waits::validate_board_wait_with_fleet(
            op.conn,
            op.owner,
            state,
            patch.wait.as_ref(),
            false,
            eta_ms.is_some(),
            fleet_waits::WriteAdmission {
                fresh: op.fleet_waits,
                unchanged: wait_ref(old) == reference,
            },
        )?;
        item.state = state;
        item.wait = patch
            .wait
            .map(|wait| inherited_wait(op.now, Some(old), state, wait));
        item.note_ref = patch.note_ref.or(item.note_ref);
    }
    item.eta_ms = eta_ms;
    count_eta_pushback(Some(old), &mut item);
    item.follow_up = patch.follow_up.or_else(|| item.follow_up.take());
    set_item_timestamps(op.now, Some(old), &mut item);
    Ok(item)
}

fn wait_ref(item: &Item) -> Option<&str> {
    item.wait
        .as_ref()
        .and_then(|wait| wait.reference.as_deref())
}

// Only the owner ops call this, after capping the written ETA. Wait-derived
// dates are computed when reading the board, not stored here.
fn count_eta_pushback(old: Option<&Item>, item: &mut Item) {
    if old
        .and_then(|old| old.eta_ms)
        .zip(item.eta_ms)
        .is_some_and(|(before, after)| after > before)
    {
        item.eta_pushback_count = item.eta_pushback_count.saturating_add(1);
    }
}

fn eta_for_update(
    op: &WriteOp<'_>,
    state: BoardLaneItemState,
    eta_ms: Option<i64>,
    eta: &ItemTextPatch,
    old: Option<&Item>,
    reference: Option<&str>,
    derived: bool,
) -> rusqlite::Result<Option<i64>> {
    let supplied = item_eta_input(eta_ms, eta.as_deref()).map(|mut value| {
        if state != BoardLaneItemState::Done
            && cap_board_item_eta(&mut value, op.now).is_some()
            && derived
        {
            return None;
        }
        value
    });
    match supplied {
        Ok(value) if value.is_some() || eta.is_clear() => return Ok(value),
        Err(error) if !derived => return Err(error),
        _ => {}
    }
    Ok(old
        .filter(|old| wait_ref(old) == reference)
        .and_then(|old| old.eta_ms))
}

pub(in crate::rooms::board_owner) fn inherited_wait(
    now: i64,
    old: Option<&Item>,
    state: BoardLaneItemState,
    input: LaneWaitInput,
) -> Wait {
    let same_ref = old
        .and_then(|old| old.wait.as_ref())
        .filter(|wait| wait.reference == input.r#ref);
    let mut wait =
        if let Some(same_wait) = same_ref.filter(|_| old.is_some_and(|old| old.state == state)) {
            same_wait.clone()
        } else {
            Wait {
                reference: input.r#ref,
                on: String::new(),
                since: same_ref.map_or(now, |wait| wait.since),
                declined_by: None,
                declined_at: None,
                declined_reason: None,
                resolution: None,
                resolution_note: None,
                resolved_at: None,
            }
        };
    wait.on = input.on;
    wait
}

pub(in crate::rooms::board_owner) fn set_item_timestamps(
    now: i64,
    old: Option<&Item>,
    item: &mut Item,
) {
    let Some(old) =
        old.filter(|old| old.text == item.text && old.state == item.state && old.wait == item.wait)
    else {
        item.changed_at = now;
        item.content_changed_at = Some(now);
        return;
    };
    if old.eta_ms != item.eta_ms || old.follow_up != item.follow_up || old.note_ref != item.note_ref
    {
        // A pre-upgrade item has no content timestamp. Keep its old baseline
        // before replacing changed_at on the first metadata-only edit.
        item.content_changed_at = Some(old.content_changed_at.unwrap_or(old.changed_at));
        item.changed_at = now;
    }
}

pub(in crate::rooms::board_owner) fn put(
    op: &WriteOp<'_>,
    before: Option<&Item>,
    after: &Item,
) -> rusqlite::Result<Option<Change>> {
    if before == Some(after) {
        return Ok(None);
    }
    records::put_item(op.conn, op.agent, after)?;
    Ok(records::item_change(before, after))
}
