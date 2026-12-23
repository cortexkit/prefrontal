use super::*;

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Outcome {
    pub seq: i64,
    pub(super) block_id: Option<String>,
    pub(super) rev: Option<i64>,
    pub(super) superseded: bool,
}

pub(super) fn post(
    op: &WriteOp<'_>,
    input: &BoardPostInput,
    in_update: bool,
) -> rusqlite::Result<Outcome> {
    validate_board_send_id(&input.send_id)?;
    if let Some(raw_text) = input.text.as_deref() {
        if in_update
            || input.block_type.is_some()
            || input.props.is_some()
            || input.block_id.is_some()
        {
            return sql_bail(
                RoomStoreErrorCode::InvalidRequest,
                "board.post accepts either text or a block payload, not both",
            );
        }
        let (text, truncated) = clamp_status_text(input.lane, raw_text);
        let fingerprint = request_fingerprint(json!({
            "operation": "board.post", "lane": input.lane.as_str(), "text": text,
        }));
        if let Some(outcome) = op.replay(&input.send_id, &fingerprint)? {
            return Ok(outcome);
        }
        validate_post_lane(input.lane, None)?;
        ensure_payload_bytes(&text, POST_TEXT_MAX_BYTES, "board post text")?;
        let seq = op.advance(|board| {
            if truncated {
                board.status_truncations = board.status_truncations.saturating_add(1);
                board.health_present = true;
            }
        })?;
        hold(op, seq, input.lane, None, Some(&text), None)?;
        return op.record(
            &input.send_id,
            &fingerprint,
            Outcome {
                seq,
                block_id: None,
                rev: None,
                superseded: false,
            },
        );
    }

    let kind = input
        .block_type
        .as_deref()
        .filter(|kind| !kind.trim().is_empty())
        .ok_or_else(|| {
            sql_room_error(room_error(
                RoomStoreErrorCode::InvalidRequest,
                "kind is required for a board block post",
            ))
        })?;
    let block_id = input.block_id.as_deref();
    let empty = json!({});
    let props = input.props.as_ref().unwrap_or(&empty);
    let fingerprint = board_post_request_fingerprint(input.lane, kind, input.rev, props, block_id);
    if let Some(outcome) = op.replay(&input.send_id, &fingerprint)? {
        return Ok(outcome);
    }
    validate_post_lane(input.lane, Some(kind))?;
    ensure_payload_bytes(kind, 256, "board kind")?;
    if input.lane == BoardWriteLane::Status {
        validate_status_main_props(props)?;
    }
    let props = serde_json::to_string(props).map_err(json_err)?;
    ensure_payload_bytes(&props, MINUTES_MAX_BYTES, "board props")?;
    let current = if let Some(id) = block_id {
        ensure_payload_bytes(id, 512, "block_id")?;
        if id.trim().is_empty() {
            return sql_bail(
                RoomStoreErrorCode::InvalidRequest,
                "block_id must be non-empty when supplied",
            );
        }
        if records::get_lane(op.conn, op.agent, id)?.is_some() {
            return sql_bail(
                RoomStoreErrorCode::InvalidRequest,
                "That block id belongs to a lane. Change lanes with the board lane op, not board.post.",
            );
        }
        let current = records::get_block(op.conn, op.agent, id)?;
        if current.is_none() && id.starts_with("ih_") {
            return sql_bail(
                RoomStoreErrorCode::InvalidRequest,
                "Block ids starting with `ih_` are reserved for converted board history. Pick another blockId.",
            );
        }
        current
    } else if in_update {
        return sql_bail(
            RoomStoreErrorCode::InvalidRequest,
            "An update names the block it changes: add its blockId.",
        );
    } else {
        None
    };
    let rev = input.rev.unwrap_or_else(|| {
        current
            .as_ref()
            .map_or(1, |block| block.rev.saturating_add(1))
    });
    if rev <= 0 || current.as_ref().is_some_and(|block| rev <= block.rev) {
        return sql_bail(
            RoomStoreErrorCode::InvalidRequest,
            format!(
                "board rev {rev} must be positive and higher than the board's current revision"
            ),
        );
    }
    let seq = op.advance(|_| {})?;
    let superseded = current.is_some();
    if let Some(id) = block_id {
        let block = Block {
            block_id: id.to_string(),
            lane: input.lane.board_lane(),
            kind: kind.to_string(),
            props,
            rev,
            updated_at: op.now,
            last_seq: seq,
            retired_at: None,
        };
        if block.lane == BoardLane::Status && block.kind == "status" {
            crate::agent_details::record_native_status_in_tx(
                op.conn,
                op.agent,
                &block.props,
                op.now,
            )?;
        }
        let mut changes = cap_retirements(op, &block)?;
        records::put_block(op.conn, op.agent, &block)?;
        changes.push(block_change(BlockAspect::Posted, current, block));
        op.log(seq, changes)?;
    } else {
        hold(op, seq, input.lane, Some(kind), None, Some(&props))?;
    }
    op.record(
        &input.send_id,
        &fingerprint,
        Outcome {
            seq,
            block_id: input.block_id.clone(),
            rev: Some(rev),
            superseded,
        },
    )
}

fn validate_post_lane(lane: BoardWriteLane, kind: Option<&str>) -> rusqlite::Result<()> {
    if matches!(
        lane,
        BoardWriteLane::Asks | BoardWriteLane::Work | BoardWriteLane::Lanes
    ) || matches!(kind, Some("ask" | "work" | "todos"))
    {
        return sql_bail(
            RoomStoreErrorCode::InvalidRequest,
            "asks/work are projected lanes and lane blocks must use the board lane op",
        );
    }
    Ok(())
}

fn hold(
    op: &WriteOp<'_>,
    seq: i64,
    lane: BoardWriteLane,
    kind: Option<&str>,
    text: Option<&str>,
    props: Option<&str>,
) -> rusqlite::Result<()> {
    op.conn.execute(
        "INSERT INTO board_held_post (agent, op_seq, lane, kind, text, props, at, actor)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
        params![
            op.agent,
            seq,
            lane.as_str(),
            kind,
            text,
            props,
            op.now,
            serde_json::to_string(&op.actor()).map_err(json_err)?
        ],
    )?;
    Ok(())
}

pub(super) fn retire(op: &WriteOp<'_>, input: &BoardRetireInput) -> rusqlite::Result<Outcome> {
    validate_board_send_id(&input.send_id)?;
    let fingerprint =
        request_fingerprint(json!({ "operation": "board.retire", "blockId": input.block_id }));
    if let Some(outcome) = op.replay(&input.send_id, &fingerprint)? {
        return Ok(outcome);
    }
    if input.block_id.trim().is_empty() {
        return sql_bail(
            RoomStoreErrorCode::InvalidRequest,
            "block_id must be non-empty",
        );
    }
    if let Some(lane) = records::get_lane(op.conn, op.agent, &input.block_id)?
        .filter(|lane| lane.retired_at.is_none())
    {
        let outcome = lanes::retire(op, lane, op.actor())?;
        return op.record(&input.send_id, &fingerprint, outcome);
    }
    let Some(before) =
        records::get_block(op.conn, op.agent, &input.block_id)?.filter(|b| b.retired_at.is_none())
    else {
        return sql_bail(
            RoomStoreErrorCode::UnknownBlock,
            format!("unknown live board block {}", input.block_id),
        );
    };
    let seq = op.advance(|_| {})?;
    let after = retired(&before, seq, op.now)?;
    let rev = after.rev;
    records::put_block(op.conn, op.agent, &after)?;
    op.log(
        seq,
        vec![block_change(BlockAspect::Retired, Some(before), after)],
    )?;
    op.record(
        &input.send_id,
        &fingerprint,
        Outcome {
            seq,
            block_id: Some(input.block_id.clone()),
            rev: Some(rev),
            superseded: true,
        },
    )
}

fn cap_retirements(op: &WriteOp<'_>, block: &Block) -> rusqlite::Result<Vec<Change>> {
    let single_status = block.lane == BoardLane::Status && block.kind == "status";
    if !single_status && block.lane != BoardLane::Artifacts {
        return Ok(Vec::new());
    }
    let mut ids = op.conn.prepare_cached(
        "SELECT block_id FROM board_block
          WHERE agent = +?1 AND lane = +?2 AND retired_at IS NULL AND block_id != ?3
           AND (NOT ?4 OR kind = 'status')
         ORDER BY updated_at, last_seq, block_id",
    )?;
    let ids = ids
        .query_map(
            params![op.agent, block.lane.as_str(), block.block_id, single_status],
            |row| row.get::<_, String>(0),
        )?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let retire_count = if single_status {
        ids.len()
    } else {
        // The incoming block is excluded from the candidates, including when a
        // live artifact is reposted in place. It will occupy exactly one slot.
        ids.len()
            .saturating_add(1)
            .saturating_sub(ARTIFACT_LIVE_CAP as usize)
    };
    let mut changes = Vec::with_capacity(retire_count);
    for id in ids.into_iter().take(retire_count) {
        let before = records::get_block(op.conn, op.agent, &id)?
            .ok_or(rusqlite::Error::QueryReturnedNoRows)?;
        let after = retired(&before, block.last_seq, op.now)?;
        records::put_block(op.conn, op.agent, &after)?;
        changes.push(block_change(BlockAspect::Retired, Some(before), after));
    }
    Ok(changes)
}

fn retired(block: &Block, seq: i64, now: i64) -> rusqlite::Result<Block> {
    let mut next = block.clone();
    next.rev = next.rev.checked_add(1).ok_or_else(|| {
        sql_room_error(room_error(
            RoomStoreErrorCode::InvalidRequest,
            "This board has used every revision number, so it can't take more changes. Nothing changed; report it to ALF, because the board needs a store repair.",
        ))
    })?;
    next.updated_at = now;
    next.last_seq = seq;
    next.retired_at = Some(now);
    Ok(next)
}

fn block_change(aspect: BlockAspect, before: Option<Block>, after: Block) -> Change {
    Change::Block {
        aspects: [aspect].into(),
        after: Revision {
            supersedes: before.as_ref().map(|block| block.last_seq),
            value: after,
        },
        before,
    }
}
