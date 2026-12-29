use std::{
    collections::{BTreeMap, HashMap},
    sync::Arc,
};

use prefrontal_core::rooms::types::RoomKind;
use prefrontal_core_store::change_journal::{
    JournalKey, JournalReplay, JournalWatch, ReplayedEntity,
};
use serde_json::{json, Value};

use super::{
    baseline_of, blocking, changes_notice, encode, snapshot_version, stamp_notice,
    terminal_records, Baseline, Cursor, HandlerOutcome, ReadFailure, RoomExtras, SnapshotKind,
    Watch, NOTICE_BOUND,
};

/// Replay the entities journaled since the cursor, or resync if the journal
/// and the served rows cannot describe the same observation.
pub(super) async fn replay(
    w: &Watch,
    kind: SnapshotKind,
    journal: &Arc<JournalWatch>,
    cursor: &Cursor,
    scope: &str,
) -> Result<Option<(Vec<u8>, Baseline, RoomExtras)>, HandlerOutcome> {
    let mut clock = if kind != SnapshotKind::Rooms {
        Some(w.registry.snapshot_clock().await)
    } else {
        None
    };
    let store = &w.state.store;
    let before = store.change_feed().current_seq();
    let held = Arc::clone(journal);
    let seq = cursor.seq;
    let operator = w.operator();
    let answer = blocking(move || {
        held.evaluate_now(|evaluation| {
            (
                evaluation.label(),
                evaluation.replay_for_caller(seq, operator),
            )
        })
    })
    .await;
    let Some(Ok((label, JournalReplay::Changes(entities)))) = answer else {
        return Ok(None);
    };
    let (rows, pending) = w
        .read_rows(kind)
        .await
        .map_err(ReadFailure::subscribe_outcome)?;
    let asker = w
        .params
        .get("askerSessionID")
        .and_then(Value::as_str)
        .map(str::to_string);
    let room_kind = w
        .params
        .get("kind")
        .and_then(Value::as_str)
        .and_then(RoomKind::parse);
    let passes = |entity: &ReplayedEntity| {
        entity.keys.iter().any(|key: &JournalKey| match kind {
            SnapshotKind::Asks => key.passes_pending_for_user(asker.as_deref()),
            SnapshotKind::Rooms => key.passes_room_kind(room_kind),
            SnapshotKind::Notices => true,
        })
    };
    let versions: BTreeMap<String, u64> = entities
        .iter()
        .filter(|entity| passes(entity))
        .map(|entity| (entity.id.clone(), entity.seq))
        .collect();
    if kind == SnapshotKind::Notices && versions.is_empty() {
        // Check after reading the page so mutes that lapse during the read are
        // covered too. A deadline can change the page without a feed entry.
        // The cursor cannot tell whether the app already saw the expiry, so
        // this may resync an up-to-date app until the mute row is cleaned up.
        let store = Arc::clone(store);
        let elapsed =
            blocking(move || store.has_elapsed_user_notice_mutes(crate::now_ms() as i64)).await;
        if !matches!(elapsed, Some(Ok(false))) {
            return Ok(None);
        }
    }
    let current: HashMap<&str, &Value> = rows.iter().map(|(id, row)| (id.as_str(), row)).collect();
    let terminal = if kind == SnapshotKind::Asks {
        let departed: Vec<_> = versions
            .keys()
            .filter(|id| !current.contains_key(id.as_str()))
            .cloned()
            .collect();
        // A departure from a full window can expose an unchanged ask that
        // isn't in the journal. Replay cannot tell what the phone had, so resync.
        if rows.len() + departed.len() > prefrontal_core_store::APP_ASK_PAGE_SIZE {
            return Ok(None);
        }
        terminal_records(&w.state, departed, w.hire_change_titles())
            .await
            .map_err(ReadFailure::subscribe_outcome)?
    } else {
        Vec::new()
    };
    // Never install a baseline that includes newer rows absent from the replay.
    if !store.replay_observation_unchanged(before) {
        return Ok(None);
    }
    let mut terminal: HashMap<String, Value> = terminal
        .into_iter()
        .filter_map(|row| Some((row.get("requestID")?.as_str()?.to_string(), row)))
        .collect();
    let mut changed = Vec::new();
    let mut removed = Vec::new();
    for (id, version) in versions {
        match (current.get(id.as_str()), kind.removed_field()) {
            (Some(row), _) => changed.push(json!({"row": row, "version": version})),
            (None, Some(field)) => removed.push(json!({field: id, "version": version})),
            (None, None) => {
                if let Some(row) = terminal.remove(&id) {
                    changed.push(json!({"row": row, "version": version}));
                }
            }
        }
    }
    let version = clock.as_mut().map(|clock| snapshot_version(clock, store));
    if let Some(version) = &version {
        for entry in changed.iter_mut().chain(removed.iter_mut()) {
            entry["version"] = version["seq"].clone();
        }
    }
    let cursor = w.cursor(label, scope);
    let ids = rows.iter().map(|(id, _)| id.clone()).collect();
    let body = encode(&stamp_notice(
        pending.attach(changes_notice(kind, &cursor, changed, removed, ids)),
        version.as_ref(),
    ));
    if body.len() > NOTICE_BOUND {
        return Ok(None);
    }
    Ok(Some((body, baseline_of(&rows), pending)))
}
