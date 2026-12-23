use super::*;

/// Address the open questions and running children of the session `old` to
/// `new`. A child names its parent again on each new question, so without the
/// second update the parent couldn't answer what it asks after the change.
pub(crate) fn rehome_open_routes(
    conn: &rusqlite::Connection,
    old: &str,
    new: &str,
) -> rusqlite::Result<()> {
    conn.execute(
        "UPDATE ask_requests SET parent_session_id=?2
         WHERE parent_session_id=?1 AND answered_at IS NULL AND canceled_at IS NULL AND auto_proceeded_at IS NULL",
        params![old, new],
    )?;
    conn.execute(
        "UPDATE manager_task SET parent_session_id=?2
         WHERE parent_session_id=?1 AND task_state NOT IN ('completed','error','cancelled','interrupt')",
        params![old, new],
    )?;
    Ok(())
}

/// A worker's decision route is its parent's session. The flip moved the parent
/// to a new session while open child asks and running children still named the
/// old one, so the new residence saw no pending questions and the renudge kept
/// addressing the vacated session. The flip is the one place that
/// knows both addresses, so it re-addresses every open route in its own
/// transaction; answered, canceled, and terminal rows keep their history.
pub(super) fn rehome_parent_routes_after_flip(
    transaction: &rusqlite::Transaction<'_>,
    flip: &ResidenceFlipRow,
) -> rusqlite::Result<()> {
    let session_of = |address: Option<&str>| {
        address
            .and_then(|json| serde_json::from_str::<serde_json::Value>(json).ok())
            .and_then(|value| {
                value
                    .get("session")
                    .and_then(|s| s.as_str())
                    .map(str::to_string)
            })
            .filter(|session| !session.is_empty())
    };
    let (Some(old), Some(new)) = (
        session_of(flip.source_address_json.as_deref()),
        session_of(Some(flip.destination_address_json.as_str())),
    ) else {
        return Ok(());
    };
    if old == new {
        return Ok(());
    }
    rehome_open_routes(transaction, &old, &new)?;
    // A completion or renudge wake already armed for the old session carries
    // the address twice: the route column and the executable payload the host
    // replays verbatim. Both must move, and a wake the host may already hold
    // under its id cannot change bytes under that id (the plugin's dedup ledger
    // refuses a payload hash mismatch), so the old row is superseded and a new
    // edition is minted addressed to the new session, born due for the
    // reconciler the way a recorded-then-crashed intent is (sent_pending with
    // next_reconcile_at set); the redrive finds the host has no record of the
    // new id and sends it. A late outcome for the old row loses its
    // compare-and-set against `superseded`. Delivered and terminal wakes are
    // history and stay as they were.
    let short_flip: String = flip.flip_id.chars().take(8).collect();
    transaction.execute(
        "INSERT INTO effect_intent (
             effect_id, task_id, effect_type, target_session, owner_provider, intent_epoch,
             transport, payload_json, status, result_json, error_code, error_json,
             reconcile_attempts, next_reconcile_at, reconcile_deadline, terminal_reason,
             created_at, settled_at, room_prompt_edition, room_dispatch_started_at,
             hold_reason, hold_policy_revision, hold_recheck_at)
         SELECT effect_id || '-rehome-' || ?3, task_id, effect_type, ?2, owner_provider, intent_epoch,
             transport, json_set(payload_json, '$.target_session_id', ?2), 'sent_pending', NULL, NULL, NULL,
             0, ?4, reconcile_deadline, NULL,
             ?4, NULL, room_prompt_edition, NULL,
             hold_reason, hold_policy_revision, hold_recheck_at
         FROM effect_intent
         WHERE target_session=?1
           AND effect_type IN ('notify_parent','renudge_parent')
           AND status IN ('not_sent','sent_pending')",
        params![old, new, short_flip, flip.updated_at_ms],
    )?;
    transaction.execute(
        "UPDATE effect_intent
         SET status='superseded', terminal_reason='rehomed_by_flip:' || ?3, settled_at=?4
         WHERE target_session=?1
           AND effect_type IN ('notify_parent','renudge_parent')
           AND status IN ('not_sent','sent_pending')",
        params![old, new, short_flip, flip.updated_at_ms],
    )?;
    Ok(())
}
