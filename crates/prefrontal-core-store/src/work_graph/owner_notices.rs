//! Durable notices to a spec campaign's owner.
//!
//! The effect id is the idempotency key: the same id never notifies
//! twice, even after the inbox acceptance receipt has aged out. This
//! covers both the awaiting-verification wake and the owner notices
//! posted when a graph closes or re-arms.

use super::*;
use crate::inbox::CoreNoticeOutcome;

fn epic_failure_notice_fingerprint(failure: &WorkEpicFailure) -> String {
    payload_hash(
        &serde_json::json!([
            failure.item_id,
            failure.attempt_ordinal,
            failure.failure_reason
        ])
        .to_string(),
    )
}

impl AlfonsoCoreStore {
    /// Find failures whose current reason still needs a caller wake.
    pub fn list_epic_failures_needing_notice(
        &self,
        campaign_id: &str,
    ) -> Result<Vec<WorkEpicFailure>, WorkGraphStoreError> {
        self.with_read(|conn| {
            let mut stmt = conn.prepare_cached(
                "SELECT * FROM work_epic_failure WHERE campaign_id=?1 ORDER BY created_at,epic_id",
            )?;
            let mut rows = stmt.query([campaign_id])?;
            let mut pending = Vec::new();
            while let Some(row) = rows.next()? {
                let failure = row_to_epic_failure(row)?;
                let filed: Option<String> = row.get("filed_notice_fingerprint")?;
                if filed.is_none_or(|filed| filed != epic_failure_notice_fingerprint(&failure)) {
                    pending.push(failure);
                }
            }
            Ok(pending)
        })
        .map_err(err)
    }

    /// File the wake for the current failure and remember it on the failure row
    /// in the same commit, so inbox retention cannot make the owner wake again.
    pub fn file_epic_failure_notice(
        &self,
        failure: &WorkEpicFailure,
        caller_session: &str,
        payload: &serde_json::Value,
        now: i64,
    ) -> Result<Option<CoreNoticeOutcome>, WorkGraphStoreError> {
        let fingerprint = epic_failure_notice_fingerprint(failure);
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let current: Option<(Option<String>, i64)> = tx
                .query_row(
                    "SELECT filed_notice_fingerprint,updated_at FROM work_epic_failure
                 WHERE epic_id=?1 AND campaign_id=?2 AND campaign_revision=?3 AND item_id=?4
                   AND created_at=?5 AND attempt_ordinal=?6 AND failure_reason=?7",
                    params![
                        failure.epic_id,
                        failure.campaign_id,
                        failure.campaign_revision,
                        failure.item_id,
                        failure.created_at,
                        failure.attempt_ordinal,
                        failure.failure_reason
                    ],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()?;
            let Some((filed, updated_at)) = current else {
                return Ok(None);
            };
            if filed.as_deref() == Some(&fingerprint) {
                return Ok(None);
            }

            let base_key = format!(
                "notify-epic-failure-{}-{}",
                failure.epic_id, failure.created_at
            );
            // Adopt a retained notice from before failures recorded their own
            // wake. The old key alone does not distinguish an edited reason.
            let legacy_filed: bool = filed.is_none()
                && tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM inbox_item WHERE family='spec_caller_notice'
                   AND json_extract(source_json,'$.key')=?1
                   AND json_extract(source_json,'$.payload.slice_id')=?2
                   AND json_extract(source_json,'$.payload.failure_reason')=?3)",
                    params![
                        base_key,
                        failure.item_id,
                        payload["failure_reason"].as_str()
                    ],
                    |row| row.get(0),
                )?;
            let outcome = if legacy_filed {
                None
            } else {
                let key = format!("{base_key}-{updated_at}-{fingerprint}");
                Some(crate::inbox::adopt_f::post_tx(
                    &tx,
                    "spec_caller_notice",
                    &key,
                    None,
                    caller_session,
                    payload,
                    now,
                )?)
            };
            if legacy_filed || matches!(outcome, Some(CoreNoticeOutcome::Inserted { .. })) {
                tx.execute(
                    "UPDATE work_epic_failure SET filed_notice_fingerprint=?2 WHERE epic_id=?1",
                    params![failure.epic_id, fingerprint],
                )?;
            }
            tx.commit_input()?;
            Ok(outcome)
        })
        .map_err(err)
    }
}

/// Queue one durable notice to a campaign's owner. The effect id is the
/// idempotency key: the same id never notifies twice.
pub(super) fn ensure_spec_owner_notice_tx(
    tx: &rusqlite::Transaction<'_>,
    campaign_id: &str,
    effect_id: &str,
    kind: &str,
    status: &str,
    text: &str,
    now: i64,
) -> rusqlite::Result<bool> {
    if spec_owner_notice_exists(tx, effect_id)? {
        return Ok(false);
    }
    let (session, caller_kind): (Option<String>, String) = tx.query_row(
        "SELECT caller_session,caller_kind
         FROM consult WHERE consult_id=?1",
        params![campaign_id],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    let transport = if caller_kind == "primary" {
        "live_server"
    } else {
        "in_process"
    };
    let payload = serde_json::json!({
        "target_session_id": session,
        "no_reply": false,
        "transport": transport,
        "target_is_subagent": caller_kind != "primary",
        "resolve_prompt_context": true,
        "campaign_id": campaign_id,
        "status": status,
        "publication_status": status,
        "parts": [{"type":"text","text":system_reminder_text(text)}],
        "kind": kind,
    })
    .to_string();
    crate::inbox::adopt_f::post_tx(
        tx,
        "spec_caller_notice",
        effect_id,
        None,
        session.as_deref().unwrap_or(""),
        &serde_json::from_str(&payload).unwrap(),
        now,
    )?;
    Ok(true)
}

/// Tell the owner that a campaign's rounds ended with nothing left to block it
/// and that its draft asked for no work. No slice or verification step follows,
/// so nothing else would wake the owner. When the last round still had blocking
/// findings, the owner has just answered the question about them and accepted
/// the draft as it is, so that ending gets no notice.
pub(crate) fn ensure_spec_validation_finished_notice_tx(
    tx: &rusqlite::Transaction<'_>,
    campaign_id: &str,
    now: i64,
) -> rusqlite::Result<()> {
    let clean: Option<bool> = tx
        .query_row(
            "SELECT json_extract(finding_counts_json,'$.blocking')=0 FROM spec_round
             WHERE campaign_id=?1 ORDER BY round DESC LIMIT 1",
            [campaign_id],
            |row| row.get(0),
        )
        .optional()?
        .flatten();
    if clean == Some(true) {
        ensure_spec_owner_notice_tx(
            tx,
            campaign_id,
            &format!("notify-spec-validation-finished-{campaign_id}"),
            "spec_validation_finished",
            "completed",
            &format!(
                "The rounds of spec campaign {campaign_id} are finished and found nothing that blocks it. No work was started, because the draft says validation_only. Read the result with work(action=\"show\", id=\"{campaign_id}\")."
            ),
            now,
        )?;
    }
    Ok(())
}

pub(super) fn spec_owner_notice_exists(conn: &Connection, key: &str) -> rusqlite::Result<bool> {
    // The item can still record that the owner was notified after its receipt
    // has aged out.
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM inbox_item WHERE family='spec_caller_notice'
         AND json_extract(source_json,'$.key')=?1)",
        [key],
        |r| r.get(0),
    )
}

pub(super) fn ensure_awaiting_verification_wake_tx(
    tx: &rusqlite::Transaction<'_>,
    campaign_id: &str,
    revision: i64,
    projection: &SpecGraphProjection,
    now: i64,
) -> rusqlite::Result<bool> {
    let (session, caller_kind): (Option<String>, String) = tx.query_row(
        "SELECT caller_session,caller_kind
         FROM consult WHERE consult_id=?1",
        params![campaign_id],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    let transport = if caller_kind == "primary" {
        "live_server"
    } else {
        "in_process"
    };
    let leaf_basis = projection
        .verify_leaves
        .iter()
        .map(|leaf| format!("{}={}", leaf.id, leaf.merged_ref.as_deref().unwrap_or("")))
        .collect::<Vec<_>>()
        .join("|");
    let fingerprint = &payload_hash(&leaf_basis)[..16];
    // This is a separate content family from dispatch-pending. Keep the first
    // wake on the documented revision id so operators and older readers can
    // find it directly. If that id already exists, the leaf-set fingerprint
    // lets a changed projection produce one new wake without nightly re-nudges.
    let base_effect_id = format!("notify-spec-awaiting-verification-v1-{campaign_id}-r{revision}");
    let base_payload: Option<String> = tx
        .query_row(
            "SELECT json_extract(source_json,'$.payload') FROM inbox_item WHERE family='spec_caller_notice' AND json_extract(source_json,'$.key')=?1 LIMIT 1",
            params![base_effect_id],
            |row| row.get(0),
        )
        .optional()?;
    let base_matches = base_payload
        .as_deref()
        .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok())
        .and_then(|payload| {
            payload
                .get("graph_fingerprint")
                .and_then(|value| value.as_str())
                .map(str::to_string)
        })
        .is_some_and(|value| value == fingerprint);
    let effect_id = if base_payload.is_some() && !base_matches {
        format!("{base_effect_id}-{fingerprint}")
    } else {
        base_effect_id
    };
    if base_matches || spec_owner_notice_exists(tx, &effect_id)? {
        return Ok(false);
    }
    let wake_text = awaiting_verification_wake_text(&projection.verify_leaves);
    let payload = serde_json::json!({
        "target_session_id": session,
        "no_reply": false,
        "transport": transport,
        "target_is_subagent": caller_kind != "primary",
        "resolve_prompt_context": true,
        "campaign_id": campaign_id,
        "status": "awaiting_verification",
        "publication_status": "awaiting_verification",
        "graph_state": "awaiting_verification",
        "graph_fingerprint": fingerprint,
        "verify_leaf_ids": projection.verify_leaves.iter().map(|leaf| leaf.id.clone()).collect::<Vec<_>>(),
        "verify_leaves": projection.verify_leaves.iter().map(|leaf| serde_json::json!({
            "id": leaf.id,
            "merged_ref": leaf.merged_ref,
        })).collect::<Vec<_>>(),
        "parts": [{"type":"text","text":system_reminder_text(&wake_text)}],
        "kind": "spec_awaiting_verification",
        "campaign_revision": revision,
    })
    .to_string();
    crate::inbox::adopt_f::post_tx(
        tx,
        "spec_caller_notice",
        &effect_id,
        None,
        session.as_deref().unwrap_or(""),
        &serde_json::from_str(&payload).unwrap(),
        now,
    )?;
    Ok(true)
}
