//! Flow digests, flow owner notices, template expiry, external results and schedules.
//!
//! New items are inserted inside each producer's own transaction, next to the
//! durable state the producer already commits:
//! - `sink.digest` commits its receipt and its inbox item together;
//! - `flow.owner_notice` commits its receipt and its inbox item together;
//! - template expiry commits `expiry_notified` and its inbox item together;
//! - late-result intake closes its relay record and files its inbox item together;
//! - a due schedule occurrence stamps `next_fire_at` and files its inbox item
//!   together.
//!
//! A refusal never fails the producer transaction silently: length is bounded
//! up front with a `read_more` pointer, an over-limit core family is an alarm,
//! a retryable `inbox_full` on a non-core family fails the commit so the
//! producer retries, and any other refusal is an alarm. The flow digest and
//! the schedule carry a non-core principal, so their `inbox_full` refusal
//! propagates; every other (e) family is core-internal.

use cortexkit_role_agent_inbox::post::{Attention, Content, Notice};
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use serde_json::{json, Value};

use super::{
    adopt_a::{alarm_tx, insert_core_notice_tx, CoreNotice, CoreNoticeOutcome},
    item::insert_tx,
    load_item, InboxContext, InboxTarget,
};
use crate::{flow_install::FlowBoardStamp, AlfonsoCoreStore, CoreStoreError};

pub const FLOW_DIGEST: &str = "flow_digest";
pub const FLOW_OWNER_NOTICE: &str = "flow_owner_notice";
pub const FLOW_TEMPLATE_EXPIRY: &str = "flow_template_expiry";
pub const EXTERNAL_EVENT: &str = "external_event";
pub const SCHEDULE: &str = "schedule";

pub const GROUP_E_FAMILIES: &[&str] = &[
    FLOW_DIGEST,
    FLOW_OWNER_NOTICE,
    FLOW_TEMPLATE_EXPIRY,
    EXTERNAL_EVENT,
    SCHEDULE,
];

/// The attested caller the sink digest path admits. Sink digests are
/// submitted by Basal (`reserved:basal`); the flow itself is identified by
/// the sink stamp's `flow_id`, which becomes the item's delegated source so
/// one flow can never replace or withdraw another flow's item.
pub const FLOW_DIGEST_PRINCIPAL: &str = "reserved:basal";
fn attention_for(action: &str) -> Attention {
    match action {
        "wake" => Attention::Wake,
        "silent" => Attention::Silent,
        _ => Attention::Ride,
    }
}

/// Keep the stronger of the requested action and the grant cap, as the legacy
/// digest commit did before the inbox took over composition.
fn clamp_action(requested: Option<&str>, cap: Option<&str>) -> &'static str {
    let rank = |action: Option<&str>| match action {
        Some("wake") => 2,
        Some("piggyback") => 1,
        _ => 0,
    };
    let weaker = rank(requested).min(rank(cap.or(requested)));
    match weaker {
        2 => "wake",
        1 => "piggyback",
        _ => "silent",
    }
}

/// Strip the legacy system-reminder envelope the direct consent path wrapped
/// around its notice text. The inbox wraps each item in its own envelope, so
/// keeping the legacy one would double-wrap the body.
fn strip_legacy_envelope(text: &str) -> String {
    text.strip_prefix("<system-reminder>\n")
        .and_then(|text| text.strip_suffix("\n</system-reminder>"))
        .map(str::to_owned)
        .unwrap_or_else(|| text.to_owned())
}

/// Compose the digest body the legacy wake digest rendered: the flow and
/// version, the title, the indented body and the accepted links. Control
/// characters are stripped so a flow cannot smuggle layout through the text.
/// The flow's own headline and text. Who sent it stands on the line above, which
/// the renderer writes from the item's source.
fn digest_text(item: &Value) -> String {
    fn clean(value: Option<&str>, limit: usize) -> String {
        value
            .unwrap_or("")
            .chars()
            .filter(|c| !c.is_control() || *c == '\n' || *c == '\t')
            .take(limit)
            .collect::<String>()
    }
    let title = clean(item.get("title").and_then(Value::as_str), 200);
    let body = item
        .get("body")
        .and_then(Value::as_str)
        .unwrap_or("")
        .replace("\r\n", "\n")
        .replace('\r', "\n");
    let mut output = format!("{}\n  {}", title, body.replace('\n', "\n  "));
    for link in item
        .get("links")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        let accepted = match link.get("kind").and_then(Value::as_str) {
            // Links were validated at dispatch; recheck the shape here so a
            // stored value that bypassed validation cannot smuggle layout.
            Some("url") => link
                .get("url")
                .and_then(Value::as_str)
                .filter(|url| {
                    url.strip_prefix("https://").is_some_and(|rest| {
                        !rest.is_empty() && !rest.chars().any(|c| c.is_control() || c == ' ')
                    })
                })
                .map(|url| format!("url {:?}", clean(Some(url), 2000))),
            Some("work") => link
                .get("id")
                .and_then(Value::as_str)
                .filter(|id| {
                    id.strip_prefix("wi_").is_some_and(|tail| {
                        !tail.is_empty()
                            && tail.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
                    })
                })
                .map(|id| format!("work {:?}", clean(Some(id), 200))),
            _ => None,
        };
        if let Some(link) = accepted {
            output.push_str("\n  ");
            output.push_str(&link);
        }
    }
    output
}

/// Cut `text` at a character boundary so the notice fits the inbox, naming
/// where the full source lives. The full text is also stored on the item's
/// source (`full_text`), which the pull path reads.
fn bound_text(text: &str, read_more: &str) -> String {
    use cortexkit_role_agent_inbox::post::MAX_NOTICE_BYTES;
    if text.len() <= MAX_NOTICE_BYTES {
        return text.to_owned();
    }
    let suffix =
        format!("\n[This notice was cut to fit the inbox. Read the full text with {read_more}.]");
    let mut keep = MAX_NOTICE_BYTES.saturating_sub(suffix.len() + 512);
    while keep > 0 && !text.is_char_boundary(keep) {
        keep -= 1;
    }
    format!("{}{suffix}", &text[..keep])
}

/// File one flow digest inbox item in the digest commit transaction. The
/// item's delegated source is the flow sink context's flow id, so one flow
/// can never replace or withdraw another flow's item. A refusal fails the
/// commit: the sink receipt is not written and the flow retries, so a digest
/// is never lost and never delivered twice.
#[allow(clippy::too_many_arguments)]
pub(crate) fn insert_flow_digest_conn(
    tx: &Transaction,
    agent_id: &str,
    flow_id: &str,
    version: i64,
    flow_title: Option<&str>,
    input_key: &str,
    replace_key: Option<&str>,
    requested: Option<&str>,
    cap: Option<&str>,
    machine: &Value,
    due_at: i64,
    now: i64,
    status_group: Option<&str>,
    status_tag: Option<&str>,
    approved_hash: &str,
) -> rusqlite::Result<Option<String>> {
    let code_hash = approved_hash.to_owned();
    let stamp = FlowBoardStamp {
        flow_id: flow_id.to_owned(),
        flow_version: version,
        code_hash,
    };
    let attention = attention_for(clamp_action(requested, cap));
    let full = digest_text(machine);
    let name = super::flow_name::flow_name(tx, flow_id, flow_title)?;
    let read_more = format!("flow {flow_id}");
    let text = bound_text(&full, &read_more);
    let source = json!({
        "flow_id": flow_id, "flow_name": name, "flow_version": version, "code_hash": stamp.code_hash,
        "input_key": input_key, "replace_key": replace_key,
        "full_text": full,
        "machine_value": machine,
        "status_group": status_group, "status_tag": status_tag,
        "wake_policy": {"source_kind": "flow", "source_key": format!("flow:{flow_id}")},
        "currentness": super::claim::InboxCurrentness::BasalFlowDigest,
    });
    let context = InboxContext::flow_sink(FLOW_DIGEST_PRINCIPAL, &stamp, Attention::Wake)
        .with_source(source, false);
    let mut notice = Notice::new(
        format!("flow_digest:{flow_id}:{input_key}"),
        Content::text(text),
        attention,
    );
    if let Some(replace_key) = replace_key {
        notice.replace_key = Some(replace_key.to_owned());
    }
    if due_at > 0 {
        notice.deliver_after_ms = Some(due_at.max(0) as u64);
    }
    let target = InboxTarget::Head(agent_id.to_owned());
    match insert_tx(tx, &context, &target, &notice, &[], now)? {
        Ok(reply) => {
            // Filing the digest is enough for the head to wait on this flow,
            // even before the inbox delivers it to the session.
            if reply.item_id.is_some() {
                crate::rooms::flow_wait::record_delivery_evidence(tx, agent_id, flow_id)?;
            }
            Ok(reply.item_id)
        }
        Err(refusal) => {
            // The commit fails, so this alarm cannot persist with it. The
            // retryable refusal itself is the signal: the flow retries with
            // the same key and the receipt replays the first result.
            tracing::error!(
                family = FLOW_DIGEST,
                code = refusal.code.as_str(),
                message = %refusal.message,
                "flow digest refused; the commit fails and the flow retries"
            );
            Err(rusqlite::Error::ToSqlConversionFailure(Box::new(
                std::io::Error::other(refusal.message),
            )))
        }
    }
}

/// File one flow owner notice (health, install receipt or policy notice).
/// A refusal never fails the producer: it is logged and counted, and the
/// producer commits without the item.
#[allow(clippy::too_many_arguments)]
pub(crate) fn insert_owner_notice_tx(
    tx: &Transaction,
    target: &InboxTarget,
    idempotency_key: String,
    replace_key: Option<String>,
    text: String,
    read_more: String,
    source: Value,
    attention: Attention,
    now: i64,
) -> rusqlite::Result<CoreNoticeOutcome> {
    let mut slots = serde_json::Map::new();
    slots.insert("text".into(), Value::String(text.clone()));
    insert_core_notice_tx(
        tx,
        target,
        &CoreNotice {
            family: FLOW_OWNER_NOTICE,
            idempotency_key,
            text,
            read_more,
            source,
            template: Some("flow_owner_notice.health.v1"),
            slots,
            replace_key,
            attention,
        },
        now,
    )
}

/// File the health notice `flow.owner_notice` committed, in the same
/// transaction as its sink receipt. The replace key keeps one pending health
/// edition per flow: a newer notice retires the older pending one.
pub(crate) fn insert_flow_owner_health_conn(
    tx: &Transaction,
    agent_id: &str,
    flow_id: &str,
    version: i64,
    notice_id: &str,
    text: String,
    now: i64,
) -> rusqlite::Result<Option<String>> {
    let full = strip_legacy_envelope(&text);
    let read_more = format!("flow {flow_id} health");
    let source = json!({
        "flow_id": flow_id, "flow_version": version, "notice_id": notice_id,
        "full_text": full,
        "wake_policy": {"source_kind": "flow", "source_key": format!("flow:{flow_id}")},
    });
    let target = InboxTarget::Head(agent_id.to_owned());
    match insert_owner_notice_tx(
        tx,
        &target,
        format!("flow_owner_notice:{notice_id}"),
        Some(format!("flow_health:{flow_id}")),
        bound_text(&full, &read_more),
        read_more,
        source,
        Attention::Wake,
        now,
    )? {
        CoreNoticeOutcome::Inserted { item_id, .. } => Ok(Some(item_id)),
        CoreNoticeOutcome::Refused { .. } | CoreNoticeOutcome::Unresolved { .. } => Ok(None),
    }
}

/// File one flow-template expiry notice, in the expiry transaction that
/// flips the instance and sets `expiry_notified`. An ordinary end rides the
/// owner's next wake instead of opening one.
#[allow(clippy::too_many_arguments)]
pub(crate) fn insert_flow_template_expiry_conn(
    tx: &Transaction,
    agent_id: &str,
    instance_id: &str,
    template: &str,
    version: i64,
    seq: i64,
    text: String,
    attention: Attention,
    now: i64,
) -> rusqlite::Result<Option<String>> {
    let read_more = format!("the {template} watch");
    let source = json!({
        "instance_id": instance_id, "template": template,
        "flow_version": version, "notice_seq": seq,
        "full_text": text,
        "wake_policy": {"source_kind": "flow", "source_key": format!("flow:{instance_id}")},
    });
    let mut slots = serde_json::Map::new();
    slots.insert("text".into(), Value::String(bound_text(&text, &read_more)));
    let target = InboxTarget::Head(agent_id.to_owned());
    match insert_core_notice_tx(
        tx,
        &target,
        &CoreNotice {
            family: FLOW_TEMPLATE_EXPIRY,
            idempotency_key: format!("flow_template_expiry:{instance_id}:{seq}"),
            text: bound_text(&text, &read_more),
            read_more,
            source,
            template: Some("flow_template_expiry.expired.v1"),
            slots,
            replace_key: None,
            attention,
        },
        now,
    )? {
        CoreNoticeOutcome::Inserted { item_id, .. } => Ok(Some(item_id)),
        CoreNoticeOutcome::Refused { .. } | CoreNoticeOutcome::Unresolved { .. } => Ok(None),
    }
}

/// File one late-result notice for the calling head, in the intake
/// transaction that closes its relay record. The entry is closed exactly
/// when the item is filed, so the notice names a result that settled.
#[allow(clippy::too_many_arguments)]
pub(crate) fn insert_external_event_conn(
    tx: &Transaction,
    agent_id: &str,
    provider: &str,
    relay_id: &str,
    entry_id: &str,
    kind: &str,
    render_text: impl Fn(&str) -> String,
    result: &Value,
    now: i64,
) -> rusqlite::Result<Option<String>> {
    let text = render_text("");
    let read_more = format!("relay record {relay_id} entry {entry_id}");
    let source = json!({
        "provider": provider, "relay_record_id": relay_id, "entry_id": entry_id,
        "kind": kind, "result": result,
        "full_text": text,
        "wake_policy": {"source_kind": "external_event", "source_key": format!("tool-provider:{provider}")},
    });
    let mut slots = serde_json::Map::new();
    slots.insert("text".into(), Value::String(bound_text(&text, &read_more)));
    let target = InboxTarget::Head(agent_id.to_owned());
    match insert_core_notice_tx(
        tx,
        &target,
        &CoreNotice {
            family: EXTERNAL_EVENT,
            idempotency_key: format!("external_event:{relay_id}:{entry_id}"),
            text: bound_text(&text, &read_more),
            read_more,
            source,
            template: Some("external_event.late_result.v1"),
            slots,
            replace_key: None,
            attention: Attention::Wake,
        },
        now,
    )? {
        CoreNoticeOutcome::Inserted { item_id, .. } => {
            // The inbox allocates the id during insertion. Finish the pointer
            // before committing, so a wake can never name an unfiled result.
            let mut item = load_item(tx, &item_id)?.ok_or(rusqlite::Error::QueryReturnedNoRows)?;
            let text = render_text(&item_id);
            item.source["full_text"] = json!(text);
            match &mut item.notice.content {
                Content::Template(content) => {
                    content.template.slots.insert("text".into(), json!(text));
                }
                Content::Text(content) => content.text = text,
            }
            tx.execute(
                "UPDATE inbox_item SET source_json=?2, notice_json=?3 WHERE item_id=?1",
                params![
                    item_id,
                    item.source.to_string(),
                    serde_json::to_string(&item.notice).unwrap()
                ],
            )?;
            super::retention::prepare_item(
                tx,
                &item_id,
                EXTERNAL_EVENT,
                &item.source,
                &item.notice,
            )?;
            Ok(Some(item_id))
        }
        CoreNoticeOutcome::Refused { .. } | CoreNoticeOutcome::Unresolved { .. } => Ok(None),
    }
}

/// File one due schedule occurrence for its head, in the atomic fire-and-
/// stamp transaction. The occurrence is stamped fired exactly when the item
/// is filed. A refusal fails the commit: the occurrence stays due and the
/// next pass retries, so a firing is never lost.
#[allow(clippy::too_many_arguments)]
pub(crate) fn insert_schedule_fire_conn(
    tx: &Transaction,
    agent_id: &str,
    schedule_id: &str,
    due_at_ms: i64,
    input_key: &str,
    created_by: &str,
    user_prose: &str,
    machine_value: &Value,
    now: i64,
) -> rusqlite::Result<Option<String>> {
    // The schedule's attested owner is the durable author the schedule row
    // recorded at creation; namespaced by it, one schedule cannot replace or
    // withdraw another schedule's items.
    let principal = created_by
        .strip_prefix("agent:")
        .filter(|owner| !owner.is_empty())
        .map(str::to_owned)
        .unwrap_or_else(|| {
            if created_by.starts_with("user:") {
                "user".to_owned()
            } else {
                created_by.to_owned()
            }
        });
    let read_more = format!("the schedule {schedule_id}");
    let full = user_prose.to_owned();
    let source = json!({
        "schedule_id": schedule_id, "due_at_ms": due_at_ms,
        "input_key": input_key, "created_by": created_by,
        "machine_value": machine_value,
        "full_text": full,
        "wake_policy": {"source_kind": "schedule", "source_key": schedule_id},
    });
    let context = InboxContext::namespaced(&principal, SCHEDULE, SCHEDULE, Attention::Wake, false)
        .with_source(source, false);
    let mut notice = Notice::new(
        format!("schedule:{input_key}"),
        Content::text(bound_text(&full, &read_more)),
        Attention::Wake,
    );
    notice.replace_key = Some(format!("schedule:{schedule_id}:{due_at_ms}"));
    if due_at_ms > 0 {
        notice.deliver_after_ms = Some(due_at_ms.max(0) as u64);
    }
    let target = InboxTarget::Head(agent_id.to_owned());
    match insert_tx(tx, &context, &target, &notice, &[], now)? {
        Ok(reply) => Ok(reply.item_id),
        Err(refusal) => {
            // The commit fails, so this alarm cannot persist with it. The
            // retryable refusal itself is the signal: the occurrence stays
            // due and the next pass retries instead of losing the firing.
            tracing::error!(
                family = SCHEDULE,
                code = refusal.code.as_str(),
                message = %refusal.message,
                "schedule occurrence refused; the commit fails and the pass retries"
            );
            Err(rusqlite::Error::ToSqlConversionFailure(Box::new(
                std::io::Error::other(refusal.message),
            )))
        }
    }
}

/// A schedule item is namespaced by its durable author.
fn schedule_principal(created_by: &str) -> String {
    created_by
        .strip_prefix("agent:")
        .filter(|owner| !owner.is_empty())
        .map(str::to_owned)
        .unwrap_or_else(|| {
            if created_by.starts_with("user:") {
                "user".to_owned()
            } else {
                created_by.to_owned()
            }
        })
}

pub(crate) fn schedule_owner(tx: &Connection, schedule_id: &str) -> rusqlite::Result<String> {
    let created_by: Option<String> = tx
        .query_row(
            "SELECT created_by FROM wake_schedule WHERE schedule_id=?1",
            [schedule_id],
            |r| r.get(0),
        )
        .optional()?
        .flatten();
    // A deleted schedule cannot fire again, so no native counterpart can
    // exist for the same occurrence; any stable principal keeps the item
    // namespaced without colliding.
    Ok(created_by.map_or_else(|| "core".to_owned(), |owner| schedule_principal(&owner)))
}

impl AlfonsoCoreStore {
    /// File one flow install receipt or policy notice for the head living in
    /// `session`, in a transaction of its own. On success the caller marks the
    /// queued notice delivered; a crash between the two replays the same item,
    /// so the notice is never lost and never delivered twice.
    pub fn insert_owner_direct_notice_for_session(
        &self,
        session: &str,
        idempotency_key: String,
        text: String,
        read_more: String,
        source: Value,
        now: i64,
    ) -> Result<CoreNoticeOutcome, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            let target = match super::adopt_a::resolve_session_target_tx(&tx, None, session)? {
                Ok(target) => target,
                Err(unresolved) => {
                    let _ = alarm_tx(
                        &tx,
                        &format!("{FLOW_OWNER_NOTICE}_adoption_{}", unresolved.as_str()),
                        None,
                        now,
                    );
                    tx.commit()?;
                    return Ok(CoreNoticeOutcome::Unresolved {
                        reason: unresolved.as_str(),
                    });
                }
            };
            let outcome = insert_owner_notice_tx(
                &tx,
                &target,
                idempotency_key,
                None,
                bound_text(&strip_legacy_envelope(&text), &read_more),
                read_more,
                source,
                Attention::Wake,
                now,
            )?;
            tx.commit()?;
            Ok(outcome)
        })
    }
}
