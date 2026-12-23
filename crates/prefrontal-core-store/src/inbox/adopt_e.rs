//! Group (e) of the move to the inbox: flow digests, flow owner notices,
//! flow-template expiry, external events (late tool and provider results),
//! schedules, plus the upgrade step that adopts the
//! legacy rows they left behind.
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
//!
//! Adoption runs once at module start, before the scheduler, and reads only
//! the (e) work the legacy path left unfinished: an unclaimed wake fire with
//! no effect intent becomes pending; a claimed fire with an unsettled intent
//! becomes exactly one item, unconfirmed while a copy may be in custody, and
//! settles through the adoption-settlement event; a unit the legacy path
//! already finished is retired, never adopted. Every step commits in chunks
//! of [`ADOPTION_CHUNK`] rows, so a large backlog never holds the store's
//! write lock for the whole pass, and a restart part-way resumes where the
//! last commit left off.

use cortexkit_role_agent_inbox::{
    post::{Attention, Content, Notice},
    read::ItemState,
};
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use serde_json::{json, Value};

use super::{
    adopt_a::{alarm_tx, insert_core_notice_tx, AdoptionReport, CoreNotice, CoreNoticeOutcome},
    attempt::{self, AdoptionOutcome, ReturnCause},
    item::insert_tx,
    load_item, InboxContext, InboxTarget, InboxTemplate,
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
/// The lookup index group (e) adoption needs at boot lives in the inbox
/// module's adoption namespace.
/// namespace migrates on a new store.

/// Rows adopted per write transaction, so a backlog never holds the store's
/// write lock for a whole adoption step.
const ADOPTION_CHUNK: usize = 200;

/// Retire up to `?2` (e) fires
/// claim stamps delivered_at and acked_at together and records a sent_pending
/// effect; the send is finished once that effect settles or is pruned after
/// settling. Such a fire is never adopted, and retiring it keeps later boots
/// from reading it again. Fires with no effect row are pruned sends and count
/// as finished too.
pub const GROUP_E_RETIRE_DELIVERED_SQL: &str =
    "UPDATE wake_fire SET superseded_at=?1 WHERE fire_id IN (
       SELECT f.fire_id FROM wake_fire f
       WHERE f.source_kind IN ('flow','external_event','schedule')
         AND f.superseded_at IS NULL
         AND (f.delivered_at IS NOT NULL OR f.acked_at IS NOT NULL)
         AND NOT EXISTS(SELECT 1 FROM effect_intent e WHERE e.effect_id=f.effect_id
             AND e.status IN ('not_sent','sent_pending','outcome_unknown','waiting_on_run'))
       LIMIT ?2)";

/// The open (e) fires, one row per adoption unit: an undelivered fire alone,
/// or every fire one legacy effect claimed together.
pub const GROUP_E_FIRE_GROUPS_SQL: &str =
    "SELECT agent_id,COALESCE(effect_id, input_key),effect_id FROM wake_fire
    WHERE source_kind IN ('flow','external_event','schedule')
      AND superseded_at IS NULL
    GROUP BY agent_id,COALESCE(effect_id, input_key),effect_id ORDER BY min(created_at)";

/// The open fires of one adoption unit.
pub const GROUP_E_GROUP_FIRES_SQL: &str = "SELECT fire_id,input_key,source_key,source_kind,
    origin_flow_id,origin_flow_version,replace_key,machine_value_json,user_prose,
    requested_action,action_cap,due_at,created_at,effect_id FROM wake_fire
    WHERE agent_id=?1 AND source_kind IN ('flow','external_event','schedule')
      AND superseded_at IS NULL
      AND COALESCE(effect_id, input_key)=?2 ORDER BY created_at,fire_id";

/// One undelivered fire of a claimed unit that a moved family does not own.
/// A shared intent still carrying such a fire is never superseded; the moving
/// family's fires become one unconfirmed item per subfamily and the legacy
/// path presents and settles that intent whole.
fn mixed_with_unmoved(tx: &Connection, effect_id: &str) -> rusqlite::Result<bool> {
    tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM wake_fire WHERE effect_id=?1
          AND source_kind NOT IN ('flow','external_event','schedule')
          AND superseded_at IS NULL)",
        [effect_id],
        |r| r.get(0),
    )
}

fn intent_status(tx: &Connection, effect_id: &str) -> rusqlite::Result<Option<String>> {
    tx.query_row(
        "SELECT status FROM effect_intent WHERE effect_id=?1",
        [effect_id],
        |r| r.get(0),
    )
    .optional()
}

/// The inbox attention for a legacy urgency action. The wake lane has no
/// piggyback attention: a piggyback fire rides another delivery, which is a
/// ride item in the inbox.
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
fn insert_owner_notice_tx(
    tx: &Transaction,
    target: &InboxTarget,
    idempotency_key: String,
    replace_key: Option<String>,
    text: String,
    read_more: String,
    source: Value,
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
            attention: Attention::Wake,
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
        now,
    )? {
        CoreNoticeOutcome::Inserted { item_id, .. } => Ok(Some(item_id)),
        CoreNoticeOutcome::Refused { .. } | CoreNoticeOutcome::Unresolved { .. } => Ok(None),
    }
}

/// File one flow-template expiry notice, in the expiry transaction that
/// flips the instance and sets `expiry_notified`. The notice rides the
/// owner's next wake instead of opening one, matching the legacy piggyback.
pub(crate) fn insert_flow_template_expiry_conn(
    tx: &Transaction,
    agent_id: &str,
    instance_id: &str,
    template: &str,
    version: i64,
    seq: i64,
    text: String,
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
            attention: Attention::Ride,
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

/// A legacy (e) fire row as adoption reads it.
struct LegacyFire {
    fire_id: String,
    input_key: String,
    source_key: String,
    source_kind: String,
    origin_flow_id: Option<String>,
    replace_key: Option<String>,
    machine: Value,
    user_prose: String,
    due_at: i64,
    created_at: i64,
}

/// The (e) subfamily a legacy fire belongs to. Flow fires split three ways:
/// template-expiry input keys, owner-notice health markers, and digests.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Subfamily {
    Digest,
    OwnerNotice,
    TemplateExpiry,
    ExternalEvent,
    Schedule,
}

fn classify_fire(fire: &LegacyFire) -> Subfamily {
    match fire.source_kind.as_str() {
        "external_event" => Subfamily::ExternalEvent,
        "schedule" => Subfamily::Schedule,
        _ => {
            if fire.input_key.starts_with("template-expiry:") {
                return Subfamily::TemplateExpiry;
            }
            let health = fire
                .replace_key
                .as_deref()
                .is_some_and(|key| key.starts_with("flow-health:"))
                || fire.input_key.starts_with("[\"flow.owner_notice\"")
                || fire.machine.get("title").and_then(Value::as_str) == Some("Flow health");
            if health {
                Subfamily::OwnerNotice
            } else {
                Subfamily::Digest
            }
        }
    }
}

/// The replace scope that keeps one pending edition per scope: a changed
/// schedule edition supersedes the undelivered one, a newer health notice
/// replaces the pending one, and a digest replace key replaces its pending
/// edition. Fires outside these scopes are each their own unit.
fn replace_scope(agent: &str, fire: &LegacyFire, family: Subfamily) -> Option<String> {
    match family {
        Subfamily::Schedule => Some(format!(
            "schedule:{agent}:{}:{}",
            fire.source_key, fire.due_at
        )),
        Subfamily::OwnerNotice => fire
            .origin_flow_id
            .as_deref()
            .map(|flow| format!("health:{agent}:{flow}")),
        Subfamily::Digest => fire.replace_key.as_deref().and_then(|key| {
            let flow = fire.origin_flow_id.as_deref().unwrap_or("");
            (!key.is_empty()).then(|| format!("digest:{agent}:{flow}:{key}"))
        }),
        _ => None,
    }
}

/// A pending native (post-cutover) item already carries this replace scope:
/// the legacy fire is redundant, so adoption supersedes it without filing.
fn native_pending_replace(
    tx: &Connection,
    principal: &str,
    delegated_source: &str,
    agent: &str,
    replace_key: &str,
) -> rusqlite::Result<bool> {
    tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM inbox_item WHERE principal=?1 AND delegated_source=?2
         AND target_kind='head' AND target_id=?3 AND replace_key=?4 AND state='pending'
         AND legacy_effect_id IS NULL)",
        params![principal, delegated_source, agent, replace_key],
        |r| r.get(0),
    )
}

/// Whether an item with this adoption unit's idempotency key already exists,
/// so a restarted adoption resumes instead of filing a second item.
fn read_fire(row: &rusqlite::Row<'_>) -> rusqlite::Result<LegacyFire> {
    let machine_raw: String = row.get(7)?;
    Ok(LegacyFire {
        fire_id: row.get(0)?,
        input_key: row.get(1)?,
        source_key: row.get(2)?,
        source_kind: row.get(3)?,
        origin_flow_id: row.get(4)?,
        replace_key: row.get(6)?,
        machine: serde_json::from_str(&machine_raw).unwrap_or(Value::Null),
        user_prose: row.get(8)?,
        due_at: row.get(11)?,
        created_at: row.get(12)?,
    })
}

/// Whether an inbox item already carries this adoption unit's idempotency
/// key, so a restarted adoption resumes instead of filing a second item.
fn existing_item(
    tx: &Connection,
    principal: &str,
    delegated_source: &str,
    agent: &str,
    idempotency_key: &str,
) -> rusqlite::Result<Option<String>> {
    tx.query_row(
        "SELECT item_id FROM inbox_item WHERE principal=?1 AND delegated_source=?2
         AND target_kind='head' AND target_id=?3 AND idempotency_key=?4
         ORDER BY insert_seq LIMIT 1",
        params![principal, delegated_source, agent, idempotency_key],
        |r| r.get(0),
    )
    .optional()
}

/// Retire an adoption unit's fires once items own its content, and retire a
/// not-yet-sent legacy effect that only this unit's fires shared. A shared
/// intent that still carries unmoved fires is never superseded: the legacy
/// path presents and settles it whole.
fn retire_unit(
    tx: &Connection,
    agent: &str,
    key: &str,
    effect: Option<&str>,
    mixed: bool,
    now: i64,
) -> rusqlite::Result<()> {
    tx.execute(
        "UPDATE wake_fire SET superseded_at=?3 WHERE agent_id=?1
         AND source_kind IN ('flow','external_event','schedule')
         AND superseded_at IS NULL AND COALESCE(effect_id, input_key)=?2",
        params![agent, key, now],
    )?;
    if !mixed {
        tx.execute("UPDATE effect_intent SET status='superseded',settled_at=?2 WHERE effect_id=?1 AND status='not_sent'",params![effect,now])?;
    }
    Ok(())
}

/// The attested owner a schedule item is namespaced by: the durable author
/// the schedule row recorded at creation. Shared with the producer insert so
/// adoption and production file into the same namespace.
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

/// The template that named an expired watch, if its instance row survives.
fn expiry_template(tx: &Connection, instance_id: &str) -> rusqlite::Result<String> {
    Ok(crate::flow_templates::lookup(tx, instance_id)?
        .map_or_else(|| "flow".to_owned(), |row| row.record.template))
}

/// One adopted item's content, keyed exactly like the producer's: adoption
/// files into the same namespace, so a replay finds the first item.
struct AdoptedContent {
    principal: String,
    delegated_source: String,
    family: &'static str,
    idempotency_key: String,
    replace_key: Option<String>,
    attention: Attention,
    text: String,
    source: Value,
    template: Option<&'static str>,
    slots: serde_json::Map<String, Value>,
    due_at: i64,
}

/// Build one fire's adopted content. `None` when the fire's key does not
/// decode: the caller supersedes it with an alarm rather than losing the
/// boot over one corrupt row.
fn adopted_content(
    tx: &Connection,
    fire: &LegacyFire,
    family: Subfamily,
) -> rusqlite::Result<Option<AdoptedContent>> {
    match family {
        Subfamily::Digest | Subfamily::OwnerNotice => Ok(None),
        Subfamily::TemplateExpiry => {
            let (instance, seq) = fire
                .input_key
                .strip_prefix("template-expiry:")
                .and_then(|rest| rest.rsplit_once(':'))
                .filter(|(_, seq)| seq.parse::<i64>().is_ok())
                .map(|(instance, seq)| (instance.to_owned(), seq.parse::<i64>().unwrap_or(0)))
                .unwrap_or_default();
            if instance.is_empty() {
                return Ok(None);
            }
            let template = expiry_template(tx, &instance)?;
            let text = fire
                .machine
                .get("title")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned();
            let read_more = format!("the {template} watch");
            let mut slots = serde_json::Map::new();
            slots.insert("text".into(), json!(bound_text(&text, &read_more)));
            Ok(Some(AdoptedContent {
                principal: "core".to_owned(),
                delegated_source: FLOW_TEMPLATE_EXPIRY.to_owned(),
                family: FLOW_TEMPLATE_EXPIRY,
                idempotency_key: format!("flow_template_expiry:{instance}:{seq}"),
                replace_key: None,
                attention: Attention::Ride,
                text: bound_text(&text, &read_more),
                source: json!({
                    "instance_id": instance, "template": template,
                    "notice_seq": seq,
                    "full_text": text,
                    "wake_policy": {"source_kind": "flow", "source_key": format!("flow:{instance}")},
                }),
                template: Some("flow_template_expiry.expired.v1"),
                slots,
                due_at: fire.due_at,
            }))
        }
        Subfamily::ExternalEvent => {
            let (provider, _custodian, call_key, event_id) =
                serde_json::from_str::<Value>(&fire.input_key)
                    .ok()
                    .and_then(|key| {
                        let mut parts = key.as_array()?.iter().filter_map(Value::as_str);
                        Some((
                            parts.next()?.to_owned(),
                            parts.next()?.to_owned(),
                            parts.next()?.to_owned(),
                            parts.next()?.to_owned(),
                        ))
                    })
                    .unwrap_or_default();
            if provider.is_empty() || event_id.is_empty() {
                return Ok(None);
            }
            let relay_id = call_key.strip_prefix("pf:").unwrap_or(&call_key).to_owned();
            let kind = fire
                .machine
                .get("kind")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned();
            let result = fire.machine.get("result").cloned().unwrap_or(Value::Null);
            let read_more = format!("relay record {relay_id} entry {event_id}");
            let mut slots = serde_json::Map::new();
            slots.insert(
                "text".into(),
                json!(bound_text(&fire.user_prose, &read_more)),
            );
            Ok(Some(AdoptedContent {
                principal: "core".to_owned(),
                delegated_source: EXTERNAL_EVENT.to_owned(),
                family: EXTERNAL_EVENT,
                idempotency_key: format!("external_event:{relay_id}:{event_id}"),
                replace_key: None,
                attention: Attention::Wake,
                text: bound_text(&fire.user_prose, &read_more),
                source: json!({
                    "provider": provider, "relay_record_id": relay_id, "entry_id": event_id,
                    "kind": kind, "result": result,
                    "full_text": fire.user_prose,
                    "wake_policy": {"source_kind": "external_event", "source_key": format!("tool-provider:{provider}")},
                }),
                template: Some("external_event.late_result.v1"),
                slots,
                due_at: fire.due_at,
            }))
        }
        Subfamily::Schedule => {
            let principal = schedule_owner(tx, &fire.source_key)?;
            let read_more = format!("the schedule {}", fire.source_key);
            let full = fire.user_prose.clone();
            Ok(Some(AdoptedContent {
                delegated_source: SCHEDULE.to_owned(),
                family: SCHEDULE,
                idempotency_key: format!("schedule:{}", fire.input_key),
                replace_key: Some(format!("schedule:{}:{}", fire.source_key, fire.due_at)),
                attention: Attention::Wake,
                text: bound_text(&full, &read_more),
                source: json!({
                    "schedule_id": fire.source_key, "due_at_ms": fire.due_at,
                    "input_key": fire.input_key,
                    "machine_value": fire.machine,
                    "full_text": full,
                    "wake_policy": {"source_kind": "schedule", "source_key": fire.source_key},
                }),
                template: None,
                slots: serde_json::Map::new(),
                principal,
                due_at: fire.due_at,
            }))
        }
    }
}

/// File one adopted item, in the adoption transaction. Custody items use the
/// legacy-adoption context (unconfirmed, never fresh pending); the rest file
/// as pending with the producer's replace semantics.
fn file_adopted(
    tx: &Transaction,
    agent: &str,
    content: &AdoptedContent,
    custody: bool,
    effect: Option<&str>,
    now: i64,
) -> rusqlite::Result<Option<String>> {
    let context = InboxContext::namespaced(
        &content.principal,
        content.family,
        &content.delegated_source,
        content.attention,
        true,
    )
    .with_source(content.source.clone(), false);
    let context = if custody {
        context.for_legacy_adoption()
    } else {
        context
    };
    let principals = [content.principal.as_str()];
    let catalog = match content.template {
        Some(id) => vec![InboxTemplate {
            id,
            principals: &principals,
        }],
        None => Vec::new(),
    };
    let mut notice = Notice::new(
        content.idempotency_key.clone(),
        match content.template {
            Some(id) => Content::template(id, content.slots.clone()),
            None => Content::text(content.text.clone()),
        },
        content.attention,
    );
    if let Some(replace_key) = &content.replace_key {
        notice.replace_key = Some(replace_key.clone());
    }
    if content.due_at > 0 {
        notice.deliver_after_ms = Some(content.due_at.max(0) as u64);
    }
    let target = InboxTarget::Head(agent.to_owned());
    match insert_tx(tx, &context, &target, &notice, &catalog, now)? {
        Ok(reply) => {
            let item_id = reply.item_id;
            if effect.is_some() {
                if let Some(item_id) = &item_id {
                    tx.execute(
                        "UPDATE inbox_item SET legacy_effect_id=?2 WHERE item_id=?1",
                        params![item_id, effect],
                    )?;
                }
                if !custody {
                    if let Some(item_id) = &item_id {
                        if let Some(item) = load_item(tx, item_id)? {
                            // A claimed but definitely unsent unit moves to the
                            // inbox at once through the guarded return.
                            attempt::unsent(tx, &item, &ReturnCause::Unblocked, now)?;
                        }
                    }
                }
            }
            Ok(item_id)
        }
        Err(refusal) => {
            let _ = alarm_tx(
                tx,
                &format!("{}_adopt_refused_{}", content.family, refusal.code.as_str()),
                None,
                now,
            );
            Ok(None)
        }
    }
}

/// Adopt one unit of open (e) fires. Unclaimed fires become one pending item
/// per subfamily (newest edition per replace scope) and are superseded; a
/// claimed unit whose effect is in flight stays with the effect path: its
/// fires become one unconfirmed item per subfamily that settles when the
/// effect does. A shared intent that still carries unmoved fires is never
/// superseded. Returns how many items were filed.
fn adopt_fire_unit(
    tx: &Transaction,
    agent: &str,
    key: &str,
    effect: Option<&str>,
    now: i64,
) -> rusqlite::Result<usize> {
    let fires = tx
        .prepare(GROUP_E_GROUP_FIRES_SQL)?
        .query_map(params![agent, key], read_fire)?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if fires.is_empty() {
        return Ok(0);
    }
    if let Some(effect_id) = effect {
        let adopted: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM inbox_item WHERE legacy_effect_id=?1)",
            [effect_id],
            |r| r.get(0),
        )?;
        if adopted {
            return Ok(0);
        }
        let status = intent_status(tx, effect_id)?;
        if !matches!(
            status.as_deref(),
            Some("not_sent" | "sent_pending" | "outcome_unknown" | "waiting_on_run")
        ) {
            // The claiming effect settled, or was pruned after settling: the
            // legacy path finished this unit.
            tx.execute(
                "UPDATE wake_fire SET superseded_at=?3 WHERE agent_id=?1
                 AND source_kind IN ('flow','external_event','schedule')
                 AND superseded_at IS NULL AND COALESCE(effect_id, input_key)=?2",
                params![agent, key, now],
            )?;
            return Ok(0);
        }
    }
    let mixed = effect
        .map(|e| mixed_with_unmoved(tx, e))
        .transpose()?
        .unwrap_or(false);
    let status = effect.map(|e| intent_status(tx, e)).transpose()?.flatten();
    // A claimed unit whose effect is in flight stays with the effect path:
    // its item is `unconfirmed` and settles when the effect does.
    let custody = effect.is_some() && (mixed || status.as_deref() != Some("not_sent"));
    // Partition the unit by subfamily: one item per subfamily, each keyed
    // like the producer's, all sharing the legacy effect when custody holds.
    let mut groups: std::collections::BTreeMap<&str, Vec<&LegacyFire>> =
        std::collections::BTreeMap::new();
    for fire in &fires {
        let family = match classify_fire(fire) {
            Subfamily::Digest | Subfamily::OwnerNotice => continue,
            Subfamily::TemplateExpiry => FLOW_TEMPLATE_EXPIRY,
            Subfamily::ExternalEvent => EXTERNAL_EVENT,
            Subfamily::Schedule => SCHEDULE,
        };
        groups.entry(family).or_default().push(fire);
    }
    let mut filed = 0;
    let mut scope_newest: std::collections::HashSet<String> = std::collections::HashSet::new();
    for (family, mut group) in groups {
        group.sort_by(|a, b| (b.created_at, &b.fire_id).cmp(&(a.created_at, &a.fire_id)));
        for fire in group {
            let subfamily = classify_fire(fire);
            // One pending edition per replace scope: an older edition of the
            // same scope is superseded without an item.
            if let Some(scope) = replace_scope(agent, fire, subfamily) {
                if !scope_newest.insert(scope) {
                    continue;
                }
            }
            let Some(content) = adopted_content(tx, fire, subfamily)? else {
                let _ = alarm_tx(tx, &format!("{family}_adopt_undecodable"), None, now);
                continue;
            };
            if existing_item(
                tx,
                &content.principal,
                &content.delegated_source,
                agent,
                &content.idempotency_key,
            )?
            .is_some()
            {
                continue;
            }
            if !custody {
                if let Some(replace_key) = &content.replace_key {
                    if native_pending_replace(
                        tx,
                        &content.principal,
                        &content.delegated_source,
                        agent,
                        replace_key,
                    )? {
                        // The inbox already owns this subject (record-time
                        // insertion); the legacy fire is redundant.
                        continue;
                    }
                }
            }
            if file_adopted(tx, agent, &content, custody, effect, now)?.is_some() {
                filed += 1;
            }
        }
    }
    if filed == 0 {
        // Nothing filed (every fire undecodable or already owned): still
        // retire the unit when nothing owns its delivery, so a later boot
        // does not read it again. Custody units stay for the legacy path.
        if !custody {
            retire_unit(tx, agent, key, effect, mixed, now)?;
        }
        return Ok(0);
    }
    if !custody {
        retire_unit(tx, agent, key, effect, mixed, now)?;
    }
    Ok(filed)
}

/// Adopt unsettled direct consent intents (install receipts and policy
/// notices the legacy path recorded as `prompt_session` effects). Each
/// becomes one unconfirmed item that follows its intent's settlement.
fn adopt_consent_intent(
    tx: &Transaction,
    effect_id: &str,
    target_session: &str,
    payload_json: &str,
    now: i64,
    report: &mut super::AdoptionReport,
) -> rusqlite::Result<()> {
    let adopted: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM inbox_item WHERE legacy_effect_id=?1)",
        [effect_id],
        |r| r.get(0),
    )?;
    if adopted {
        return Ok(());
    }
    let payload: Value = serde_json::from_str(payload_json).unwrap_or(Value::Null);
    let text = payload
        .get("parts")
        .and_then(Value::as_array)
        .iter()
        .flat_map(|parts| parts.iter())
        .filter_map(|part| part.get("text")?.as_str())
        .collect::<Vec<_>>()
        .join("\n");
    let target = match super::adopt_a::resolve_session_target_tx(tx, None, target_session)? {
        Ok(target) => target,
        Err(unresolved) => {
            let _ = alarm_tx(
                tx,
                &format!("{FLOW_OWNER_NOTICE}_adoption_{}", unresolved.as_str()),
                None,
                now,
            )?;
            report.unresolved += 1;
            return Ok(());
        }
    };
    let read_more = format!("consent notice {effect_id}");
    let source = json!({
        "consent_effect_id": effect_id,
        "full_text": strip_legacy_envelope(&text),
        "wake_policy": {"source_kind": "flow", "source_key": "flow_owner_notice"},
    });
    let mut slots = serde_json::Map::new();
    slots.insert(
        "text".into(),
        json!(bound_text(&strip_legacy_envelope(&text), &read_more)),
    );
    let mut notice = Notice::new(
        format!("flow_owner_notice:{effect_id}"),
        Content::template("flow_owner_notice.health.v1", slots),
        Attention::Wake,
    );
    notice.idempotency_key = format!("flow_owner_notice:{effect_id}");
    let context = InboxContext::core(FLOW_OWNER_NOTICE, Attention::Wake)
        .with_source(source, false)
        .for_legacy_adoption();
    let catalog = [InboxTemplate {
        id: "flow_owner_notice.health.v1",
        principals: &["core"],
    }];
    match insert_tx(tx, &context, &target, &notice, &catalog, now)? {
        Ok(reply) => {
            if let Some(item_id) = reply.item_id {
                tx.execute(
                    "UPDATE inbox_item SET legacy_effect_id=?2 WHERE item_id=?1",
                    params![item_id, effect_id],
                )?;
                report.adopted += 1;
            }
        }
        Err(refusal) => {
            let _ = alarm_tx(
                tx,
                &format!(
                    "{FLOW_OWNER_NOTICE}_adopt_refused_{}",
                    refusal.code.as_str()
                ),
                None,
                now,
            );
        }
    }
    Ok(())
}

fn legacy_settlement(status: Option<&str>, error_code: Option<&str>) -> AdoptionOutcome {
    use AdoptionOutcome::{Delivered, Other, RetiredWithoutPresentation};
    match (status, error_code) {
        (Some("completed"), _) => Delivered,
        // The effect path gave up without knowing whether the host saw it.
        (Some("terminal"), Some("undelivered_reconcile_exhausted")) => Other,
        // Retired, refused or suppressed: never presented.
        (Some("superseded") | Some("terminal"), _) => RetiredWithoutPresentation,
        // Still owned by the effect path, or outcome unknown, or pruned.
        _ => Other,
    }
}

/// Settle group (e) items adopted as unconfirmed from the current row of
/// their legacy intent: delivered becomes landed with notice state named so
/// no notice line names content that was delivered; retired without
/// presentation returns through the guarded return (pending for one inbox
/// delivery, replaced when a newer edition exists, target_terminal for a
/// worker that cannot resume).
pub(crate) fn reconcile_adopted_tx(tx: &Transaction, now: i64) -> rusqlite::Result<usize> {
    reconcile_adopted_selected_tx(tx, now, None)
}

fn reconcile_adopted_selected_tx(
    tx: &Transaction,
    now: i64,
    selected: Option<&str>,
) -> rusqlite::Result<usize> {
    let selection = if selected.is_some() {
        "AND i.item_id=?1"
    } else {
        "AND ?1 IS NULL"
    };
    let families = GROUP_E_FAMILIES
        .iter()
        .map(|f| format!("'{f}'"))
        .collect::<Vec<_>>()
        .join(",");
    let rows: Vec<(String, Option<String>, Option<String>)> = tx
        .prepare(&format!(
            "SELECT i.item_id, e.status, e.error_code FROM inbox_item i
             LEFT JOIN effect_intent e ON e.effect_id=i.legacy_effect_id
             WHERE i.state='unconfirmed' AND i.legacy_effect_id IS NOT NULL
                AND i.attempt_id IS NULL AND i.family IN ({families}) {selection} ORDER BY i.insert_seq"
        ))?
        .query_map([selected], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
        .collect::<rusqlite::Result<_>>()?;
    let mut changed = 0;
    for (item_id, status, error_code) in rows {
        let Some(item) = load_item(tx, &item_id)? else {
            continue;
        };
        if item.state != ItemState::Unconfirmed {
            continue;
        }
        match legacy_settlement(status.as_deref(), error_code.as_deref()) {
            AdoptionOutcome::Delivered => {
                tx.execute(
                    "UPDATE inbox_item SET state='landed', landing_kind='body', notice_state='named',
                     notice_attempt_id=NULL, terminal_at_ms=?2 WHERE item_id=?1",
                    params![item_id, now],
                )?;
            }
            AdoptionOutcome::RetiredWithoutPresentation => {
                attempt::unsent(tx, &item, &ReturnCause::Unblocked, now)?;
            }
            AdoptionOutcome::Other => continue,
        }
        changed += 1;
    }
    Ok(changed)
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
                now,
            )?;
            tx.commit()?;
            Ok(outcome)
        })
    }

    /// One committed write transaction of the group (e) adoption.
    fn group_e_adoption_tx<T>(
        &self,
        f: impl FnOnce(&Transaction<'_>) -> rusqlite::Result<T>,
    ) -> Result<T, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            let out = f(&tx)?;
            tx.commit()?;
            Ok(out)
        })
    }

    /// Module-start upgrade step for group (e): adopt only the (e) work the
    /// legacy path had not finished, then settle what has already settled.
    /// Every step commits in chunks, is idempotent, and a restart in the
    /// middle resumes where the last commit left off. Run before the inbox
    /// scheduler starts.
    pub fn inbox_adopt_group_e(&self, now: i64) -> Result<AdoptionReport, CoreStoreError> {
        let mut report = AdoptionReport::default();
        // Retire finished fires first, so no later step reads them. Each
        // chunk commits on its own, so a large backlog never holds the
        // write lock for the whole pass.
        let mut retired_total = 0;
        loop {
            let retired = self.group_e_adoption_tx(|tx| {
                tx.execute(
                    GROUP_E_RETIRE_DELIVERED_SQL,
                    params![now, ADOPTION_CHUNK as i64],
                )
            })?;
            retired_total += retired;
            if retired < ADOPTION_CHUNK {
                break;
            }
        }
        report.retired += retired_total;
        let groups: Vec<(String, String, Option<String>)> = self.with_conn(|conn| {
            conn.prepare(GROUP_E_FIRE_GROUPS_SQL)?
                .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
                .collect::<rusqlite::Result<Vec<_>>>()
        })?;
        for chunk in groups.chunks(ADOPTION_CHUNK) {
            report.adopted += self.group_e_adoption_tx(|tx| {
                let mut filed = 0;
                for (agent, key, effect) in chunk {
                    filed += adopt_fire_unit(tx, agent, key, effect.as_deref(), now)?;
                }
                Ok(filed)
            })?;
        }
        // Unsettled direct consent intents: install receipts and policy
        // notices the legacy path recorded as prompt_session effects.
        let intents: Vec<(String, String, String)> = self.with_conn(|conn| {
            conn.prepare(
                "SELECT effect_id, COALESCE(target_session,''), payload_json FROM effect_intent
                 WHERE status IN ('not_sent','sent_pending','outcome_unknown','waiting_on_run')
                   AND (effect_id LIKE 'consent-install-notice-%' OR effect_id LIKE 'flow-policy-notice-%')
                   AND NOT EXISTS(SELECT 1 FROM inbox_item i WHERE i.legacy_effect_id=effect_intent.effect_id)
                 ORDER BY created_at, effect_id",
            )?
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
            .collect::<rusqlite::Result<Vec<_>>>()
        })?;
        for chunk in intents.chunks(ADOPTION_CHUNK) {
            self.group_e_adoption_tx(|tx| {
                for (effect_id, session, payload) in chunk {
                    adopt_consent_intent(tx, effect_id, session, payload, now, &mut report)?;
                }
                Ok(())
            })?;
        }
        self.group_e_adoption_tx(|tx| reconcile_adopted_tx(tx, now))?;
        Ok(report)
    }

    /// Settle adopted group (e) items whose legacy intent settled since the
    /// last call. Returns how many items changed.
    pub fn inbox_reconcile_adopted_group_e(&self, now: i64) -> Result<usize, CoreStoreError> {
        self.reconcile_adopted_items(
            "reconcile_adopted_e",
            GROUP_E_FAMILIES,
            |_, status, error| legacy_settlement(status, error),
            |tx, id, now| reconcile_adopted_selected_tx(tx, now, Some(id)),
            now,
        )
    }
}
