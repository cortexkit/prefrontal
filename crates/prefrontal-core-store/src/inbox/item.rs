use cortexkit_role_agent_inbox::{
    errors::{Code, Refusal},
    post::{check_notice_len, Attention, Content, Notice, PostReply, PostRequest, MAX_LINKS},
    read::ItemState,
    withdraw::{WithdrawReply, WithdrawRequest, WithdrawState},
};
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use crate::{flow_install::FlowBoardStamp, mint_id, AlfonsoCoreStore, CoreStoreError};

pub const INBOX_RECEIPT_RETENTION_MS: i64 = 7 * 24 * 60 * 60 * 1000;
pub const INBOX_PENDING_LIMIT: i64 = 64;
/// The family of notices other modules post through `inbox.post`.
pub const MODULE_NOTICE_FAMILY: &str = "module_notice";
/// How many live pending notices one module may hold for one target. A module
/// over it is refused `inbox_full` and retries later with the same request.
pub const MODULE_PENDING_LIMIT: i64 = 20;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "id", rename_all = "snake_case")]
pub enum InboxTarget {
    Head(String),
    Worker(String),
}

impl InboxTarget {
    pub(crate) fn parts(&self) -> (&str, &str) {
        match self {
            Self::Head(id) => ("head", id),
            Self::Worker(id) => ("worker", id),
        }
    }
}

/// Trusted route metadata, constructed after authentication and sink admission.
/// Never deserialize this from request params. In particular, a flow's namespace
/// comes from the admitted sink stamp, not PostRequest.flow_id or notice data.
#[derive(Clone, Debug)]
pub struct InboxContext {
    principal: String,
    delegated_source: String,
    family: String,
    maximum_attention: Attention,
    core_internal: bool,
    legacy_adoption: bool,
    dnd_exempt: bool,
    source: Value,
    /// Live pending items this sender may hold per target before an external
    /// sender is refused `inbox_full` (core families only log past it).
    pending_limit: i64,
}

impl InboxContext {
    pub(super) fn peer(principal: &str, source: Value) -> Self {
        let mut context = Self::core("peer_message", Attention::Wake).with_source(source, false);
        context.principal = principal.into();
        context.delegated_source = "peer".into();
        context.core_internal = false;
        context
    }
    pub(super) fn for_legacy_adoption(mut self) -> Self {
        self.legacy_adoption = true;
        self
    }
    pub(super) fn parent_answer(principal: &str, source: Value) -> Self {
        let mut context =
            Self::core("parent_answer_to_worker", Attention::Wake).with_source(source, false);
        context.principal = principal.into();
        context
    }
    /// The answer to a head's question from the Fonso it reports to. It keeps the family,
    /// and so the delivery, of a user's answer, but must never speak for the user.
    pub(super) fn supervisor_answer(principal: &str, source: Value) -> Self {
        let mut context = Self::user_input("user_answer", source);
        context.principal = principal.into();
        context
    }
    pub(super) fn user_input(family: &str, source: Value) -> Self {
        let mut context = Self::core(family, Attention::Wake).with_source(source, true);
        context.principal = "user".into();
        context
    }
    pub fn core(family: &str, maximum_attention: Attention) -> Self {
        Self {
            principal: "core".into(),
            delegated_source: family.into(),
            family: family.into(),
            maximum_attention,
            core_internal: true,
            legacy_adoption: false,
            dnd_exempt: false,
            source: json!({}),
            pending_limit: INBOX_PENDING_LIMIT,
        }
    }

    pub fn flow_sink(
        attested_principal: &str,
        sink: &FlowBoardStamp,
        maximum_attention: Attention,
    ) -> Self {
        Self {
            principal: attested_principal.into(),
            delegated_source: sink.flow_id.clone(),
            family: "flow_digest".into(),
            maximum_attention,
            core_internal: false,
            legacy_adoption: false,
            dnd_exempt: false,
            source: json!({"flow_id": sink.flow_id, "flow_version": sink.flow_version,
                "code_hash": sink.code_hash}),
            pending_limit: INBOX_PENDING_LIMIT,
        }
    }

    /// An explicitly namespaced context for families whose delegated source
    /// is carried separately from the family name. The caller owns the
    /// namespacing: one namespace can never replace or withdraw another
    /// namespace's item, and a caller-supplied id is ignored. `core_internal`
    /// decides the over-limit rule: core families alarm, external ones refuse.
    pub fn namespaced(
        principal: &str,
        family: &'static str,
        delegated_source: &str,
        maximum_attention: Attention,
        core_internal: bool,
    ) -> Self {
        Self {
            principal: principal.into(),
            delegated_source: delegated_source.into(),
            family: family.into(),
            maximum_attention,
            core_internal,
            legacy_adoption: false,
            dnd_exempt: false,
            source: json!({}),
            pending_limit: INBOX_PENDING_LIMIT,
        }
    }

    /// A notice another module posts through `inbox.post`. The module id comes
    /// from the daemon-verified route, never from the request. The principal is
    /// the route's `reserved:<module>` label and the delegated source is the
    /// module id, so two modules never share an idempotency or replace key.
    /// Any admitted sender may wake its target; do-not-disturb holds the item
    /// as it holds any other notice.
    pub fn module(module_id: &str) -> Self {
        Self::namespaced(
            &format!("reserved:{module_id}"),
            MODULE_NOTICE_FAMILY,
            module_id,
            Attention::Wake,
            false,
        )
        .with_source(json!({"module_id": module_id}), false)
        .with_pending_limit(MODULE_PENDING_LIMIT)
    }

    /// Replace the default per-target pending limit for this sender.
    pub fn with_pending_limit(mut self, limit: i64) -> Self {
        self.pending_limit = limit;
        self
    }

    /// The trusted caller supplies source metadata and the DND exemption from
    /// its family policy. The store records them separately from notice fields.
    pub fn with_source(mut self, source: Value, dnd_exempt: bool) -> Self {
        self.source = source;
        self.dnd_exempt = dnd_exempt;
        self
    }
}

/// Trusted callers pass the allowed template entries. An empty catalog admits
/// text only; posting a notice cannot add templates to this catalog.
pub struct InboxTemplate<'a> {
    pub id: &'a str,
    pub principals: &'a [&'a str],
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct InboxItem {
    pub item_id: String,
    pub insert_seq: i64,
    pub principal: String,
    pub delegated_source: String,
    pub target: InboxTarget,
    pub family: String,
    pub source: Value,
    #[serde(default)]
    pub body_cleared: bool,
    pub dnd_exempt: bool,
    pub notice: Notice,
    pub state: ItemState,
    pub retired_reason: Option<String>,
    pub landing_kind: Option<String>,
    pub attempt_id: Option<String>,
    pub legacy_effect_id: Option<String>,
    pub notice_state: String,
    pub notice_attempt_id: Option<String>,
    pub read_at_ms: Option<i64>,
    pub created_at_ms: i64,
    pub terminal_at_ms: Option<i64>,
}
prefrontal_core::held_bytes!(serialized: InboxItem);

/// Delegated work families that pass a head's own do-not-disturb. During the
/// person's hold, a new edition is exempt only if its work began in the hold.
pub const DND_PASSING_FAMILIES: &[&str] = &[
    "ask_wake",
    // A worker's sandbox-escape request holds its command until the head
    // answers, like a worker question.
    crate::worker_escape::INBOX_FAMILY,
    "worker_queue",
    "worker_scope_stop",
    "worker_completion",
    crate::worker_pause::operator_notice::FAMILY,
    crate::store_set_back::INBOX_FAMILY,
    "worker_notice",
    "consult_completion",
    "campaign_notice",
    "sidekick_answer",
    crate::awaited_work::delivery::AWAITED_WORK_RESULT,
    "worker_stall_notice",
    "owned_execution_stall",
    crate::sidekick_progress::SPEND_PAUSE_INBOX_FAMILY,
    "revival_notice",
    "launch_refusal_notice",
    "worktree_include_copy_notice",
    "broca_worker_notice",
    "follow_up_preflight_failure",
];

pub fn passes_dnd(hold: super::DndHold, family: &str, source: &Value, dnd_exempt: bool) -> bool {
    use super::DndHold;
    match hold {
        DndHold::None => true,
        DndHold::Move => false,
        // The person's own words reach the Fonso, wherever they write them.
        _ if super::chat::is_from_owner(family, source) => true,
        DndHold::AgentSelf => dnd_exempt || passes_self_hold(family, source),
        DndHold::Person { .. } => {
            dnd_exempt
                || matches!(
                    family,
                    "review" | crate::worker_pause::operator_notice::FAMILY
                )
        }
    }
}

fn passes_self_hold(family: &str, source: &Value) -> bool {
    // The fallback note for an unanswerable permission question asks nothing.
    DND_PASSING_FAMILIES.contains(&family) && source["permission_unanswerable"] != true
}

/// A report's timestamp is not the start of its work. Resolve the work through
/// the producer's durable identity, or leave the edition non-exempt if the
/// originating record no longer exists.
fn delegated_work_start(
    c: &Connection,
    family: &str,
    source: &Value,
) -> rusqlite::Result<Option<i64>> {
    let task_sql = "SELECT time_created FROM manager_task WHERE background_task_id=?1";
    let sidekick_sql = "SELECT started_at_ms FROM agent_sidekick_work WHERE request_id=?1";
    let consult_sql = "SELECT created_at FROM consult WHERE consult_id=?1";
    let campaign_sql = "SELECT created_at FROM campaign WHERE campaign_id=?1";
    let (sql, key) =
        match family {
            "ask_wake" => (
                "SELECT COALESCE(t.time_created, s.created_at, p.created_at) FROM ask_requests a
               LEFT JOIN manager_task t ON t.background_task_id=a.task_id
               LEFT JOIN consult s ON s.consult_id=a.asker_session_id AND a.task_id IS NULL
               LEFT JOIN campaign p ON p.campaign_id=a.asker_session_id AND a.task_id IS NULL
              WHERE a.request_id=?1",
                &source["key"],
            ),
            crate::worker_escape::INBOX_FAMILY => (
                "SELECT t.time_created FROM worker_escape_request r
               JOIN manager_task t ON t.background_task_id=r.task_id WHERE r.request_id=?1",
                &source["request_id"],
            ),
            "worker_queue" => (task_sql, &source["currentness"]["task_id"]),
            "worker_scope_stop"
            | "worker_completion"
            | "worker_notice"
            | "worker_stall_notice"
            | "revival_notice"
            | "launch_refusal_notice"
            | "worktree_include_copy_notice"
            | "broca_worker_notice"
            | "follow_up_preflight_failure" => (task_sql, &source["task_id"]),
            "consult_completion" => (consult_sql, &source["consult_id"]),
            "campaign_notice" => (campaign_sql, &source["campaign_id"]),
            "sidekick_answer" => (sidekick_sql, &source["key"]),
            crate::sidekick_progress::SPEND_PAUSE_INBOX_FAMILY => {
                (sidekick_sql, &source["currentness"]["request_id"])
            }
            "owned_execution_stall" if source["paused_worker"].is_object() => {
                (task_sql, &source["paused_worker"]["execution_id"])
            }
            "owned_execution_stall" => {
                let work = &source["owned_execution"];
                let sql = match work["kind"].as_str() {
                    Some("task") => task_sql,
                    Some("sidekick") => sidekick_sql,
                    Some("consult") => consult_sql,
                    _ => return Ok(None),
                };
                (sql, &work["execution_id"])
            }
            crate::awaited_work::delivery::AWAITED_WORK_RESULT => {
                let module = source["module"].as_str();
                // A foreground sidekick can detach after it began. Its request's
                // start, not the time it opened the awaited-work row, governs.
                if module == Some(crate::awaited_work::sidekick::MODULE) {
                    (sidekick_sql, &source["work_key"])
                } else {
                    return c
                    .prepare_cached(
                        "SELECT opened_at_ms FROM awaited_work WHERE module_id=?1 AND work_key=?2",
                    )?
                    .query_row(params![module, source["work_key"].as_str()], |row| row.get(0))
                    .optional();
                }
            }
            // After the store is restored from backup, one notice can cover
            // several missing results without naming a single originating job.
            // Operator control passes on its own.
            _ => return Ok(None),
        };
    let Some(key) = key.as_str() else {
        return Ok(None);
    };
    c.prepare_cached(sql)?
        .query_row([key], |row| row.get::<_, Option<i64>>(0))
        .optional()
        .map(Option::flatten)
}

/// The chip label the apps show for a `notice` wake item. Every family core
/// delivers today has its own label; a family added later shows the shared
/// system label for its key prefix when one exists, and plain "Notice"
/// otherwise, so a new producer never shows an empty or internal name.
pub fn notice_title(family: &str, source: &Value) -> String {
    let label = match family {
        "ask_wake" | crate::worker_escape::INBOX_FAMILY => "Question",
        "parent_question_reminder" => "Question reminder",
        "ask_auto_resolved" => "Question closed automatically",
        "user_answer" => "Your answer",
        crate::ASK_KEPT_FOR_LATER_FAMILY => "Question kept for later",
        crate::ASK_OPENED_AGAIN_FAMILY => "Question opened again",
        "user_clarification" => "Your clarification",
        "user_message" => "Your message",
        "parent_answer_to_worker" => "Answer from the head",
        "review" => "Review notes",
        "worker_queue" => "Worker queued",
        "worker_scope_stop" => "Worker stopped",
        "delegated_worker_control" => "Worker paused or resumed",
        "worker_notice" | "broca_worker_notice" | "worktree_include_copy_notice" => "Worker notice",
        "worker_stall_notice" | "owned_execution_stall" => "Stuck work",
        "worker_finalize_nudge" => "Reminder to finish",
        "revival_notice" => "Worker resumed",
        "launch_refusal_notice" => "Launch refused",
        "follow_up_preflight_failure" => "Follow-up not sent",
        "worktree_retention_notice" => "Checkout kept",
        "consult_completion" => "Athena result",
        "campaign_notice" | "spec_caller_notice" => "Spec campaign update",
        "room_lifecycle" => "Room update",
        "runner_head_refresh" => "Plan update",
        "flow_digest" => "Flow digest",
        crate::mail_notice::FAMILY => crate::mail_notice::NOTICE_LABEL,
        "flow_owner_notice" => "Flow notice",
        "flow_template_expiry" => "Flow ending soon",
        "external_event" => "Outside event",
        "schedule" => "Scheduled wake",
        "wake_planner" => "Wake plan",
        "undelivered_notice_followup" => "Undelivered notice",
        "board_correction_nudge" => "Board reminder",
        "reasoning_stop_nudge" => "Reminder to continue",
        "module_notice" => "Module notice",
        crate::inbox::chat::FAMILY => "Chat message",
        super::voice_call::FAMILY => super::voice_call::LABEL,
        crate::spend_limit_notices::INBOX_FAMILY => "Spend limit",
        crate::unshipped_work_notices::INBOX_FAMILY => "Unreleased work",
        crate::store_set_back::INBOX_FAMILY => "A result may be missing",
        crate::restored::INBOX_FAMILY => crate::restored::INBOX_TITLE,
        _ => {
            let prefix = source["key"]
                .as_str()
                .unwrap_or(family)
                .split(':')
                .next()
                .unwrap_or(family);
            return crate::user_notice::system_notice_prefix_label(prefix)
                .map(|label| {
                    let mut chars = label.chars();
                    chars
                        .next()
                        .map(|first| first.to_uppercase().chain(chars).collect())
                        .unwrap_or_default()
                })
                .unwrap_or_else(|| "Notice".to_owned());
        }
    };
    label.to_owned()
}

impl InboxItem {
    /// A user's own message, not an answer or notice delivered on their behalf.
    pub fn is_user_turn(&self) -> bool {
        self.family == "user_message" && self.principal == "user"
    }

    /// This pending item as its row reads after `attempt` claimed it. A claim's
    /// own update changes only these two columns, so the item it loaded earlier
    /// in the same transaction need not be read and decoded again.
    pub(super) fn claimed_by(mut self, attempt: &str) -> Self {
        self.state = ItemState::InFlight;
        self.attempt_id = Some(attempt.to_owned());
        self
    }

    /// Whether this item can be delivered under the given hold.
    pub fn passes_dnd(&self, hold: super::DndHold) -> bool {
        passes_dnd(hold, &self.family, &self.source, self.dnd_exempt)
    }
}

fn encode(value: &impl Serialize) -> rusqlite::Result<String> {
    serde_json::to_string(value)
        .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))
}

fn decode<T: DeserializeOwned>(text: String) -> rusqlite::Result<T> {
    serde_json::from_str(&text).map_err(|error| {
        rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, Box::new(error))
    })
}

fn equality_hash(notice: &Notice) -> Result<String, Refusal> {
    let equality = json!({
        "content": notice.content, "attention": notice.attention,
        "replace_key": notice.replace_key, "deliver_after_ms": notice.deliver_after_ms,
        "expires_at_ms": notice.expires_at_ms, "links": notice.links, "data": notice.data,
    });
    let canonical = serde_jcs::to_vec(&equality)
        .map_err(|error| Refusal::new(Code::InvalidParams, error.to_string()))?;
    Ok(format!("{:x}", Sha256::digest(canonical)))
}

fn attention_token(attention: Attention) -> &'static str {
    match attention {
        Attention::Silent => "silent",
        Attention::Ride => "ride",
        Attention::Wake => "wake",
    }
}

pub(crate) fn row_to_item(row: &rusqlite::Row<'_>) -> rusqlite::Result<InboxItem> {
    #[cfg(any(test, feature = "test-support"))]
    super::read_metrics::record_body_columns(row, "item_id", &["source_json", "notice_json"]);
    let target_id: String = row.get("target_id")?;
    let target_kind: String = row.get("target_kind")?;
    let body_cleared = row.get("body_cleared")?;
    let family: String = row.get("family")?;
    let retired_reason: Option<String> = row.get("retired_reason")?;
    let mut source: Value = decode(row.get("source_json")?)?;
    let retired_reason = if family == crate::mail_notice::FAMILY {
        crate::mail_notice::retirement_reason(&mut source, retired_reason)
    } else {
        retired_reason
    };
    if body_cleared {
        // A stored metadata stub is not a successful provider result.
        source["result"] = crate::relay_record::retention::cleared_result_refusal();
    }
    Ok(InboxItem {
        item_id: row.get("item_id")?,
        insert_seq: row.get("insert_seq")?,
        principal: row.get("principal")?,
        delegated_source: row.get("delegated_source")?,
        target: if target_kind == "head" {
            InboxTarget::Head(target_id)
        } else {
            InboxTarget::Worker(target_id)
        },
        family,
        source,
        body_cleared,
        dnd_exempt: row.get("dnd_exempt")?,
        notice: decode(row.get("notice_json")?)?,
        state: decode(encode(&row.get::<_, String>("state")?)?)?,
        retired_reason,
        landing_kind: row.get("landing_kind")?,
        attempt_id: row.get("attempt_id")?,
        legacy_effect_id: row.get("legacy_effect_id")?,
        notice_state: row.get("notice_state")?,
        notice_attempt_id: row.get("notice_attempt_id")?,
        read_at_ms: row.get("read_at_ms")?,
        created_at_ms: row.get("created_at_ms")?,
        terminal_at_ms: row.get("terminal_at_ms")?,
    })
}

fn target_refusal(
    conn: &Connection,
    target: &InboxTarget,
    family: &str,
) -> rusqlite::Result<Option<Refusal>> {
    let InboxTarget::Worker(task_id) = target else {
        return Ok(None);
    };
    let known: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM manager_task WHERE background_task_id = ?1)",
        [task_id],
        |row| row.get(0),
    )?;
    if !known {
        return Ok(Some(Refusal::new(
            Code::InvalidParams,
            "unknown worker task",
        )));
    }
    // A notice admitted while the worker is running stays admitted: it may
    // still be due when the worker continues. Only a worker that already
    // finished refuses, and only for a family that cannot bring it back.
    Ok(super::claim::terminal_for(conn, target, family)?.then(|| {
        Refusal::new(
            Code::Other("target_terminal".into()),
            "worker cannot accept a follow-up",
        )
    }))
}

/// Store-private entry point for producers that already own a transaction. No
/// nested transaction is opened: producer state, item and receipt commit together.
pub(crate) fn insert_tx(
    tx: &Connection,
    context: &InboxContext,
    target: &InboxTarget,
    notice: &Notice,
    catalog: &[InboxTemplate<'_>],
    now: i64,
) -> rusqlite::Result<Result<PostReply, Refusal>> {
    insert_tx_with_encoding(tx, context, target, notice, catalog, now, None)
        .map(|result| result.map(|(reply, _crossed_limit)| reply))
}

pub(super) struct NoticeEncoding {
    source: String,
    hash: Result<String, Refusal>,
}

impl NoticeEncoding {
    pub(super) fn new(context: &InboxContext, notice: &Notice) -> rusqlite::Result<Self> {
        Ok(Self {
            source: encode(&context.source)?,
            hash: equality_hash(notice),
        })
    }
}

// The boolean reports a fresh core notice crossing its pending limit, not a
// replay or replacement while the same backlog is already over the limit.
pub(super) fn insert_tx_with_encoding(
    tx: &Connection,
    context: &InboxContext,
    target: &InboxTarget,
    notice: &Notice,
    catalog: &[InboxTemplate<'_>],
    now: i64,
    encoding: Option<NoticeEncoding>,
) -> rusqlite::Result<Result<(PostReply, bool), Refusal>> {
    let (hash, source) = match encoding {
        Some(encoding) => (encoding.hash, Some(encoding.source)),
        None => (equality_hash(notice), None),
    };
    let hash = match hash {
        Ok(hash) => hash,
        Err(refusal) => return Ok(Err(refusal)),
    };
    if let Some(receipt) = receipt_tx(tx, context, target, notice, &hash)? {
        return Ok(receipt.map(|reply| (reply, false)));
    }
    insert_fresh_tx(tx, context, target, notice, catalog, now, hash, source)
}

/// The first acceptance recorded for this namespaced idempotency key: its
/// reply when `hash` matches the first request, or `idempotency_conflict`.
fn receipt_tx(
    tx: &Connection,
    context: &InboxContext,
    target: &InboxTarget,
    notice: &Notice,
    hash: &str,
) -> rusqlite::Result<Option<Result<PostReply, Refusal>>> {
    let (kind, target_id) = target.parts();
    let receipt = tx
        .prepare_cached(
            "SELECT equality_hash, result_json FROM inbox_receipt
         WHERE principal=?1 AND delegated_source=?2 AND target_kind=?3 AND target_id=?4
           AND idempotency_key=?5",
        )?
        .query_row(
            params![
                context.principal,
                context.delegated_source,
                kind,
                target_id,
                notice.idempotency_key
            ],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
        )
        .optional()?;
    let Some((first_hash, result)) = receipt else {
        return Ok(None);
    };
    Ok(Some(if first_hash == hash {
        Ok(decode(result)?)
    } else {
        Err(Refusal::new(
            Code::IdempotencyConflict,
            "idempotency key has different content",
        ))
    }))
}

fn insert_fresh_tx(
    tx: &Connection,
    context: &InboxContext,
    target: &InboxTarget,
    notice: &Notice,
    catalog: &[InboxTemplate<'_>],
    now: i64,
    hash: String,
    source: Option<String>,
) -> rusqlite::Result<Result<(PostReply, bool), Refusal>> {
    let (kind, target_id) = target.parts();
    if notice
        .links
        .as_ref()
        .is_some_and(|links| links.len() > MAX_LINKS)
        || notice
            .deliver_after_ms
            .is_some_and(|time| time > i64::MAX as u64)
        || notice
            .expires_at_ms
            .is_some_and(|time| time > i64::MAX as u64)
    {
        return Ok(Err(Refusal::new(
            Code::InvalidParams,
            "invalid links or timestamp",
        )));
    }
    if let Content::Template(content) = &notice.content {
        let Some(template) = catalog.iter().find(|entry| entry.id == content.template.id) else {
            return Ok(Err(Refusal::new(
                Code::TemplateUnknown,
                "unknown inbox template",
            )));
        };
        if !template.principals.contains(&context.principal.as_str()) {
            return Ok(Err(Refusal::new(
                Code::TemplateNotAllowed,
                "template not allowed for principal",
            )));
        }
    }
    if !context.legacy_adoption {
        if let Some(refusal) = target_refusal(tx, target, &context.family)? {
            return Ok(Err(refusal));
        }
    }
    if kind == "head" && crate::agent_move::frozen(tx, target_id)? {
        let replaces_carried: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM inbox_item i
            JOIN agent_move_freeze f ON f.agent_id=i.target_id JOIN agent_move_member m USING(cut_id)
            WHERE m.table_name='inbox_item' AND m.row_key=json_array(i.item_id)
            AND i.principal=?1 AND i.delegated_source=?2 AND i.target_kind='head' AND i.target_id=?3 AND i.replace_key=?4 AND i.state='pending')",
            params![context.principal,context.delegated_source,target_id,notice.replace_key], |r| r.get(0))?;
        let actual_source = source.clone().map(decode::<Value>).transpose()?;
        let actual_source = actual_source.as_ref().unwrap_or(&context.source);
        let worker_wake = if context.core_internal
            && matches!(
                context.family.as_str(),
                "ask_wake" | "parent_question_reminder"
            ) {
            tx.query_row("SELECT EXISTS(SELECT 1 FROM ask_requests WHERE request_id=?1 AND task_id IS NOT NULL)",
                [actual_source.get("key").and_then(Value::as_str)], |r| r.get(0))?
        } else {
            false
        };
        if replaces_carried
            || (!worker_wake
                && crate::fed_handoff::admission_would_hold(
                    &context.family,
                    notice,
                    actual_source,
                )?)
        {
            return Err(crate::StoreRefusal::AgentMoveFrozen.error());
        }
    }
    // Federation bounds the complete frame; chat and voice-call intake check
    // their own text limits. All can carry more than an inbox.post notice.
    if !context.core_internal
        || !matches!(
            context.family.as_str(),
            crate::fed_handoff::INBOX_FAMILY | super::chat::FAMILY | super::voice_call::FAMILY
        )
    {
        if let Err(refusal) = check_notice_len(notice) {
            return Ok(Err(refusal));
        }
    }
    // Every item a peer context matches below is a peer message, so an open
    // do-not-disturb episode pauses their expiry as a move hold does.
    let hold_start = super::dnd::expiry_paused_since(
        tx,
        target,
        super::dnd::dnd_pauses_expiry(&context.family, context.dnd_exempt),
    )?;
    let previous = if context.legacy_adoption {
        None
    } else {
        tx.prepare_cached(
            "SELECT item_id, attention FROM inbox_item
           WHERE principal=+?1 AND delegated_source=+?2 AND target_kind=+?3 AND target_id=?4
            AND replace_key=?5 AND state='pending'
            AND (expires_at_ms IS NULL OR expires_at_ms>min(?6,coalesce(max(?7,created_at_ms),?6)))",
        )?
        .query_row(
            params![
                context.principal,
                context.delegated_source,
                kind,
                target_id,
                notice.replace_key,
                now,
                hold_start,
            ],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
        )
        .optional()?
    };
    if let Some((item_id, _)) = &previous {
        crate::agent_move::refuse_kept_item(tx, item_id)?;
    }
    let pending: i64 = tx.prepare_cached(
        "SELECT count(*) FROM inbox_item
           WHERE principal=+?1 AND delegated_source=+?2 AND target_kind=+?3 AND target_id=?4
            AND state='pending'
            AND (expires_at_ms IS NULL OR expires_at_ms>min(?5,coalesce(max(?6,created_at_ms),?5)))",
    )?.query_row(
        params![
            context.principal,
            context.delegated_source,
            kind,
            target_id,
            now,
            hold_start,
        ],
        |row| row.get(0),
    )?;
    if context.family == "room_post" {
        crate::slow_room_write::step(crate::slow_room_write::Step::InboxCount);
    }
    if pending - i64::from(previous.is_some()) >= context.pending_limit {
        if !context.core_internal {
            return Ok(Err(Refusal::new(
                Code::InboxFull,
                "sender's pending inbox limit reached",
            )));
        }
        tracing::error!(target_id, family = %context.family, pending, "core inbox pending limit exceeded");
    }
    let crossed_limit = context.core_internal
        && !context.legacy_adoption
        && pending == context.pending_limit
        && previous.is_none()
        && notice
            .expires_at_ms
            .is_none_or(|expires| (expires as i64) > now);
    let mut stored = notice.clone();
    let old_attention = previous
        .as_ref()
        .map(|(_, attention)| decode::<Attention>(encode(attention)?))
        .transpose()?;
    stored.attention = stored
        .attention
        .max(old_attention.unwrap_or(Attention::Silent))
        .min(context.maximum_attention);
    // An expired peer message is left to the sweep, which also tells the sender
    // of one that another computer handed over.
    tx.execute(
        "UPDATE inbox_item SET state='retired', retired_reason='expired', terminal_at_ms=?5
          WHERE principal=?1 AND delegated_source=?2 AND target_kind=?3 AND target_id=?4
            AND state='pending' AND family<>'peer_message'
            AND expires_at_ms<=min(?5,coalesce(max(?6,created_at_ms),?5))
            AND NOT EXISTS (SELECT 1 FROM agent_move_freeze f JOIN agent_move_member m USING(cut_id)
                WHERE m.table_name='inbox_item' AND m.row_key=json_array(inbox_item.item_id))",
        params![
            context.principal,
            context.delegated_source,
            kind,
            target_id,
            now,
            hold_start,
        ],
    )?;
    if let Some((old_id, _)) = previous {
        tx.execute(
            "UPDATE inbox_item SET state='retired', retired_reason='replaced', terminal_at_ms=?2
                    WHERE item_id=?1 AND state='pending'",
            params![old_id, now],
        )?;
    }
    let item_id = mint_id(tx, "inbox-item-")?;
    let dnd_exempt = context.dnd_exempt
        || (passes_self_hold(&context.family, &context.source)
            && match super::claim::dnd_hold_at(tx, target, now)? {
                super::DndHold::Person { started_at_ms } => {
                    delegated_work_start(tx, &context.family, &context.source)?
                        .is_some_and(|start| start >= started_at_ms && start <= now)
                }
                _ => false,
            });
    let source = match source {
        Some(source) => source,
        None => encode(&context.source)?,
    };
    tx.execute(
        "INSERT INTO inbox_item(item_id, principal, delegated_source, target_kind, target_id, family,
          source_json, dnd_exempt, idempotency_key, replace_key, notice_json, attention,
          deliver_after_ms, expires_at_ms, created_at_ms, state, runner_next_step)
         VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17)",
        params![item_id, context.principal, context.delegated_source, kind, target_id, context.family,
             source, dnd_exempt, stored.idempotency_key, stored.replace_key,
            encode(&stored)?, attention_token(stored.attention), crate::sql_int::bind(stored.deliver_after_ms.unwrap_or(0))?,
            stored.expires_at_ms.map(crate::sql_int::bind).transpose()?, now,if context.legacy_adoption {"unconfirmed"}else{"pending"},
            super::runner_delivery::wakes_next_step(&context.family, &context.source)],
    )?;
    let reply = PostReply::accepted(&item_id);
    tx.execute(
        "INSERT INTO inbox_receipt(principal,delegated_source,target_kind,target_id,idempotency_key,
          equality_hash,item_id,result_json) VALUES(?1,?2,?3,?4,?5,?6,?7,?8)",
        params![context.principal, context.delegated_source, kind, target_id, notice.idempotency_key,
            hash, item_id, encode(&reply)?],
    )?;
    super::retention::prepare_item(tx, &item_id, &context.family, &context.source, &stored)?;
    Ok(Ok((reply, crossed_limit)))
}

impl AlfonsoCoreStore {
    pub fn inbox_insert(
        &self,
        context: &InboxContext,
        target: &InboxTarget,
        notice: &Notice,
        catalog: &[InboxTemplate<'_>],
        now: i64,
    ) -> Result<Result<PostReply, Refusal>, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            let result = insert_tx(&tx, context, target, notice, catalog, now)?;
            tx.commit()?;
            Ok(result)
        })
    }

    /// Admission after route authorization. Addressing fields are deliberately
    /// ignored here: the trusted context and resolved target own the namespace.
    /// The external wire surface must authorize scope/target before calling this.
    pub fn inbox_post(
        &self,
        context: &InboxContext,
        target: &InboxTarget,
        request: &PostRequest,
        catalog: &[InboxTemplate<'_>],
        now: i64,
    ) -> Result<Result<PostReply, Refusal>, CoreStoreError> {
        self.inbox_insert(context, target, &request.notice, catalog, now)
    }

    /// Look up the receipt of an earlier acceptance before any fresh
    /// authorization: an identical retry answers its first acceptance marked
    /// `replayed`, a different request under the same key answers
    /// `idempotency_conflict`, and `None` means this key was never accepted.
    pub fn inbox_post_receipt(
        &self,
        context: &InboxContext,
        target: &InboxTarget,
        notice: &Notice,
    ) -> Result<Option<Result<PostReply, Refusal>>, CoreStoreError> {
        // A notice that cannot be hashed was never accepted; the fresh
        // insert refuses it.
        let Ok(hash) = equality_hash(notice) else {
            return Ok(None);
        };
        let receipt = self.with_read(|conn| receipt_tx(conn, context, target, notice, &hash))?;
        Ok(receipt.map(|result| result.map(|reply| reply.with_replayed(true))))
    }

    /// Every target holding an item this sender's namespace selects with the
    /// withdraw selector, in any state. A caller that cannot name the target
    /// uses this to find it, and must not choose when there are several.
    pub fn inbox_withdraw_targets(
        &self,
        context: &InboxContext,
        request: &WithdrawRequest,
    ) -> Result<Vec<InboxTarget>, CoreStoreError> {
        let (column, key) = match request {
            WithdrawRequest::Idempotency(selector) => {
                ("idempotency_key", &selector.idempotency_key)
            }
            WithdrawRequest::Replace(selector) => ("replace_key", &selector.replace_key),
        };
        self.with_read(|conn| {
            let sql = format!(
                "SELECT DISTINCT target_kind, target_id FROM inbox_item
                 WHERE principal=?1 AND delegated_source=?2 AND {column}=?3
                 ORDER BY target_kind, target_id"
            );
            let mut statement = conn.prepare(&sql)?;
            let rows = statement.query_map(
                params![context.principal, context.delegated_source, key],
                |row| {
                    let kind: String = row.get(0)?;
                    let id: String = row.get(1)?;
                    Ok(if kind == "head" {
                        InboxTarget::Head(id)
                    } else {
                        InboxTarget::Worker(id)
                    })
                },
            )?;
            rows.collect()
        })
    }

    pub fn inbox_get(&self, item_id: &str) -> Result<Option<InboxItem>, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT * FROM inbox_item WHERE item_id=?1",
                [item_id],
                row_to_item,
            )
            .optional()
        })
    }

    pub fn inbox_withdraw(
        &self,
        context: &InboxContext,
        target: &InboxTarget,
        request: &WithdrawRequest,
        now: i64,
    ) -> Result<WithdrawReply, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            let (kind, target_id) = target.parts();
            let hold_start = super::dnd::expiry_paused_since(
                &tx,
                target,
                super::dnd::dnd_pauses_expiry(&context.family, context.dnd_exempt),
            )?;
            tx.execute(
                "UPDATE inbox_item SET state='retired', retired_reason='expired', terminal_at_ms=?5
                 WHERE principal=?1 AND delegated_source=?2 AND target_kind=?3 AND target_id=?4
                   AND state='pending' AND expires_at_ms<=min(?5,coalesce(max(?6,created_at_ms),?5))
                   AND NOT EXISTS (SELECT 1 FROM agent_move_freeze f JOIN agent_move_member m USING(cut_id)
                       WHERE m.table_name='inbox_item' AND m.row_key=json_array(inbox_item.item_id))
                   AND NOT EXISTS (SELECT 1 FROM agent_move_tombstone t JOIN agent_move_kept k USING(cut_id)
                       WHERE t.agent_id=inbox_item.target_id AND k.table_name='inbox_item' AND k.row_key=json_array(inbox_item.item_id))",
                 params![context.principal, context.delegated_source, kind, target_id, now, hold_start],
            )?;
            let (column, key) = match request {
                WithdrawRequest::Idempotency(selector) => ("idempotency_key", &selector.idempotency_key),
                WithdrawRequest::Replace(selector) => ("replace_key", &selector.replace_key),
            };
            // Pending wins even if an older edition is still owned by an attempt.
            let sql = format!("SELECT item_id, state FROM inbox_item
                WHERE principal=?1 AND delegated_source=?2 AND target_kind=?3 AND target_id=?4
                  AND {column}=?5
                ORDER BY (state='pending') DESC, insert_seq DESC LIMIT 1");
            let selected = tx.query_row(&sql,
                params![context.principal, context.delegated_source, kind, target_id, key],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
            ).optional()?;
            let state = match selected {
                Some((item_id, state)) if state == "pending" => {
                    crate::agent_move::refuse_kept_item(&tx, &item_id)?;
                    if crate::agent_move::protected_item(&tx, &item_id)? {
                        return Err(crate::StoreRefusal::AgentMoveFrozen.error());
                    }
                    tx.execute("UPDATE inbox_item SET state='retired', retired_reason='withdrawn', terminal_at_ms=?2
                                WHERE item_id=?1 AND state='pending'", params![item_id, now])?;
                    WithdrawState::Withdrawn
                }
                Some((_, state)) => match state.as_str() {
                    "in_flight" | "unconfirmed" | "handed_off" => WithdrawState::Other(state),
                    "landed" | "delivered_remote" => WithdrawState::AlreadyDelivered,
                    _ => WithdrawState::NotFound,
                },
                None => WithdrawState::NotFound,
            };
            tx.commit()?;
            Ok(WithdrawReply::new(state))
        })
    }
}
