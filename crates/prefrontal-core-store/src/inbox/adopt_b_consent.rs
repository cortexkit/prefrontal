//! Consent feed dispositions and direct Cingulate notices are two receipts for
//! one logical resolution. Their shared source identity prevents duplicate turns.

use cortexkit_role_agent_inbox::read::ItemState;
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use serde_json::{json, Value};

use super::{
    adopt_a,
    adopt_b::{insert_notice, ASK_AUTO_RESOLVED_DESCRIPTION},
    AdoptionReport, CoreNoticeOutcome, InboxItem, InboxTarget,
};
use crate::{AlfonsoCoreStore, CoreStoreError};

pub const CONSENT_OUTBOX_KEY: &str = "consent_outcomes/v1";

fn json_error(error: serde_json::Error) -> rusqlite::Error {
    rusqlite::Error::ToSqlConversionFailure(Box::new(error))
}

/// The item for one consent resolution. Every writer of `consent_id` also
/// writes the same id as `key`, so the `key` term lets the lookup seek the
/// inbox key index.
pub(crate) const CONSENT_UNIT_SQL: &str = "SELECT item_id FROM inbox_item
    WHERE json_extract(source_json,'$.key')=?4 AND target_kind=?1 AND target_id=?2
      AND json_extract(source_json,'$.consent_provider')=?3 AND json_extract(source_json,'$.consent_id')=?4
    ORDER BY insert_seq LIMIT 1";

pub(super) fn unit(
    conn: &Connection,
    provider: &str,
    id: &str,
    target: &InboxTarget,
) -> rusqlite::Result<Option<InboxItem>> {
    let (kind, target_id) = super::target_parts(target);
    let item: Option<String> = conn
        .query_row(
            CONSENT_UNIT_SQL,
            params![kind, target_id, provider, id],
            |r| r.get(0),
        )
        .optional()?;
    item.map(|id| super::load_item(conn, &id))
        .transpose()
        .map(Option::flatten)
}

fn link_outbox(conn: &Connection, item: &str, key: &str, record: &str) -> rusqlite::Result<()> {
    let exists:bool=conn.query_row("SELECT EXISTS(SELECT 1 FROM inbox_item i,json_each(i.source_json,'$.outbox_refs') r
        WHERE i.item_id=?1 AND json_extract(r.value,'$.key')=?2 AND json_extract(r.value,'$.record')=?3)",params![item,key,record],|r|r.get(0))?;
    if !exists {
        conn.execute("UPDATE inbox_item SET source_json=json_insert(json_set(source_json,'$.outbox_refs',json(COALESCE(json_extract(source_json,'$.outbox_refs'),'[]'))),
            '$.outbox_refs[#]',json_object('key',?2,'record',?3)) WHERE item_id=?1",params![item,key,record])?;
    }
    Ok(())
}

pub(super) fn link_permission(
    conn: &Connection,
    item: &InboxItem,
    id: &str,
    purpose: &str,
    round: u64,
) -> rusqlite::Result<()> {
    let exists = item.source["permission_purpose"].as_str() == Some(purpose)
        && item.source["key"].as_str() == Some(id)
        && item.source["permission_body"]["round"]
            .as_u64()
            .unwrap_or(0)
            == round
        || item.source["permission_receipts"]
            .as_array()
            .is_some_and(|refs| {
                refs.iter().any(|r| {
                    r["id"] == id
                        && r["purpose"] == purpose
                        && r["round"].as_u64().unwrap_or(0) == round
                })
            });
    if !exists {
        let mut receipt = json!({"id":id,"purpose":purpose});
        if round > 0 {
            receipt["round"] = json!(round);
        }
        conn.execute("UPDATE inbox_item SET source_json=json_insert(json_set(source_json,'$.permission_receipts',json(COALESCE(json_extract(source_json,'$.permission_receipts'),'[]'))),
            '$.permission_receipts[#]',json(?2)) WHERE item_id=?1",params![item.item_id,receipt.to_string()])?;
    }
    if item.state == ItemState::Landed {
        conn.execute(
            "UPDATE tool_permission_notice SET delivered=1 WHERE elicitation_id=?1 AND purpose=?2 AND round=?3",
            params![id, purpose, crate::sql_int::bind(round)?],
        )?;
    }
    Ok(())
}

pub(super) fn save_tx(
    tx: &Transaction<'_>,
    key: &str,
    outbox: &mut Value,
    now: i64,
) -> rusqlite::Result<AdoptionReport> {
    let mut report = AdoptionReport::default();
    let Some(records) = outbox.get_mut("records").and_then(Value::as_object_mut) else {
        return Ok(report);
    };
    for (record_key, record) in records {
        if record["delivered"] == true || !record["notice"].is_object() {
            continue;
        }
        let notice = &record["notice"];
        let Some(agent) = notice["agent"].as_str() else {
            continue;
        };
        let live:bool=tx.query_row(&format!("SELECT EXISTS(SELECT 1 FROM agent WHERE agent_id=?1 AND {} AND terminal_reason IS NULL)",super::HEAD_ROLE_SQL),[agent],|r|r.get(0))?;
        if !live {
            record["reason"] = json!("head_ended");
            record["delivered"] = json!(true);
            continue;
        }
        let target = InboxTarget::Head(agent.into());
        let provider = record["provider"].as_str().unwrap_or("unknown");
        let id = record["elicitation_id"]
            .as_str()
            .map(str::to_owned)
            .or_else(|| {
                record_key
                    .strip_prefix("consent-notice-")
                    .and_then(|encoded| serde_json::from_str::<[String; 3]>(encoded).ok())
                    .map(|[_, _, id]| id)
            })
            .unwrap_or_else(|| record_key.clone());
        if let Some(item) = unit(tx, provider, &id, &target)? {
            link_outbox(tx, &item.item_id, key, record_key)?;
            if item.state == ItemState::Landed {
                record["delivered"] = json!(true);
            }
            continue;
        }
        let effect = if provider == "cingulate" {
            format!("consent-answered-{id}")
        } else {
            record_key.clone()
        };
        let legacy: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM effect_intent WHERE effect_id=?1)",
            [&effect],
            |r| r.get(0),
        )?;
        let resolution = record["resolution_kind"].as_str();
        // Old outboxes discarded the attested state. An existing effect keeps
        // exclusive custody; records without one enter the inbox once, held.
        if resolution.is_none() && legacy {
            report.unresolved += 1;
            continue;
        }
        let resolution = resolution.unwrap_or("unknown_legacy");
        let family = if resolution == "answered" {
            "user_answer"
        } else {
            "ask_auto_resolved"
        };
        let text = super::legacy_payload_text(
            &json!({"parts":[{"type":"text","text":notice["text"]}]}).to_string(),
        );
        let text = if family == "ask_auto_resolved" {
            format!("{ASK_AUTO_RESOLVED_DESCRIPTION}\n\n{text}")
        } else {
            text
        };
        let result = insert_notice(
            tx,
            family,
            format!("permission:consent_answered:{provider}:{id}"),
            &target,
            text,
            json!({"key":id,"consent_provider":provider,"consent_id":id,"resolution_kind":resolution,
                "currentness":{"kind":"consent_outbox","key":key,"record":record_key,"agent_id":agent}}),
            None,
            now,
        )?;
        if let CoreNoticeOutcome::Inserted { item_id, .. } = result {
            link_outbox(tx, &item_id, key, record_key)?;
            if legacy {
                tx.execute("UPDATE inbox_item SET state='unconfirmed',legacy_effect_id=?2 WHERE item_id=?1",params![item_id,effect])?;
            }
            report.adopted += 1;
        }
    }
    tx.execute(
        "INSERT INTO module_config(key,value_json,updated_at) VALUES(?1,?2,?3)
        ON CONFLICT(key) DO UPDATE SET value_json=excluded.value_json,updated_at=excluded.updated_at
        WHERE module_config.value_json<>excluded.value_json",
        params![key, outbox.to_string(), now],
    )?;
    Ok(report)
}

pub(super) fn current(
    conn: &Connection,
    key: &str,
    record: &str,
    agent: &str,
) -> rusqlite::Result<bool> {
    conn.query_row(&format!("SELECT EXISTS(SELECT 1 FROM module_config c,json_each(c.value_json,'$.records') r,agent a
        WHERE c.key=?1 AND r.key=?2 AND json_extract(r.value,'$.delivered')=0
        AND a.agent_id=?3 AND a.{} AND a.terminal_reason IS NULL)",super::HEAD_ROLE_SQL),params![key,record,agent],|r|r.get(0))
}

pub(super) fn settle_links(conn: &Connection, item: &InboxItem, now: i64) -> rusqlite::Result<()> {
    if let Some(refs) = item.source["permission_receipts"].as_array() {
        for receipt in refs {
            if let (Some(id), Some(purpose)) = (receipt["id"].as_str(), receipt["purpose"].as_str())
            {
                conn.execute("UPDATE tool_permission_notice SET delivered=1 WHERE elicitation_id=?1 AND purpose=?2 AND round=?3",params![id,purpose,crate::sql_int::bind(receipt["round"].as_u64().unwrap_or(0))?])?;
            }
        }
    }
    if let Some(refs) = item.source["outbox_refs"].as_array() {
        for reference in refs {
            let (Some(key), Some(record)) =
                (reference["key"].as_str(), reference["record"].as_str())
            else {
                continue;
            };
            let raw: Option<String> = conn
                .query_row(
                    "SELECT value_json FROM module_config WHERE key=?1",
                    [key],
                    |r| r.get(0),
                )
                .optional()?;
            let Some(raw) = raw else {
                continue;
            };
            let mut outbox: Value = serde_json::from_str(&raw).map_err(json_error)?;
            if let Some(entry) = outbox
                .get_mut("records")
                .and_then(Value::as_object_mut)
                .and_then(|records| records.get_mut(record))
            {
                entry["delivered"] = json!(true);
                conn.execute(
                    "UPDATE module_config SET value_json=?2,updated_at=?3 WHERE key=?1",
                    params![key, outbox.to_string(), now],
                )?;
            }
        }
    }
    Ok(())
}

pub(super) fn adopt_tx(tx: &Transaction<'_>, now: i64) -> rusqlite::Result<AdoptionReport> {
    let raw: Option<String> = tx
        .query_row(
            "SELECT value_json FROM module_config WHERE key=?1",
            [CONSENT_OUTBOX_KEY],
            |r| r.get(0),
        )
        .optional()?;
    let Some(raw) = raw else {
        return Ok(AdoptionReport::default());
    };
    let mut outbox: Value = serde_json::from_str(&raw).map_err(json_error)?;
    save_tx(tx, CONSENT_OUTBOX_KEY, &mut outbox, now)
}

impl AlfonsoCoreStore {
    /// Save an attested feed disposition and its item in the same transaction,
    /// before the feed cursor can advance past that disposition.
    pub fn inbox_save_consent_outbox(
        &self,
        key: &str,
        value: &str,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction_with_behavior(
                conn,
                TransactionBehavior::Immediate,
            )?;
            let mut outbox: Value = serde_json::from_str(value).map_err(json_error)?;
            save_tx(&tx, key, &mut outbox, now)?;
            adopt_a::reconcile_adopted_tx(&tx, now)?;
            tx.commit_input()?;
            Ok(())
        })
    }

    pub fn inbox_consent_notice_done(
        &self,
        provider: &str,
        id: &str,
        agent: &str,
        effect: &str,
    ) -> Result<bool, CoreStoreError> {
        self.with_read(|conn| {
            if let Some(item)=unit(conn,provider,id,&InboxTarget::Head(agent.into()))? {
                return Ok(matches!(item.state,ItemState::Landed|ItemState::Retired));
            }
            conn.query_row("SELECT EXISTS(SELECT 1 FROM effect_intent WHERE effect_id=?1 AND status IN ('completed','superseded','terminal'))",[effect],|r|r.get(0))
        })
    }
}
