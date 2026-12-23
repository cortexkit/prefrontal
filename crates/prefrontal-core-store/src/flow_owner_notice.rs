//! Owner health notices share the sink receipt journal and the inbox. The
//! receipt and the item commit together so a retry cannot alert twice.
use crate::wake_delivery::CreateWakeFireInput;
use crate::{AlfonsoCoreStore, CoreStoreError};
use rusqlite::{params, Connection};

#[derive(Debug, PartialEq, Eq)]
pub enum OwnerNoticeTarget {
    Accepted,
    Owner(String),
    Refused(&'static str),
}

fn receipt_key(notice_id: &str) -> String {
    serde_json::json!(["flow.owner_notice", notice_id]).to_string()
}

fn target(
    conn: &Connection,
    notice_id: &str,
    flow_id: &str,
    version: i64,
    reported_owner: Option<&str>,
) -> rusqlite::Result<OwnerNoticeTarget> {
    let recorded: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM flow_sink_receipt WHERE request_key=?1)",
        [receipt_key(notice_id)],
        |row| row.get(0),
    )?;
    if recorded {
        return Ok(OwnerNoticeTarget::Accepted);
    }
    if let Some(agent_id) = reported_owner {
        return live_owner(conn, agent_id);
    }
    if let Some(row) = crate::flow_templates::lookup(conn, flow_id)? {
        return if row.state == "live" && row.record.version == version {
            live_owner(conn, &row.record.agent_id)
        } else {
            Ok(OwnerNoticeTarget::Refused("flow_version_not_approved"))
        };
    }
    if let Some(row) = crate::flow_instance::lookup_in_connection(conn, flow_id)? {
        return if row.removed_at_ms.is_none()
            && !row.disabled
            && row.recorded_conflict.is_none()
            && (row.confirmed_version == Some(version) || row.admitted_versions.contains(&version))
        {
            live_owner(conn, &row.agent_id)
        } else {
            Ok(OwnerNoticeTarget::Refused("flow_version_not_approved"))
        };
    }
    Ok(OwnerNoticeTarget::Refused("flow_not_installed"))
}

fn live_owner(conn: &Connection, agent_id: &str) -> rusqlite::Result<OwnerNoticeTarget> {
    let live: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM agent WHERE agent_id=?1 AND terminal_reason IS NULL)",
        [agent_id],
        |row| row.get(0),
    )?;
    Ok(if live {
        OwnerNoticeTarget::Owner(agent_id.to_owned())
    } else {
        OwnerNoticeTarget::Refused("owner_unknown")
    })
}

impl AlfonsoCoreStore {
    pub fn flow_owner_notice_target(
        &self,
        notice_id: &str,
        flow_id: &str,
        version: i64,
        reported_owner: Option<&str>,
    ) -> Result<OwnerNoticeTarget, CoreStoreError> {
        self.with_conn(|conn| target(conn, notice_id, flow_id, version, reported_owner))
    }

    pub fn commit_flow_owner_notice(
        &self,
        notice_id: &str,
        input: &CreateWakeFireInput,
        reported_owner: Option<&str>,
        now: i64,
    ) -> Result<OwnerNoticeTarget, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let flow_id = input.origin_flow_id.as_deref().ok_or(rusqlite::Error::InvalidQuery)?;
            let version = input.origin_flow_version.ok_or(rusqlite::Error::InvalidQuery)?;
            match target(&tx, notice_id, flow_id, version, reported_owner)? {
                OwnerNoticeTarget::Owner(owner) if owner == input.agent_id => {}
                OwnerNoticeTarget::Owner(_) => return Ok(OwnerNoticeTarget::Refused("owner_changed")),
                other => return Ok(other),
            }
            // The inbox replace key keeps one pending health edition per
            // flow; a newer notice retires the older pending one.
            let text = input.machine_value.get("body").and_then(|body| body.as_str()).unwrap_or("").to_owned();
            let machine = prefrontal_core::rfc8785::canonical_json(&input.machine_value)
                .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
            crate::inbox::adopt_e::insert_flow_owner_health_conn(&tx, &input.agent_id, flow_id, version, notice_id, text, now)?;
            tx.execute(
                "INSERT INTO flow_sink_receipt(request_key,payload_digest,reply_json,created_at) VALUES(?1,?2,'{\"accepted\":true}',?3)",
                params![receipt_key(notice_id), blake3::hash(machine.as_bytes()).to_hex().to_string(), crate::now_ms()],
            )?;
            tx.commit()?;
            Ok(OwnerNoticeTarget::Accepted)
        })
    }
}
