//! Flow admission and notice policy commit under the same writer transaction.
use super::*;
use crate::flow_install::{FlowBoardStamp, FlowSinkAuthority};
use crate::FlowBoardStoreError;
use serde_json::{json, Value};

fn json_err(error: serde_json::Error) -> rusqlite::Error {
    rusqlite::Error::ToSqlConversionFailure(Box::new(error))
}

fn refused(code: &str) -> rusqlite::Error {
    rusqlite::Error::InvalidParameterName(code.into())
}

impl AlfonsoCoreStore {
    pub fn commit_flow_notice_with_authority(
        &self,
        stamp: &FlowBoardStamp,
        client_id: &str,
        severity: Option<&str>,
        content: impl FnOnce() -> Result<UserNoticeContent, &'static str>,
        key: &str,
        resolution: Option<&str>,
        clock: impl FnOnce() -> i64,
        authority: FlowSinkAuthority<'_>,
    ) -> Result<Value, FlowBoardStoreError> {
        self.with_flow_board_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            let FlowSinkAuthority::Basal { agent_id, .. } = authority;
            let owner = agent_id.ok_or_else(|| refused("notice_requires_agent_flow"))?;
            let sender = UserNoticeSender { kind: "flow", id: &stamp.flow_id, subject_agent_id: Some(owner) };
            // Authorization precedes replay: revocation must also stop retries.
            let replay: Option<String> = tx.query_row(
                "SELECT reply_json FROM user_notice_client_reply WHERE sender_kind='flow' AND sender_id=?1 AND client_id=?2",
                params![stamp.flow_id, client_id], |r| r.get(0)).optional()?;
            if let Some(reply) = replay {
                return serde_json::from_str(&reply).map_err(json_err);
            }
            let reply = if severity.is_some() {
                let reply = send::send_conn(&tx, &sender, Some(client_id), content, clock)?
                    .map_err(refused)?;
                json!(reply)
            } else {
                let reply = send::resolve_conn(&tx, &sender, Some(key), None, resolution, clock)?
                    .ok_or_else(|| refused("notice.not_found"))?;
                let reply = json!(reply);
                tx.execute("INSERT INTO user_notice_client_reply(sender_kind,sender_id,client_id,notice_id,reply_json) VALUES('flow',?1,?2,?3,?4)",
                    params![stamp.flow_id,client_id,reply["id"].as_i64(),reply.to_string()])?;
                reply
            };
            tx.commit()?;
            Ok(reply)
        })
    }

    pub fn flow_notice_name(&self, flow: &str) -> Result<Option<String>, CoreStoreError> {
        self.with_read(|conn| conn.query_row(
            "SELECT coalesce(json_extract(manifest_json,'$.title'),?1) FROM (
                SELECT p.manifest_json,p.version FROM flow_package p JOIN flow_instance i ON i.package=p.package WHERE i.flow_id=?1
                UNION ALL SELECT p.manifest_json,p.version FROM flow_package p JOIN flow_template_instance i ON i.template=p.package AND i.version=p.version WHERE i.flow_id=?1
            ) ORDER BY version DESC LIMIT 1",
            [flow], |r| r.get(0)).optional())
    }

    pub fn flow_notice_author(&self, flow: &str) -> Result<Option<String>, CoreStoreError> {
        self.with_read(|conn| conn.query_row(
            "SELECT subject_agent_id FROM user_notice WHERE sender_kind='flow' AND sender_id=?1 ORDER BY updated_at DESC,id DESC LIMIT 1",
            [flow], |r| r.get(0)).optional().map(Option::flatten))
    }
}
