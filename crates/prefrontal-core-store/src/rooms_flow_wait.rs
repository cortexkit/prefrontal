//! Flow lifecycle transitions and the native board waits they resolve.
use super::*;

pub(super) fn flow_owner(conn: &Connection, id: &str) -> rusqlite::Result<Option<String>> {
    conn.query_row(
        "SELECT agent_id FROM flow_template_instance WHERE flow_id=?1
         UNION ALL SELECT agent_id FROM flow_instance WHERE flow_id=?1 ORDER BY 1 LIMIT 1",
        [id],
        |r| r.get(0),
    )
    .optional()
}

/// The board label for a wait on this flow: a short name for each
/// first-party watcher template, else "flow".
pub(super) fn label(conn: &Connection, id: &str) -> rusqlite::Result<String> {
    let template: Option<String> = conn
        .query_row(
            "SELECT template FROM flow_template_instance WHERE flow_id=?1",
            [id],
            |r| r.get(0),
        )
        .optional()?;
    Ok(match template.as_deref() {
        Some("remind-at") => "timer",
        Some("watch-github") => "github",
        Some("watch-git") => "git",
        Some("watch-file") => "file",
        Some("github-ci-watch") => "ci",
        _ => "flow",
    }
    .to_string())
}

pub(super) fn validate_ref(
    conn: &Connection,
    owner: &RoomIdentity,
    id: &str,
) -> rusqlite::Result<bool> {
    if let Some(agent) = flow_owner(conn, id)? {
        return Ok(flow_board_owner(conn, &agent, false).is_ok_and(|identity| identity == *owner));
    }
    let Some(agent) = crate::residence_session::primary_board_agent_at_conn(
        conn,
        &owner.harness,
        &owner.session_id,
    )?
    else {
        return Ok(false);
    };
    has_delivery_evidence(conn, &agent, id)
}

pub(super) fn validate_agent_ref(
    conn: &Connection,
    agent: &str,
    flow: &str,
) -> rusqlite::Result<bool> {
    match flow_owner(conn, flow)? {
        Some(owner) => Ok(owner == agent),
        None => has_delivery_evidence(conn, agent, flow),
    }
}

/// Whether `agent` may wait on `flow`: it delivered to the agent before, or the agent wrote
/// it and it can run ([`AlfonsoCoreStore::note_own_flow`]).
fn has_delivery_evidence(conn: &Connection, agent: &str, flow: &str) -> rusqlite::Result<bool> {
    conn.prepare_cached(
        "SELECT EXISTS(SELECT 1 FROM flow_delivery_evidence WHERE agent=?1 AND flow=?2)",
    )?
    .query_row(params![agent, flow], |r| r.get(0))
}

pub(crate) fn record_delivery_evidence(
    conn: &Connection,
    agent: &str,
    flow: &str,
) -> rusqlite::Result<()> {
    // A late receipt must not recreate evidence after the agent's retirement.
    conn.prepare_cached(
        "INSERT INTO flow_delivery_evidence(agent, flow)
         SELECT ?1, ?2 WHERE NOT EXISTS (
            SELECT 1 FROM agent WHERE agent_id=?1 AND terminal_reason IS NOT NULL
         ) ON CONFLICT(agent, flow) DO NOTHING",
    )?
    .execute(params![agent, flow])?;
    Ok(())
}

pub(crate) fn forget_delivery_evidence(conn: &Connection, agent: &str) -> rusqlite::Result<()> {
    conn.execute("DELETE FROM flow_delivery_evidence WHERE agent=?1", [agent])?;
    Ok(())
}

pub(crate) fn record_delivery_in_connection(
    conn: &Connection,
    agent: &str,
    flow: &str,
    now: i64,
) -> rusqlite::Result<()> {
    record_delivery_evidence(conn, agent, flow)?;
    let ids = conn
        .prepare_cached(
            "SELECT id FROM board_item WHERE agent=?1 AND wait_ref=?2 AND wait_since<?3
          AND state='blocked' AND retired_at IS NULL AND wait_resolution IS NULL
          ORDER BY lane_id,position,id",
        )?
        .query_map(params![agent, format!("flow:{flow}"), now], |r| {
            r.get::<_, String>(0)
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    // Managed flows have their own fire, explicit resolution, and end paths.
    if ids.is_empty() || flow_owner(conn, flow)?.is_some() {
        return Ok(());
    }
    let ids = ids.iter().map(String::as_str).collect::<Vec<_>>();
    super::board_owner::finish_selected_flow_waits(conn, agent, flow, &ids, "met", now)
}

pub(crate) fn finish_in_connection(
    conn: &Connection,
    flow: &str,
    outcome: &str,
    note: Option<&str>,
    now: i64,
) -> rusqlite::Result<usize> {
    super::board_owner::finish_flow_wait(conn, flow, outcome, note, now)
}

pub(crate) fn end_in_connection(conn: &Connection, flow: &str, now: i64) -> rusqlite::Result<()> {
    conn.execute("INSERT INTO flow_wait_end(flow_id,ended_at_ms) SELECT ?1,?2 WHERE NOT EXISTS(SELECT 1 FROM flow_wait_end WHERE flow_id=?1)", params![flow,now])?;
    finish_in_connection(conn, flow, "ended_without_resolving", None, now)?;
    Ok(())
}

pub(crate) struct TemplateWait {
    agent: String,
    flow: String,
    item: String,
    lane: String,
}

/// Find late waits as well as first-time endings. An existing end marker is not
/// evidence that every wait currently on the board has been resolved.
fn unresolved_template_waits(conn: &Connection, now: i64) -> rusqlite::Result<Vec<TemplateWait>> {
    // Start with the unresolved waits so SQLite doesn't scan an agent's board
    // items again for every retained ended template.
    let mut query = conn.prepare_cached(
        "SELECT i.agent,t.flow_id,i.id,i.lane_id FROM board_item i
         CROSS JOIN flow_template_instance t ON t.flow_id=substr(i.wait_ref,6) AND t.agent_id=i.agent
         WHERE i.wait_ref GLOB 'flow:*' AND i.state='blocked' AND i.retired_at IS NULL
           AND i.wait_resolution IS NULL
           AND (t.state IN ('ended','expired') OR (t.state='live' AND t.expires_at<=?1))
         ORDER BY t.rowid,i.lane_id,i.position,i.id",
    )?;
    let rows = query.query_map([now], |r| {
        Ok(TemplateWait {
            agent: r.get(0)?,
            flow: r.get(1)?,
            item: r.get(2)?,
            lane: r.get(3)?,
        })
    })?;
    rows.collect()
}

pub(crate) fn plan_template_waits(
    conn: &Connection,
    now: i64,
) -> rusqlite::Result<Vec<TemplateWait>> {
    let mut local = std::collections::HashMap::new();
    let mut ready = Vec::new();
    for wait in unresolved_template_waits(conn, now)? {
        if *local
            .entry(wait.agent.clone())
            .or_insert_with(|| flow_board_owner(conn, &wait.agent, false).is_ok())
            && conn.prepare_cached("SELECT EXISTS(SELECT 1 FROM board_lane WHERE agent=?1 AND id=?2 AND retired_at IS NULL)")?
                .query_row(params![wait.agent, wait.lane], |r| r.get::<_, bool>(0))? {
            ready.push(wait);
        }
    }
    Ok(ready)
}

pub(crate) fn finish_template_waits(
    conn: &Connection,
    waits: &[TemplateWait],
    now: i64,
) -> rusqlite::Result<()> {
    for group in waits.chunk_by(|a, b| a.flow == b.flow && a.agent == b.agent) {
        let TemplateWait { agent, flow, .. } = &group[0];
        if flow_owner(conn, flow)?.as_deref() != Some(agent) {
            continue;
        }
        // The item can have changed since discovery. The board writer checks
        // that it still waits on this flow and has not already been resolved.
        let ids = group
            .iter()
            .map(|wait| wait.item.as_str())
            .collect::<Vec<_>>();
        super::board_owner::finish_selected_flow_waits(
            conn,
            agent,
            flow,
            &ids,
            "ended_without_resolving",
            now,
        )?;
    }
    Ok(())
}

impl AlfonsoCoreStore {
    /// The flows of `flows` that this store can't place: neither a copy that it knows, nor
    /// one that `agent` may wait on.
    pub fn flows_unknown_to_board(
        &self,
        agent: &str,
        flows: Vec<String>,
    ) -> Result<Vec<String>, crate::CoreStoreError> {
        self.with_read(|conn| {
            let mut unknown = Vec::new();
            for flow in flows {
                if flow_owner(conn, &flow)?.is_none() && !has_delivery_evidence(conn, agent, &flow)?
                {
                    unknown.push(flow);
                }
            }
            Ok(unknown)
        })
    }

    /// Automations told that `agent` wrote `flow` and that it can run, so a board item may
    /// wait on it before its first delivery.
    pub fn note_own_flow(&self, agent: &str, flow: &str) -> Result<(), crate::CoreStoreError> {
        self.with_conn(|conn| record_delivery_evidence(conn, agent, flow))
    }

    pub fn commit_flow_wait_resolve_with_authority(
        &self,
        stamp: &crate::flow_install::FlowBoardStamp,
        key: &str,
        digest: &str,
        outcome: &str,
        note: Option<&str>,
        now: i64,
        _authority: crate::flow_install::FlowSinkAuthority<'_>,
    ) -> Result<Value, FlowBoardStoreError> {
        let _announce = crate::bus_outbox::RoomAnnounceScope::system("board");
        self.with_flow_board_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let original: Option<(String, String)> = tx.query_row(
                "SELECT payload_digest,reply_json FROM flow_sink_receipt WHERE request_key=?1",
                [key], |r| Ok((r.get(0)?, r.get(1)?)),
            ).optional()?;
            if let Some((hash, reply)) = original {
                if hash != digest { return Err(flow_board_refuse("sink_input_conflict")); }
                let mut reply: Value = serde_json::from_str(&reply).map_err(json_err)?;
                reply["replayed"] = json!(true);
                return Ok(reply);
            }
            let resolved = finish_in_connection(&tx, &stamp.flow_id, outcome, note, now)?;
            let reply = json!({"resolved":resolved,"replayed":false});
            tx.execute("INSERT INTO flow_sink_receipt(request_key,payload_digest,reply_json,created_at) VALUES(?1,?2,?3,?4)",
                params![key,digest,reply.to_string(),crate::now_ms()])?;
            tx.commit()?;
            Ok(reply)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn seeded_flow_wait_ownership_uses_the_canonical_residence_session() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch("CREATE TABLE flow_template_instance(flow_id TEXT,agent_id TEXT);
            CREATE TABLE flow_instance(flow_id TEXT,agent_id TEXT);
            CREATE TABLE flow_install(flow_id TEXT,author_agent_id TEXT);
            CREATE TABLE agent(agent_id TEXT,terminal_reason TEXT,residence_harness TEXT,residence_address_json TEXT);
            INSERT INTO agent VALUES('owner',NULL,'broca','{}');
            INSERT INTO flow_template_instance VALUES('instance','owner');").unwrap();
        let owner = RoomIdentity::new("broca", "head");
        for address in [
            r#"{"session":"head"}"#,
            r#"{"session":" head "}"#,
            r#"{"session":"\t\u2003head\n"}"#,
        ] {
            conn.execute("UPDATE agent SET residence_address_json=?1", [address])
                .unwrap();
            assert!(validate_ref(&conn, &owner, "instance").unwrap());
            assert!(
                !validate_ref(&conn, &RoomIdentity::new("broca", "other"), "instance").unwrap()
            );
        }
        conn.execute(
            "UPDATE agent SET residence_address_json=?1 WHERE agent_id='owner'",
            [r#"{"session":"head"}"#],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO agent VALUES('other',NULL,'broca',?1)",
            [r#"{"session":"\t\u2003head\n"}"#],
        )
        .unwrap();
        assert!(!validate_ref(&conn, &owner, "instance").unwrap());
        conn.execute(
            "UPDATE agent SET terminal_reason='deleted' WHERE agent_id='other'",
            [],
        )
        .unwrap();
        assert!(validate_ref(&conn, &owner, "instance").unwrap());
        for address in [
            r#"{"session":" "}"#,
            r#"{"lineage":"head"}"#,
            "{}",
            "invalid",
        ] {
            conn.execute(
                "UPDATE agent SET residence_address_json=?1 WHERE agent_id='owner'",
                [address],
            )
            .unwrap();
            assert!(
                !validate_ref(&conn, &owner, "instance").unwrap(),
                "{address}"
            );
        }
    }

    #[test]
    fn unresolved_template_waits_keep_retained_order_and_skip_nonmatching_items() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch("CREATE TABLE flow_template_instance(flow_id TEXT PRIMARY KEY,agent_id TEXT,state TEXT,expires_at INTEGER);
            CREATE TABLE board_item(agent TEXT, wait_ref TEXT, state TEXT, retired_at INTEGER, wait_resolution TEXT,id TEXT,lane_id TEXT,position INTEGER);
            INSERT INTO flow_template_instance VALUES('z-first','owner','ended',10),('a-second','owner','expired',10),('foreign-only','owner','ended',10);
            INSERT INTO board_item VALUES
              ('owner','flow:a-second','blocked',NULL,NULL,'item-a','lane',0),
              ('owner','flow:z-first','blocked',NULL,NULL,'item-z','lane',1),
              ('owner','flow:z-first','blocked',NULL,NULL,'item-z2','lane',2),
              ('foreign','flow:foreign-only','blocked',NULL,NULL,'item-other','lane',0),
              ('owner','flow:foreign-only','blocked',NULL,'ended','item-resolved','lane',3),
              ('owner','flow:foreign-only','blocked',20,NULL,'item-retired','lane',4);").unwrap();
        assert_eq!(
            unresolved_template_waits(&conn, 20)
                .unwrap()
                .into_iter()
                .map(|wait| wait.item)
                .collect::<Vec<_>>(),
            vec!["item-z", "item-z2", "item-a"]
        );
    }
}
