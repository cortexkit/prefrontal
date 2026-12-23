//! Identity-replica fixtures shared by the library, binary and integration tests.

use prefrontal_core_store::AlfonsoCoreStore;

/// Put a test store back to where every new store starts: the identity
/// replica holds no agents or claims, has applied no snapshot, and waits for
/// its first import from Entorhinal.
///
/// Test opens record the replica as synced and active so ordinary tests can
/// seed agents directly; tests of the import and activation path call this
/// first. Residence and runtime rows stay, because they are local to the
/// machine and survive until the import replaces the identities.
pub fn await_first_identity_import(store: &AlfonsoCoreStore) {
    store
        .with_board_write_for_test(|conn| {
            conn.execute_batch(
                "DELETE FROM agent_identity_replica_claim;
                 DELETE FROM agent_identity_replica_agent;
                 UPDATE agent_identity_replica_state
                    SET incarnation=NULL, applied_generation=NULL, observed_generation=NULL
                  WHERE singleton=1;
                 UPDATE agent_identity_cutover SET state='awaiting_import' WHERE singleton=1;",
            )
        })
        .expect("reset the identity replica to before its first import");
}

/// The incarnation the accepting relay reports, in Entorhinal's 16-hex-digit form.
const INCARNATION: &str = "0123456789abcdef";

/// A stand-in for Entorhinal's identity relay that accepts agent creates and
/// label or tag changes. Each accepted write is applied to the local identity
/// replica as the identity sync would apply it, one generation past the
/// replica's current pair, and the reply carries that pair so the caller sees
/// its write committed. Every call is recorded in order, so a test can prove
/// a refused write never reached the relay.
pub struct AcceptingIdentityRelay {
    store: std::sync::Arc<AlfonsoCoreStore>,
    calls: std::sync::Mutex<Vec<(String, serde_json::Value)>>,
}

impl AcceptingIdentityRelay {
    pub fn new(store: std::sync::Arc<AlfonsoCoreStore>) -> Self {
        Self {
            store,
            calls: std::sync::Mutex::default(),
        }
    }

    /// The operations sent so far, oldest first.
    pub fn ops(&self) -> Vec<String> {
        let calls = self.calls.lock().unwrap();
        calls.iter().map(|(op, _)| op.clone()).collect()
    }

    /// Advance the replica one generation and return the new pair. Test
    /// stores open with a placeholder incarnation, so the replica first takes
    /// on this relay's well-formed one, as after a snapshot from it.
    fn next_pair(&self) -> (String, i64) {
        self.store
            .with_board_write_for_test(|conn| {
                let generation = conn.query_row(
                    "SELECT applied_generation FROM agent_identity_replica_state WHERE singleton=1",
                    [],
                    |row| row.get::<_, Option<i64>>(0),
                )?;
                let generation = generation.unwrap_or(0) + 1;
                conn.execute(
                    "UPDATE agent_identity_replica_state
                        SET incarnation=?2, applied_generation=?1, observed_generation=?1
                      WHERE singleton=1",
                    (generation, INCARNATION),
                )?;
                Ok((INCARNATION.to_owned(), generation))
            })
            .expect("advance the identity replica")
    }

    fn create(&self, body: &serde_json::Value) -> serde_json::Value {
        let text = |field: &str| body[field].as_str().map(str::to_owned);
        let (incarnation, generation) = self.next_pair();
        let agent_id = format!("agent_{generation:016x}");
        let name = text("name").unwrap_or_default();
        self.store
            .with_board_write_for_test(|conn| {
                conn.execute(
                    "INSERT INTO agent_identity_replica_agent
                        (agent_id,name,name_version,name_normalization_version,tag,labels_json,role,
                         project_id,workspace_id,request_key,created_at_ms,updated_at_ms,generation,row_json)
                     VALUES (?1,?2,1,1,?3,'[]',?4,?5,?6,?7,1,1,1,'{}')",
                    (
                        &agent_id,
                        &name,
                        text("tag").unwrap_or_default(),
                        text("role"),
                        text("project_id"),
                        text("workspace_id"),
                        text("request_key"),
                    ),
                )
            })
            .expect("apply the accepted create to the identity replica");
        serde_json::json!({
            "agent": {
                "agent_id": agent_id, "name": name, "name_version": 1,
                "tag": body["tag"], "labels": [], "role": body["role"],
                "project_id": body["project_id"], "workspace_id": body["workspace_id"],
                "created_at": 1, "agent_generation": 1,
            },
            "incarnation": incarnation,
            "generation": generation,
        })
    }

    /// Apply a label or tag change, whichever the body carries.
    fn edit(&self, body: &serde_json::Value) -> serde_json::Value {
        let agent_id = body["agent_id"].as_str().expect("an edit names its agent");
        let (incarnation, generation) = self.next_pair();
        let agent = self
            .store
            .with_board_write_for_test(|conn| {
                conn.execute(
                    "UPDATE agent_identity_replica_agent
                        SET labels_json=coalesce(?2, labels_json), tag=coalesce(?3, tag),
                            generation=generation+1
                      WHERE agent_id=?1",
                    (
                        agent_id,
                        body.get("labels").map(|labels| labels.to_string()),
                        body["tag"].as_str(),
                    ),
                )?;
                conn.query_row(
                    "SELECT name,name_version,tag,role,project_id,workspace_id,created_at_ms,generation,
                            labels_json
                       FROM agent_identity_replica_agent WHERE agent_id=?1",
                    [agent_id],
                    |row| {
                        Ok(serde_json::json!({
                            "agent_id": agent_id,
                            "name": row.get::<_, String>(0)?,
                            "name_version": row.get::<_, i64>(1)?,
                            "tag": row.get::<_, String>(2)?,
                            "labels": serde_json::from_str::<serde_json::Value>(
                                &row.get::<_, String>(8)?,
                            )
                            .unwrap_or_default(),
                            "role": row.get::<_, String>(3)?,
                            "project_id": row.get::<_, Option<String>>(4)?,
                            "workspace_id": row.get::<_, Option<String>>(5)?,
                            "created_at": row.get::<_, i64>(6)?,
                            "agent_generation": row.get::<_, i64>(7)?,
                        }))
                    },
                )
            })
            .expect("apply the accepted edit to the identity replica");
        serde_json::json!({"agent": agent, "incarnation": incarnation, "generation": generation})
    }
}

#[subc_client_rs::async_trait]
impl crate::agent_identity_relay::IdentityRelay for AcceptingIdentityRelay {
    async fn call(
        &self,
        op: &str,
        body: serde_json::Value,
    ) -> Result<serde_json::Value, crate::agent_identity_relay::RelayFailure> {
        self.calls
            .lock()
            .unwrap()
            .push((op.to_owned(), body.clone()));
        Ok(match op {
            "agent.create" => self.create(&body),
            "agent.set_labels" | "agent.update_tag" => self.edit(&body),
            // A head create checks that no other machine holds its session.
            "agent.where" => serde_json::json!({
                "known": true, "status": "unclaimed", "epoch": 0, "holder": null, "stale": false,
            }),
            other => panic!("the accepting identity relay does not serve {other}"),
        })
    }
}
