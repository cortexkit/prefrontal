use rusqlite::{params, Connection, OptionalExtension};
use serde::{de::DeserializeOwned, Serialize};
use serde_json::{Map, Value};

use super::{
    content::Candidates, decode, encode, error, journal, state, transaction, BoundHead,
    PreparedPlan,
};
use crate::{runner_head::RunnerHeadBinding, AlfonsoCoreStore, CoreStoreError, StoreRefusal};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FirstSend {
    pub awaited_identity: Option<String>,
    pub send_id: Option<String>,
    pub plan_key: Option<String>,
}

impl FirstSend {
    pub fn is_awaiting(&self, binding: &RunnerHeadBinding) -> bool {
        self.awaited_identity.as_deref() == Some(binding.plan_identity.as_str())
    }
}

/// Saves every send request field while storing the full plan by content key.
#[derive(Debug)]
pub struct PreparedFirstSend {
    send_id: String,
    fields_json: String,
    plan: PreparedPlan,
}

impl PreparedFirstSend {
    pub fn new(identity: &str, request: &Value) -> Result<Self, CoreStoreError> {
        let mut fields = request
            .as_object()
            .ok_or_else(|| error("runner-head first send must be an object"))?
            .clone();
        let send_id = fields
            .get("send_id")
            .and_then(Value::as_str)
            .ok_or_else(|| error("runner-head first send needs a send id"))?
            .to_owned();
        let plan = fields
            .remove("plan")
            .ok_or_else(|| error("runner-head first send needs a plan"))?;
        Ok(Self {
            send_id,
            fields_json: encode(&fields).map_err(error)?,
            plan: PreparedPlan::new(identity, &plan)?,
        })
    }
    pub fn send_id(&self) -> &str {
        &self.send_id
    }
    pub fn plan(&self) -> &PreparedPlan {
        &self.plan
    }

    pub fn with_route_projection(mut self, routes: Option<super::RouteProjection>) -> Self {
        self.plan = self.plan.with_route_projection(routes);
        self
    }

    pub fn with_absences(
        mut self,
        absences: Option<std::collections::BTreeMap<String, super::ProviderAbsence>>,
    ) -> Self {
        self.plan = self.plan.with_absences(absences);
        self
    }
}

fn read(conn: &Connection, agent: &str) -> rusqlite::Result<Option<FirstSend>> {
    conn.query_row(
        "SELECT awaited_identity,send_id,plan_key FROM runner_head_first_send WHERE agent_id=?1",
        [agent],
        |r| {
            Ok(FirstSend {
                awaited_identity: r.get(0)?,
                send_id: r.get(1)?,
                plan_key: r.get(2)?,
            })
        },
    )
    .optional()
}

pub(super) fn put_request(
    conn: &Connection,
    agent: &str,
    request: &PreparedFirstSend,
) -> rusqlite::Result<()> {
    request.plan.insert(conn)?;
    conn.execute("INSERT INTO runner_head_first_send (agent_id,send_id,request_json,plan_key) VALUES (?1,?2,?3,?4)
        ON CONFLICT(agent_id) DO UPDATE SET send_id=excluded.send_id,request_json=excluded.request_json,plan_key=excluded.plan_key",
        params![agent,request.send_id,request.fields_json,request.plan.key()])?;
    Ok(())
}

pub(super) fn put_awaited(conn: &Connection, agent: &str, identity: &str) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT INTO runner_head_first_send (agent_id,awaited_identity) VALUES (?1,?2)
        ON CONFLICT(agent_id) DO UPDATE SET awaited_identity=excluded.awaited_identity
        WHERE awaited_identity IS NOT excluded.awaited_identity",
        params![agent, identity],
    )?;
    Ok(())
}

fn broca_awaiting(
    conn: &Connection,
    binding: &RunnerHeadBinding,
    send_id: &str,
    not_adopted: bool,
) -> rusqlite::Result<Option<FirstSend>> {
    let agent = &binding.agent_id;
    if !BoundHead::read(conn, agent)?.is_some_and(|b| {
        b.matches_plan(binding) && b.harness == "broca" && (!not_adopted || !b.adopted)
    }) {
        return Ok(None);
    }
    Ok(read(conn, agent)?
        .filter(|first| first.is_awaiting(binding) && first.send_id.as_deref() == Some(send_id)))
}

impl AlfonsoCoreStore {
    /// Replace a never-admitted Broca start only if no first send is reserved,
    /// checking in the same transaction that writes the binding and plan.
    pub fn replace_typed_broca_head_start<T: Serialize>(
        &self,
        previous: &RunnerHeadBinding,
        next: &RunnerHeadBinding,
        residence: &crate::agent_registry::AgentResidence,
        app_server: &T,
        now_ms: i64,
        guard: Option<&crate::catalog_plan::Guard>,
        routes: Option<super::RouteProjection>,
        absences: Option<std::collections::BTreeMap<String, super::ProviderAbsence>>,
    ) -> Result<bool, CoreStoreError> {
        let agent = &previous.agent_id;
        if !previous.is_pending_broca_start()
            || previous.agent_id != next.agent_id
            || previous.harness != next.harness
            || previous.runner_module != next.runner_module
            || previous.native_session != next.native_session
        {
            return Ok(false);
        }
        let plan = PreparedPlan::new(&next.plan_identity, &next.plan)?
            .with_route_projection(routes)
            .with_absences(absences);
        let app_server = encode(app_server).map_err(error)?;
        let model = encode(&next.model).map_err(error)?;
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction_with_behavior(conn, rusqlite::TransactionBehavior::Immediate)?;
            let projection = self.read_catalog_projection();
            if let Some(guard) = guard {
                if !self.check_catalog_plan(&tx, agent, guard, *projection)? { return Ok(false); }
            }
            if read(&tx, agent)?.is_some_and(|first| first.send_id.is_some()) {
                return Ok(false);
            }
            let changed = tx.execute(
                "UPDATE runner_head_binding SET project_root=?2,model_json=?3,plan_json=?4,
                     plan_identity=?5,updated_at_ms=?6 WHERE agent_id=?1 AND plan_identity=?7
                 AND runner_module='broca' AND harness='broca' AND native_session=?8
                 AND host_started_at_ms IS NULL AND adopted_at_ms IS NULL AND refresh_generation=0
                 AND EXISTS(SELECT 1 FROM agent WHERE agent_id=?1 AND terminal_reason IS NULL
                     AND residence_harness='broca' AND residence_state='live'
                     AND residence_machine_id=?9 AND residence_epoch=?10 AND residence_address_json=?11)",
                params![agent, next.project_root, model, plan.full_json(), plan.identity(), now_ms,
                    previous.plan_identity, previous.native_session, residence.machine_id,
                    residence.epoch, residence.address_json],
            )?;
            if changed != 1 {
                return Ok(false);
            }
            if next.project_root != previous.project_root {
                let mut destination = residence.clone();
                destination.epoch += 1;
                destination.address_json = encode(&serde_json::json!({
                    "session": next.native_session, "project_root": next.project_root,
                }))?;
                if self.set_runner_head_residence_tx(
                    &tx, agent, Some(residence), &destination, now_ms, false, true,
                )?.is_err() {
                    return Ok(false);
                }
            }
            let mut candidates = Candidates::default();
            candidates.plan(journal::plan_key(&tx, agent, 0)?);
            journal::replace_zero(&tx, agent, &plan)?;
            put_awaited(&tx, agent, plan.identity())?;
            put_app_server(&tx, agent, &app_server)?;
            candidates.collect(&tx)?;
            if let Some(guard) = guard {
                crate::catalog_plan::apply(&tx, agent, 0, 0, guard, now_ms)?;
            }
            tx.commit_at(now_ms)?;
            Ok(true)
        }).map_err(error)
    }

    pub fn typed_runner_head_first_send(
        &self,
        binding: &RunnerHeadBinding,
    ) -> Result<Option<FirstSend>, CoreStoreError> {
        self.with_read(|conn| {
            let Some(current) = BoundHead::read(conn, &binding.agent_id)?
                .filter(|current| current.same_incarnation(binding))
            else {
                return Ok(None);
            };
            Ok(read(conn, &binding.agent_id)?.map(|mut first| {
                if first.awaited_identity.as_ref() != Some(&current.plan_identity) {
                    first.awaited_identity = None;
                }
                first
            }))
        })
        .map_err(error)
    }

    pub fn replay_typed_runner_head_first_send(
        &self,
        binding: &RunnerHeadBinding,
        send_id: &str,
    ) -> Result<Option<Value>, CoreStoreError> {
        self.with_read(|conn| {
            let agent=&binding.agent_id;
            if !BoundHead::read(conn,agent)?.is_some_and(|b|b.same_incarnation(binding)) { return Ok(None); }
            let parts: Option<(Map<String,Value>,String)>=conn.query_row(
                "SELECT request_json,plan_key FROM runner_head_first_send WHERE agent_id=?1 AND send_id=?2",
                params![agent,send_id], |r|Ok((super::json(r,0)?,r.get(1)?)),
            ).optional()?;
            let Some((mut fields,key))=parts else { return Ok(None); };
            let plan=self.expand_runner_head_plan_conn(conn,&key)?.ok_or(rusqlite::Error::QueryReturnedNoRows)?;
            fields.insert("plan".to_owned(),plan);
            Ok(Some(Value::Object(fields)))
        }).map_err(error)
    }

    pub fn await_typed_runner_head_first_send(
        &self,
        binding: &RunnerHeadBinding,
        now_ms: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|conn| {
            let tx=transaction(conn)?;
            let agent=&binding.agent_id;
            let Some(head)=BoundHead::read(&tx,agent)?.filter(|b|b.matches_plan(binding)&&b.harness=="broca") else {return Ok(false);};
            if state::read(&tx,agent)?.is_none() { return Ok(false); }
            if !head.adopted {
                put_awaited(&tx,agent,&binding.plan_identity)?;
                tx.execute("UPDATE runner_head_binding SET updated_at_ms=?2 WHERE agent_id=?1",params![agent,now_ms])?;
            }
            if head.probe && head.runner_module=="broca" {
                tx.execute("INSERT OR IGNORE INTO runner_head_probe_broca_session(native_session,agent_id) VALUES (?1,?2)",
                    params![head.native_session,agent])?;
            }
            tx.commit()?;
            Ok(!head.adopted)
        }).map_err(error)
    }

    pub fn runner_head_has_unfinished_hire(
        &self,
        agent: &str,
        head_project: Option<&str>,
    ) -> Result<bool, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM hire_requests h WHERE agent_id=?1 AND state!='started'
                      AND NOT EXISTS (SELECT 1 FROM catalog_hire_deferred_start d WHERE d.request_key=h.request_key AND d.state='failed')
                   UNION ALL
                    SELECT 1 FROM catalog_hire_deferred_start WHERE agent_id=?1 AND state='waiting'
                    UNION ALL SELECT 1 FROM hire_requests h WHERE claim_key='head:' || ?2
                      AND claim_released_at_ms IS NULL AND state NOT IN ('started','refused','abandoned')
                      AND NOT EXISTS (SELECT 1 FROM catalog_hire_deferred_start d WHERE d.request_key=h.request_key AND d.state='failed')
                      AND (agent_id IS NULL OR agent_id=?1))",
                params![agent, head_project],
                |row| row.get(0),
            )
        })
    }

    /// A standalone start can use a hire's folder after the hire has settled.
    pub fn runner_head_hire_start_folder(
        &self,
        agent: &str,
        request_key: Option<&str>,
    ) -> Result<Option<String>, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                 "SELECT bound_folder FROM hire_requests h WHERE agent_id=?1 AND bound_folder IS NOT NULL
                   AND ((?2 IS NULL AND (state='started' OR EXISTS (
                         SELECT 1 FROM catalog_hire_deferred_start d WHERE d.request_key=h.request_key AND d.state='failed')))
                    OR (request_key=?2 AND (state IN ('pending','failed') OR EXISTS (
                        SELECT 1 FROM catalog_hire_deferred_start d WHERE d.request_key=?2 AND d.state='waiting'))))",
                params![agent, request_key],
                |row| row.get(0),
            )
            .optional()
        })
    }

    pub fn record_typed_runner_head_first_send(
        &self,
        binding: &RunnerHeadBinding,
        request: &PreparedFirstSend,
    ) -> Result<bool, CoreStoreError> {
        if request.plan.identity() != binding.plan_identity {
            return Ok(false);
        }
        self.with_conn(|conn| {
            let tx = transaction(conn)?;
            let agent = &binding.agent_id;
            if !BoundHead::read(&tx, agent)?.is_some_and(|b| b.matches_plan(binding))
                || state::read(&tx, agent)?.is_none()
                || read(&tx, agent)?.is_some_and(|first| first.send_id.is_some())
            {
                return Ok(false);
            }
            // Check and write on the same connection so an unfinished hire cannot
            // lose its first send between admission and the durable send record.
            if tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM hire_requests WHERE agent_id=?1 AND state!='started'
                   AND ?2!='hire-note:' || request_key)",
                params![agent, request.send_id],
                |row| row.get::<_, bool>(0),
            )? {
                return Err(StoreRefusal::HireUnfinished.error());
            }
            put_request(&tx, agent, request)?;
            tx.commit()?;
            Ok(true)
        })
    }

    pub fn replace_typed_runner_head_first_send<T: Serialize>(
        &self,
        binding: &RunnerHeadBinding,
        replacement: &PreparedFirstSend,
        app_server: &T,
        now_ms: i64,
    ) -> Result<bool, CoreStoreError> {
        if replacement.plan.identity() == binding.plan_identity {
            return Ok(false);
        }
        let json = encode(app_server).map_err(error)?;
        self.with_conn(|conn| {
            let tx=transaction(conn)?;
            let agent=&binding.agent_id;
            let Some(first)=broca_awaiting(&tx,binding,&replacement.send_id,true)? else {return Ok(false);};
            // The binding write must win before publishing any replacement content.
            let changed=tx.execute("UPDATE runner_head_binding SET plan_json=?2,plan_identity=?3,updated_at_ms=?4
                WHERE agent_id=?1 AND NOT EXISTS(SELECT 1 FROM agent a WHERE a.agent_id=?1 AND a.terminal_reason IS NOT NULL)",
                params![agent,replacement.plan.full_json(),replacement.plan.identity(),now_ms])?;
            if changed!=1 { return Ok(false); }
            let mut candidates=Candidates::default();
            candidates.plan(first.plan_key);
            candidates.plan(journal::plan_key(&tx,agent,0)?);
            journal::replace_zero(&tx,agent,&replacement.plan)?;
            put_request(&tx,agent,replacement)?;
            put_awaited(&tx,agent,replacement.plan.identity())?;
            put_app_server(&tx,agent,&json)?;
            candidates.collect(&tx)?;
            tx.commit()?;
            Ok(true)
        }).map_err(error)
    }

    pub fn clear_typed_runner_head_first_send(
        &self,
        binding: &RunnerHeadBinding,
        send_id: &str,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|conn| {
            let tx=transaction(conn)?;
            let agent=&binding.agent_id;
            let Some(first)=broca_awaiting(&tx,binding,send_id,true)? else {return Ok(false);};
            tx.execute("UPDATE runner_head_first_send SET send_id=NULL,request_json=NULL,plan_key=NULL WHERE agent_id=?1",[agent])?;
            let mut candidates=Candidates::default();
            candidates.plan(first.plan_key);
            candidates.collect(&tx)?;
            tx.commit()?;
            Ok(true)
        }).map_err(error)
    }

    pub fn accept_typed_runner_head_first_send(
        &self,
        binding: &RunnerHeadBinding,
        send_id: &str,
        now_ms: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|conn| {
            let tx=transaction(conn)?;
            let agent=&binding.agent_id;
            if broca_awaiting(&tx,binding,send_id,false)?.is_none() { return Ok(false); }
            tx.execute("UPDATE runner_head_binding SET host_started_at_ms=?2,adopted_at_ms=?2,updated_at_ms=?2 WHERE agent_id=?1",params![agent,now_ms])?;
            tx.execute("UPDATE runner_head_first_send SET awaited_identity=NULL WHERE agent_id=?1",[agent])?;
            crate::attribution::record_head(&tx, agent, now_ms)?;
            tx.commit()?;
            Ok(true)
        }).map_err(error)
    }

    pub fn typed_runner_head_app_server<T: DeserializeOwned>(
        &self,
        binding: &RunnerHeadBinding,
    ) -> Result<Option<T>, CoreStoreError> {
        let entry = self
            .with_read(|conn| app_server_for(conn, binding))
            .map_err(error)?;
        entry
            .flatten()
            .map(|json| decode(0, &json).map_err(error))
            .transpose()
    }

    pub fn record_typed_runner_head_app_server<T: Serialize + DeserializeOwned + PartialEq>(
        &self,
        binding: &RunnerHeadBinding,
        next: &T,
        now_ms: i64,
    ) -> Result<bool, CoreStoreError> {
        let Some(prior) = self
            .with_read(|conn| app_server_for(conn, binding))
            .map_err(error)?
        else {
            return Ok(false);
        };
        if let Some(prior) = &prior {
            if &decode::<T>(0, prior).map_err(error)? == next {
                return Ok(false);
            }
        }
        let next = encode(next).map_err(error)?;
        self.with_conn(|conn| {
            let tx = transaction(conn)?;
            if app_server_for(&tx, binding)?.as_ref() != Some(&prior) {
                return Ok(false);
            }
            put_app_server(&tx, &binding.agent_id, &next)?;
            tx.execute(
                "UPDATE runner_head_binding SET updated_at_ms=?2 WHERE agent_id=?1",
                params![binding.agent_id, now_ms],
            )?;
            tx.commit()?;
            Ok(true)
        })
        .map_err(error)
    }
}

// Outer absence is a stale or uninitialized binding; inner absence is a missing app-server row.
fn app_server_for(
    conn: &Connection,
    binding: &RunnerHeadBinding,
) -> rusqlite::Result<Option<Option<String>>> {
    conn.query_row("SELECT a.state_json FROM runner_head_binding b JOIN runner_head_state s USING(agent_id)
        LEFT JOIN runner_head_app_server a USING(agent_id) WHERE b.agent_id=?1 AND b.runner_module=?2
        AND b.harness=?3 AND b.native_session=?4 AND b.plan_identity=?5",
        params![binding.agent_id,binding.runner_module,binding.harness,binding.native_session,binding.plan_identity],|r|r.get(0)).optional()
}

pub(super) fn put_app_server(conn: &Connection, agent: &str, json: &str) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT INTO runner_head_app_server VALUES (?1,?2) ON CONFLICT(agent_id) DO UPDATE
        SET state_json=excluded.state_json WHERE state_json IS NOT excluded.state_json",
        params![agent, json],
    )?;
    Ok(())
}
