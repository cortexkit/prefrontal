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
    pub final_unknown_send_id: Option<String>,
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
        "SELECT awaited_identity,send_id,plan_key,
                COALESCE(json_extract(request_json,'$._final_outcome_unknown'),0)
         FROM runner_head_first_send WHERE agent_id=?1",
        [agent],
        |r| {
            let send: Option<String> = r.get(1)?;
            let final_unknown: bool = r.get(3)?;
            Ok(FirstSend {
                awaited_identity: r.get(0)?,
                send_id: if final_unknown { None } else { send.clone() },
                final_unknown_send_id: if final_unknown { send } else { None },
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
    send_id: Option<&str>,
    not_adopted: bool,
) -> rusqlite::Result<Option<FirstSend>> {
    let agent = &binding.agent_id;
    if !BoundHead::read(conn, agent)?.is_some_and(|b| {
        b.matches_plan(binding)
            && b.harness == "broca"
            && (!not_adopted || !b.adopted)
            && (send_id.is_some() || (!b.terminal && b.runner_module == "broca"))
    }) {
        return Ok(None);
    }
    Ok(read(conn, agent)?
        .filter(|first| first.is_awaiting(binding) && first.send_id.as_deref() == send_id))
}

const UNFINISHED_HIRE_SQL: &str = "SELECT EXISTS(SELECT 1 FROM hire_requests h WHERE agent_id=?1 AND state!='started'
    AND NOT EXISTS (SELECT 1 FROM catalog_hire_deferred_start d WHERE d.request_key=h.request_key AND d.state='failed')
    UNION ALL SELECT 1 FROM catalog_hire_deferred_start WHERE agent_id=?1 AND state='waiting'
    UNION ALL SELECT 1 FROM hire_requests h WHERE claim_key='head:' || ?2
      AND claim_released_at_ms IS NULL AND state NOT IN ('refused','abandoned') AND state!='started'
      AND NOT EXISTS (SELECT 1 FROM catalog_hire_deferred_start d WHERE d.request_key=h.request_key AND d.state='failed')
      AND (agent_id IS NULL OR agent_id=?1))";

const AWAITING_IMPORTS_SQL: &str = concat!(
    "SELECT f.agent_id, CASE WHEN a.role='workspace_head' THEN a.project_id END
       FROM runner_head_first_send f
       CROSS JOIN runner_head_binding b ON b.agent_id=f.agent_id
       CROSS JOIN import_run_row r ON r.agent_id=f.agent_id
       CROSS JOIN agent a ON a.agent_id=f.agent_id
      WHERE f.send_id IS NULL AND f.awaited_identity IS NOT NULL
        AND f.awaited_identity IS NOT f.import_rejected_identity
        AND ((?1 AND f.awaited_identity IS NOT f.import_compaction_wait_identity)
          OR (?2 AND f.awaited_identity IS f.import_compaction_wait_identity))
        AND f.awaited_identity=b.plan_identity AND b.adopted_at_ms IS NULL
        AND b.runner_module='broca' AND b.harness='broca'
        AND r.state='done' AND r.recorded_plan_identity IS NOT NULL
        AND b.harness=json_extract(r.binding_json,'$.harness')
        AND b.native_session=json_extract(r.binding_json,'$.native_session')
        AND a.terminal_reason IS NULL AND a.residence_state='live' AND a.residence_harness='broca'
        AND a.role IN ",
    crate::agent_registry::fonso_roles_sql!(),
);

#[derive(Clone, Copy)]
pub enum ImportAdoptionFilter {
    All,
    Backstop,
    CompactionWait,
}

#[cfg(test)]
#[test]
fn imported_chat_adoption_looks_up_candidates_without_full_table_scans() {
    let scratch = crate::ScratchDir::new("imported-chat-adoption-query");
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "imported-chat-adoption-query",
        scratch.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    store
        .with_read(|conn| {
            let explain =
                |sql: &str, values: &[&dyn rusqlite::ToSql]| -> rusqlite::Result<Vec<String>> {
                    conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?
                        .query_map(values, |row| row.get::<_, String>(3))?
                        .collect()
                };
            let candidates = explain(AWAITING_IMPORTS_SQL, &[&true, &true])?;
            assert!(
                candidates
                    .iter()
                    .any(|line| line.contains("runner_head_unreserved_first_send")),
                "{candidates:?}"
            );
            assert!(
                candidates.iter().all(|line| !line.starts_with("SCAN")
                    || line.contains("runner_head_unreserved_first_send")),
                "{candidates:?}"
            );
            let hire = explain(UNFINISHED_HIRE_SQL, &[&"agent", &"project"])?;
            assert!(
                hire.iter()
                    .all(|line| !line.starts_with("SCAN") || line == "SCAN CONSTANT ROW"),
                "{hire:?}"
            );
            Ok(())
        })
        .unwrap();
}

fn finish_first_send(conn: &Connection, agent: &str, now_ms: i64) -> rusqlite::Result<()> {
    conn.execute("UPDATE runner_head_binding SET host_started_at_ms=?2,adopted_at_ms=?2,updated_at_ms=?2 WHERE agent_id=?1",params![agent,now_ms])?;
    conn.execute(
        "UPDATE runner_head_first_send SET awaited_identity=NULL WHERE agent_id=?1",
        [agent],
    )?;
    crate::attribution::record_head(conn, agent, now_ms)?;
    Ok(())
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
        if !previous.is_pending_broca_start() {
            return Ok(false);
        }
        self.replace_unadmitted_broca_plan(
            previous, next, residence, app_server, now_ms, guard, routes, absences, false,
        )
    }

    pub fn replace_typed_broca_import_plan<T: Serialize>(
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
        self.replace_unadmitted_broca_plan(
            previous, next, residence, app_server, now_ms, guard, routes, absences, true,
        )
    }

    fn replace_unadmitted_broca_plan<T: Serialize>(
        &self,
        previous: &RunnerHeadBinding,
        next: &RunnerHeadBinding,
        residence: &crate::agent_registry::AgentResidence,
        app_server: &T,
        now_ms: i64,
        guard: Option<&crate::catalog_plan::Guard>,
        routes: Option<super::RouteProjection>,
        absences: Option<std::collections::BTreeMap<String, super::ProviderAbsence>>,
        require_wait: bool,
    ) -> Result<bool, CoreStoreError> {
        let agent = &previous.agent_id;
        if previous.agent_id != next.agent_id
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
            if require_wait {
                if broca_awaiting(&tx, previous, None, true)?.is_none() {
                    return Ok(false);
                }
            } else if read(&tx, agent)?.is_some_and(|first| first.send_id.is_some()) {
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
                "SELECT request_json,plan_key FROM runner_head_first_send WHERE agent_id=?1 AND send_id=?2
                    AND json_extract(request_json,'$._final_outcome_unknown') IS NOT 1",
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
            conn.query_row(UNFINISHED_HIRE_SQL, params![agent, head_project], |row| {
                row.get(0)
            })
        })
    }

    pub fn imported_chats_awaiting_adoption(
        &self,
        filter: ImportAdoptionFilter,
    ) -> Result<Vec<String>, CoreStoreError> {
        self.with_read(|conn| {
            let mut query = conn.prepare_cached(AWAITING_IMPORTS_SQL)?;
            let candidates = query.query_map(
                params![
                    !matches!(filter, ImportAdoptionFilter::CompactionWait),
                    !matches!(filter, ImportAdoptionFilter::Backstop),
                ],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?)),
            )?;
            let mut unfinished = conn.prepare_cached(UNFINISHED_HIRE_SQL)?;
            let mut agents = Vec::new();
            for candidate in candidates {
                let (agent, project) = candidate?;
                if !unfinished.query_row(params![agent, project], |row| row.get::<_, bool>(0))? {
                    agents.push(agent);
                }
            }
            Ok(agents)
        })
    }

    pub fn imported_chat_can_adopt(
        &self,
        binding: &RunnerHeadBinding,
    ) -> Result<bool, CoreStoreError> {
        self.with_read(|conn| {
            if broca_awaiting(conn, binding, None, true)?.is_none() {
                return Ok(false);
            }
            conn.query_row(
                "SELECT awaited_identity IS NOT import_rejected_identity
                 FROM runner_head_first_send WHERE agent_id=?1",
                [&binding.agent_id],
                |row| row.get(0),
            )
        })
    }

    /// What Install sent in `move_list.model`, before any live plan was composed.
    pub fn imported_chat_sealed_model(
        &self,
        binding: &RunnerHeadBinding,
    ) -> Result<Option<Value>, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT json_extract(binding_json,'$.model') FROM import_run_row
                 WHERE agent_id=?1 AND recorded_plan_identity IS NOT NULL
                   AND json_extract(binding_json,'$.harness')=?2
                   AND json_extract(binding_json,'$.native_session')=?3",
                params![binding.agent_id, binding.harness, binding.native_session],
                |row| super::optional_json(row, 0),
            )
            .optional()
            .map(Option::flatten)
        })
    }

    /// Suppress another adopt of the same rejected plan, without reserving or
    /// clearing the wait for the owner to send a message.
    pub fn refuse_imported_chat_adopt(
        &self,
        binding: &RunnerHeadBinding,
    ) -> Result<bool, CoreStoreError> {
        self.mark_imported_chat_adopt_wait(
            binding,
            "UPDATE runner_head_first_send SET import_rejected_identity=?2 WHERE agent_id=?1
             AND import_rejected_identity IS NOT ?2",
        )
    }

    pub fn defer_imported_chat_compaction(
        &self,
        binding: &RunnerHeadBinding,
    ) -> Result<bool, CoreStoreError> {
        self.mark_imported_chat_adopt_wait(
            binding,
            "UPDATE runner_head_first_send SET import_compaction_wait_identity=?2 WHERE agent_id=?1
             AND import_compaction_wait_identity IS NOT ?2",
        )
    }

    fn mark_imported_chat_adopt_wait(
        &self,
        binding: &RunnerHeadBinding,
        statement: &str,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = transaction(conn)?;
            if broca_awaiting(&tx, binding, None, true)?.is_none() {
                return Ok(false);
            }
            let changed =
                tx.execute(statement, params![binding.agent_id, binding.plan_identity])?;
            tx.commit()?;
            Ok(changed != 0)
        })
    }

    pub fn accept_imported_chat_adopt(
        &self,
        binding: &RunnerHeadBinding,
        now_ms: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = transaction(conn)?;
            if broca_awaiting(&tx, binding, None, true)?.is_none() {
                return Ok(false);
            }
            finish_first_send(&tx, &binding.agent_id, now_ms)?;
            tx.commit()?;
            Ok(true)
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
            let Some(first)=broca_awaiting(&tx,binding,Some(&replacement.send_id),true)? else {return Ok(false);};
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
            let Some(first)=broca_awaiting(&tx,binding,Some(send_id),true)? else {return Ok(false);};
            tx.execute("UPDATE runner_head_first_send SET send_id=NULL,request_json=NULL,plan_key=NULL WHERE agent_id=?1",[agent])?;
            let mut candidates=Candidates::default();
            candidates.plan(first.plan_key);
            candidates.collect(&tx)?;
            tx.commit()?;
            Ok(true)
        }).map_err(error)
    }

    /// Discard the request body without marking the creating plan applied. The send id
    /// names the final answer so a repeated hire or first-send recovery can't send it again.
    pub fn end_unknown_runner_head_first_send(
        &self,
        binding: &RunnerHeadBinding,
        send_id: &str,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = transaction(conn)?;
            let agent = &binding.agent_id;
            if !BoundHead::read(&tx, agent)?.is_some_and(|head| head.matches_plan(binding))
                || !read(&tx, agent)?.is_some_and(|first| first.send_id.as_deref() == Some(send_id))
            {
                return Ok(false);
            }
            let changed = tx.execute(
                "UPDATE runner_head_first_send SET request_json='{\"_final_outcome_unknown\":true}' WHERE agent_id=?1",
                [agent],
            )?;
            tx.commit()?;
            Ok(changed != 0)
        }).map_err(error)
    }

    /// Renew the hire note after its send ended without delivery. Keep its saved
    /// words and plan, including when core stops before the next retry.
    pub fn renew_undelivered_hire_note(
        &self,
        binding: &RunnerHeadBinding,
        request_key: &str,
        expired: &str,
        next: &str,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = transaction(conn)?;
            let agent = &binding.agent_id;
            if !BoundHead::read(&tx, agent)?.is_some_and(|head| head.matches_plan(binding)) {
                return Ok(false);
            }
            let changed = tx.execute(
                "UPDATE runner_head_first_send SET send_id=?3,request_json=json_set(request_json,'$.send_id',?3)
                 WHERE agent_id=?1 AND send_id=?2 AND request_json IS NOT NULL
                    AND EXISTS(SELECT 1 FROM hire_requests WHERE agent_id=?1 AND request_key=?4 AND state!='started')",
                params![agent, expired, next, request_key],
            )?;
            tx.commit()?;
            Ok(changed != 0)
        }).map_err(error)
    }

    pub fn accept_typed_runner_head_first_send(
        &self,
        binding: &RunnerHeadBinding,
        send_id: &str,
        now_ms: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = transaction(conn)?;
            let agent = &binding.agent_id;
            if broca_awaiting(&tx, binding, Some(send_id), false)?.is_none() {
                return Ok(false);
            }
            finish_first_send(&tx, agent, now_ms)?;
            tx.commit()?;
            Ok(true)
        })
        .map_err(error)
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
