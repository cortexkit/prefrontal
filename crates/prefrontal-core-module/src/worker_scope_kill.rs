//! Cancellation stops commands as well as the runner. The terminal transaction
//! records an effect so a lost AFT reply or a core restart cannot lose the stop.

use super::*;
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use serde::{Deserialize, Serialize};
use subc_client_rs::{CallOptions, ConsumerOptions, SubcConsumer};
use subc_protocol::{BindIdentity, RouteTarget};

const OP: &str = "bash.kill_scope";
pub(super) const EFFECT: &str = "kill_worker_scope";
const NOTICE_FAMILY: &str = "worker_scope_stop";
const OWNER: &str = prefrontal_core::MODULE_ID;
const NOTICE_AFTER_MS: i64 = 10 * 60_000;
const TIMEOUT: Duration = Duration::from_secs(45);

#[async_trait::async_trait]
pub(super) trait KillScopePort: Send + Sync {
    async fn catalog(&self) -> Result<Vec<Value>, String>;
    async fn call(&self, provider: &str, request: Value) -> Result<Value, String>;
}

struct SubcKillScopePort {
    connection_file: PathBuf,
    catalog_consumer: crate::catalog_follower::CatalogSlot,
}

#[async_trait::async_trait]
impl KillScopePort for SubcKillScopePort {
    async fn catalog(&self) -> Result<Vec<Value>, String> {
        read_daemon_catalog_modules_for(&self.connection_file, &self.catalog_consumer, "", OP)
            .await
            .map_err(|error| error.message)
    }

    async fn call(&self, provider: &str, request: Value) -> Result<Value, String> {
        let consumer = SubcConsumer::connect(&self.connection_file, ConsumerOptions::default())
            .await
            .map_err(|e| e.to_string())?;
        let bytes = prefrontal_base::route_open::call(
            &consumer,
            RouteTarget::ManagementSurface {
                module_id: provider.into(),
            },
            BindIdentity::new(OWNER, "worker-cancel"),
            serde_json::to_vec(&request).map_err(|e| e.to_string())?,
            CallOptions {
                timeout: TIMEOUT,
                ..CallOptions::default()
            },
        )
        .await
        .map_err(|e| e.to_string())?;
        serde_json::from_slice(&bytes).map_err(|e| e.to_string())
    }
}

#[derive(Clone)]
pub(super) struct ScopeKills {
    port: Arc<dyn KillScopePort>,
    locks: Arc<Mutex<HashMap<String, std::sync::Weak<AsyncMutex<()>>>>>,
}

impl ScopeKills {
    pub(super) fn new(
        connection_file: PathBuf,
        catalog_consumer: crate::catalog_follower::CatalogSlot,
    ) -> Self {
        let port: Arc<dyn KillScopePort> = Arc::new(SubcKillScopePort {
            connection_file,
            catalog_consumer,
        });
        Self {
            port,
            locks: Default::default(),
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    pub(super) fn unsupported_for_tests() -> Self {
        Self {
            port: Arc::new(Unsupported),
            locks: Default::default(),
        }
    }
}

#[cfg(any(test, feature = "test-support"))]
struct Unsupported;
#[cfg(any(test, feature = "test-support"))]
#[async_trait::async_trait]
impl KillScopePort for Unsupported {
    async fn catalog(&self) -> Result<Vec<Value>, String> {
        Ok(Vec::new())
    }
    async fn call(&self, _: &str, _: Value) -> Result<Value, String> {
        panic!("unadvertised scope stop")
    }
}

#[derive(Serialize, Deserialize)]
struct Obligation {
    provider: String,
    request: Value,
    capability_seen: bool,
    first_failure_at: Option<i64>,
    next_attempt_at: i64,
    running_task_ids: Vec<String>,
    notice_recorded: bool,
}

fn advertised(modules: &[Value], provider: &str) -> bool {
    modules.iter().any(|module| {
        module["module_id"] == provider
            && module["roles"].as_array().is_some_and(|roles| {
                roles.iter().any(|role| {
                    role["role"] == "management_surface"
                        && role["operations"].as_array().is_some_and(|ops| {
                            ops.iter()
                                .any(|op| op["name"] == OP && op["kind"] == "mutate")
                        })
                })
            })
    })
}

fn backoff_ms(attempts: i64) -> i64 {
    (30_000_i64 * (1_i64 << attempts.clamp(0, 5))).min(15 * 60_000)
}

fn shell_providers(task: &ManagerTaskRecord) -> Result<Vec<String>, ManagerOpError> {
    let state: LlmRunnerRunState = task
        .substrate_run_json
        .as_deref()
        .map(serde_json::from_str)
        .transpose()
        .map_err(|e| ManagerOpError::corrupt(format!("Worker plan state: {e}")))?
        .unwrap_or_default();
    let Some(record) = state.plan.as_ref() else {
        return Ok(Vec::new());
    };
    // A steer can be the last send without carrying a plan. Follow the saved
    // plan's admitting send, never today's catalog or the most recent prompt.
    let send = state
        .send_requests
        .get(&record.send_id)
        .or_else(|| {
            state
                .run_sends
                .values()
                .find(|send| send.send_id == record.send_id)
        })
        .or_else(|| {
            state
                .last_send
                .as_ref()
                .filter(|send| send.send_id == record.send_id)
        })
        .ok_or_else(|| ManagerOpError::corrupt("Worker's admitting plan send is missing"))?;
    let plan = state
        .refreshed_plan
        .as_ref()
        .unwrap_or(&send.request["plan"]);
    let items = plan["tool_items"]
        .as_array()
        .ok_or_else(|| ManagerOpError::corrupt("Worker plan has no tool items"))?;
    let composition = plan
        .pointer("/composition/providers")
        .and_then(Value::as_array)
        .ok_or_else(|| ManagerOpError::corrupt("Worker plan has no provider composition"))?;
    let providers: std::collections::BTreeSet<_> = composition
        .iter()
        .filter(|provider| {
            provider["tools"].as_array().is_some_and(|tools| {
                tools.iter().any(|tool| {
                    tool["capabilities"]
                        .as_array()
                        .is_some_and(|tags| tags.iter().any(|tag| tag == "shell.exec/v1"))
                })
            })
        })
        .filter_map(|provider| provider["provider"].as_str())
        .filter(|provider| {
            items
                .iter()
                .any(|item| item["provider"].as_str() == Some(*provider))
        })
        .map(str::to_owned)
        .collect();
    Ok(providers.into_iter().collect())
}

fn request(scope: &prefrontal_core_store::session_scope::SessionScopeRow) -> Value {
    json!({"op": OP, "params": {"scope": {
        "owner": {"kind": "reserved", "module_id": OWNER},
        "ref": scope.scope_ref, "scope_epoch": scope.scope_epoch,
        "kind": "worker", "attributes": {}, "owner_authorized": true
    }}})
}

fn success(reply: &Value) -> bool {
    // AFT's status is authoritative, including an empty scope and remote jobs
    // withdrawn before acceptance. Do not infer liveness from the kill count.
    reply["op"] == OP
        && reply["status"] == "ok"
        && reply.pointer("/data/killed").is_some_and(Value::is_array)
        && reply
            .pointer("/data/already_finished")
            .and_then(Value::as_u64)
            .is_some()
        && reply
            .pointer("/data/not_found")
            .and_then(Value::as_u64)
            .is_some()
}

fn running_tasks(reply: &Value) -> Vec<String> {
    if reply["status"] != "error" || reply["data"]["code"] != "kill_scope_failed" {
        return Vec::new();
    }
    // AFT currently names survivors in this error string, not a structured list.
    reply["data"]["message"]
        .as_str()
        .and_then(|text| text.strip_prefix("tasks still running after the pause: "))
        .map(|ids| {
            ids.split(", ")
                .filter(|id| !id.is_empty())
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default()
}

fn notice_text(task_id: &str, provider: &str, running: &[String]) -> String {
    let body = if running.is_empty() {
        format!("Worker {task_id} is cancelled, but core has not reached {provider} to stop its commands for 10 minutes. Core keeps trying.")
    } else {
        format!("Worker {task_id} is cancelled, but these commands are still running after 10 minutes: {}. Core keeps trying to stop them.", running.join(", "))
    };
    body
}

fn not_owner_text(task_id: &str, provider: &str) -> String {
    format!("Worker {task_id} is cancelled, but {provider} refused to stop its commands because core does not own their scope. Core won't retry. This is a core defect; report it.")
}

impl ManagerRuntime {
    fn settle_scope_kill(
        &self,
        intent: &EffectIntent,
        result: Value,
        now: i64,
    ) -> Result<(), ManagerOpError> {
        let outcome =
            if result["status"] == "error" && result["data"]["code"] == "kill_scope_not_owner" {
                IntentOutcome::Terminal {
                    error_code: Some("kill_scope_not_owner".into()),
                    error_json: Some(result.to_string()),
                }
            } else {
                IntentOutcome::Completed {
                    result_json: result.to_string(),
                }
            };
        let settled = if intent.status == EffectStatus::SentPending {
            self.store
                .settle_intent(&intent.effect_id, intent.intent_epoch, &outcome, now)
        } else {
            self.store
                .resolve_reconciled_intent(&intent.effect_id, &outcome, now)
        };
        settled
            .map(|_| ())
            .map_err(|e| ManagerOpError::store(e.to_string()))
    }

    pub(super) fn finish_scope_kill_recovery(&self, task_id: &str) -> Result<(), ManagerOpError> {
        self.require_no_scope_kill_failure(task_id)?;
        if !self
            .store
            .pending_scope_kills(task_id)
            .map_err(ManagerOpError::store)?
            .is_empty()
        {
            return Ok(());
        }
        if let Some(task) = self
            .store
            .get_task(task_id)
            .map_err(|e| ManagerOpError::store(e.to_string()))?
            .filter(|task| {
                task.finalized_at.is_none() && task.task_state.as_deref() == Some("cancelled")
            })
        {
            self.work.discard_inner(
                self.work_context().ports,
                &task,
                &json!({"backgroundTaskId": task_id}),
                "cancelled",
                FinalizeDisposition::Cancel,
            )?;
        }
        Ok(())
    }
    pub(super) fn scope_kill_intents(
        &self,
        task: &ManagerTaskRecord,
    ) -> Result<Vec<FinalizationIntentSpec>, ManagerOpError> {
        let providers = shell_providers(task)?;
        if providers.is_empty() {
            return Ok(Vec::new());
        }
        let Some(scope) = self
            .store
            .session_scope_for_task(&task.background_task_id)
            .map_err(|e| ManagerOpError::store(e.to_string()))?
        else {
            return Ok(Vec::new());
        };
        let now = now_ms();
        providers
            .into_iter()
            .map(|provider| {
                Ok(FinalizationIntentSpec {
                    effect_id: format!(
                        "kill-scope-{}-{}-{}",
                        task.background_task_id,
                        scope.scope_epoch,
                        blake3::hash(provider.as_bytes()).to_hex()
                    ),
                    effect_type: EFFECT.into(),
                    target_session: None,
                    owner_provider: OWNER.into(),
                    intent_epoch: 0,
                    transport: None,
                    payload_json: serde_json::to_string(&Obligation {
                        provider,
                        request: request(&scope),
                        capability_seen: false,
                        first_failure_at: None,
                        next_attempt_at: now,
                        running_task_ids: Vec::new(),
                        notice_recorded: false,
                    })
                    .map_err(|e| ManagerOpError::store(e.to_string()))?,
                    next_reconcile_at: now,
                    reconcile_deadline: None,
                })
            })
            .collect()
    }

    pub(super) async fn stop_cancelled_scope(
        self: &Arc<Self>,
        task_id: &str,
        reply_budget_ms: u64,
    ) -> Result<bool, ManagerOpError> {
        let intents = self
            .store
            .pending_scope_kills(task_id)
            .map_err(ManagerOpError::store)?;
        if !intents.is_empty() {
            let runtime = Arc::clone(self);
            // Keep the AFT call alive after the reply wait expires. The driver's
            // existing lock also keeps cancel retries and reconciliation from
            // sending another stop while the first call is still in flight.
            let mut drive = tokio::spawn(async move {
                for intent in intents {
                    runtime
                        .drive_scope_kill(&intent.effect_id, now_ms())
                        .await?;
                }
                Ok::<(), ManagerOpError>(())
            });
            let inline_wait =
                Duration::from_millis(reply_budget_ms.saturating_sub(2_000).min(5_000));
            match tokio::time::timeout(inline_wait, &mut drive).await {
                Ok(result) => result.map_err(|error| {
                    ManagerOpError::invalid(format!("Worker scope stop task failed: {error}"))
                })??,
                Err(_) => {
                    tokio::spawn(async move {
                        match drive.await {
                            Ok(Ok(())) => {}
                            Ok(Err(error)) => eprintln!(
                                "[{PREFRONTAL_MODULE_ID}] detached worker scope stop failed: {}",
                                error.message
                            ),
                            Err(error) => eprintln!(
                                "[{PREFRONTAL_MODULE_ID}] detached worker scope stop task failed: {error}"
                            ),
                        }
                    });
                    return Ok(false);
                }
            }
        }
        self.require_no_scope_kill_failure(task_id)?;
        self.store
            .pending_scope_kills(task_id)
            .map(|rows| rows.is_empty())
            .map_err(ManagerOpError::store)
    }

    fn require_no_scope_kill_failure(&self, task_id: &str) -> Result<(), ManagerOpError> {
        if let Some(provider) = self
            .store
            .scope_kill_failure_provider(task_id)
            .map_err(ManagerOpError::store)?
        {
            return Err(ManagerOpError {
                code: "kill_scope_not_owner",
                message: not_owner_text(task_id, &provider),
            });
        }
        Ok(())
    }

    pub(super) async fn drive_scope_kill(
        &self,
        effect_id: &str,
        mut now: i64,
    ) -> Result<(), ManagerOpError> {
        let lock = {
            let mut locks = self.scope_kills.locks.lock().unwrap();
            locks.retain(|_, lock| lock.strong_count() > 0);
            if let Some(lock) = locks.get(effect_id).and_then(std::sync::Weak::upgrade) {
                lock
            } else {
                let lock = Arc::new(AsyncMutex::new(()));
                locks.insert(effect_id.into(), Arc::downgrade(&lock));
                lock
            }
        };
        let _guard = lock.lock().await;
        let Some(intent) = self
            .store
            .get_intent(effect_id)
            .map_err(|e| ManagerOpError::store(e.to_string()))?
        else {
            return Ok(());
        };
        if !matches!(
            intent.status,
            EffectStatus::SentPending | EffectStatus::OutcomeUnknown
        ) || intent.next_reconcile_at.is_some_and(|at| at > now)
        {
            return Ok(());
        }
        let mut obligation: Obligation = serde_json::from_str(&intent.payload_json)
            .map_err(|e| ManagerOpError::store(e.to_string()))?;
        if obligation.next_attempt_at <= now {
            let response = tokio::time::timeout(TIMEOUT, async {
                if !advertised(
                    &self.scope_kills.port.catalog().await?,
                    &obligation.provider,
                ) {
                    return Ok(None);
                }
                obligation.capability_seen = true;
                self.scope_kills
                    .port
                    .call(&obligation.provider, obligation.request.clone())
                    .await
                    .map(Some)
            })
            .await
            .unwrap_or_else(|_| Err("AFT scope stop timed out".into()));
            // A slow timeout must not consume the next retry's entire backoff.
            now = now_ms().max(now);
            match response {
                Ok(None) if !obligation.capability_seen => {
                    static LOGGED: AtomicBool = AtomicBool::new(false);
                    if !LOGGED.swap(true, Ordering::Relaxed) {
                        eprintln!("[{PREFRONTAL_MODULE_ID}] {} does not advertise bash.kill_scope; cancellation keeps its existing runner-only behavior", obligation.provider);
                    }
                    self.settle_scope_kill(&intent, json!({"unsupported": true}), now)?;
                    return Ok(());
                }
                Ok(Some(reply)) if success(&reply) => {
                    self.settle_scope_kill(&intent, reply, now)?;
                    return Ok(());
                }
                Ok(Some(reply))
                    if reply["op"] == OP
                        && reply["status"] == "error"
                        && reply["data"]["code"] == "kill_scope_not_owner" =>
                {
                    self.settle_scope_kill(&intent, reply, now)?;
                    eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] {}",
                        not_owner_text(
                            intent.task_id.as_deref().unwrap_or_default(),
                            &obligation.provider
                        )
                    );
                    return Ok(());
                }
                response => {
                    if let Ok(Some(reply)) = &response {
                        obligation.running_task_ids = running_tasks(reply);
                    }
                    obligation.first_failure_at.get_or_insert(now);
                    obligation.next_attempt_at =
                        now.saturating_add(backoff_ms(intent.reconcile_attempts));
                    self.store
                        .defer_scope_kill(
                            effect_id,
                            &serde_json::to_string(&obligation).unwrap(),
                            obligation.next_attempt_at,
                            &json!({"message": format!("{response:?}")}).to_string(),
                            now,
                        )
                        .map_err(ManagerOpError::store)?;
                }
            }
        }
        self.record_scope_kill_notice(&intent, &mut obligation, now)?;
        let due = if obligation.notice_recorded {
            obligation.next_attempt_at
        } else {
            obligation.next_attempt_at.min(
                obligation
                    .first_failure_at
                    .unwrap_or(now)
                    .saturating_add(NOTICE_AFTER_MS),
            )
        };
        self.store
            .reschedule_reconcile(effect_id, due)
            .map_err(|e| ManagerOpError::store(e.to_string()))?;
        Ok(())
    }

    fn record_scope_kill_notice(
        &self,
        intent: &EffectIntent,
        obligation: &mut Obligation,
        now: i64,
    ) -> Result<(), ManagerOpError> {
        if obligation.notice_recorded
            || obligation
                .first_failure_at
                .is_none_or(|at| now.saturating_sub(at) < NOTICE_AFTER_MS)
        {
            return Ok(());
        }
        let task_id = intent
            .task_id
            .as_deref()
            .ok_or_else(|| ManagerOpError::corrupt("Scope stop has no worker"))?;
        let task = self
            .store
            .get_task(task_id)
            .map_err(|e| ManagerOpError::store(e.to_string()))?
            .ok_or_else(|| ManagerOpError::corrupt("Scope stop worker is missing"))?;
        let notice = task.parent_session_id.as_deref()
            .filter(|_| task.terminal_reason.as_deref() != Some(prefrontal_core_store::replaced_computer::CODE))
            .map(|parent| (parent,
            prefrontal_core_store::inbox::CoreNotice {
                family: NOTICE_FAMILY,
                idempotency_key: format!("scope-stop-notice-{}", intent.effect_id),
                text: notice_text(task_id, &obligation.provider, &obligation.running_task_ids),
                read_more: format!("work(\"show\", id={task_id})"),
                source: json!({"task_id":task_id,"provider":obligation.provider,"effect_id":intent.effect_id,
                    "currentness":{"kind":"worker_scope_stop","effect_id":intent.effect_id}}),
                template: None,
                slots: Default::default(),
                replace_key: None,
                attention: cortexkit_role_agent_inbox::post::Attention::Wake,
            }));
        obligation.notice_recorded = true;
        self.store
            .record_scope_kill_notice(
                &intent.effect_id,
                &serde_json::to_string(obligation).unwrap(),
                notice.as_ref().map(|(parent, notice)| (*parent, notice)),
                now,
            )
            .map_err(ManagerOpError::store)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use prefrontal_base::task_lifecycle::work_service_cancel::pending_reply;
    use std::collections::VecDeque;

    fn vectors() -> Value {
        serde_json::from_str(include_str!(
            "../../../test-vectors/aft-bash-kill-scope-v1/wire.json"
        ))
        .unwrap()
    }

    fn catalog() -> Vec<Value> {
        vec![
            json!({"module_id":"shell-fixture", "roles":[{"role":"management_surface", "operations":[{"name":OP,"kind":"mutate"}]}]}),
        ]
    }

    struct Port {
        supported: AtomicBool,
        providers: Mutex<Vec<String>>,
        targets: Mutex<Vec<String>>,
        calls: Mutex<Vec<Value>>,
        replies: Mutex<VecDeque<Result<Value, String>>>,
        answered_at: std::sync::atomic::AtomicI64,
        delay: Duration,
    }

    impl Port {
        fn new(replies: Vec<Result<Value, String>>) -> Arc<Self> {
            Arc::new(Self {
                supported: AtomicBool::new(true),
                providers: Mutex::new(vec!["shell-fixture".into()]),
                targets: Default::default(),
                calls: Default::default(),
                replies: Mutex::new(replies.into()),
                answered_at: Default::default(),
                delay: Duration::from_millis(10),
            })
        }
    }

    #[async_trait::async_trait]
    impl KillScopePort for Port {
        async fn catalog(&self) -> Result<Vec<Value>, String> {
            Ok(if self.supported.load(Ordering::SeqCst) {
                self.providers
                    .lock()
                    .unwrap()
                    .iter()
                    .map(|provider| {
                        let mut entry = catalog().remove(0);
                        entry["module_id"] = json!(provider);
                        entry
                    })
                    .collect()
            } else {
                Vec::new()
            })
        }
        async fn call(&self, provider: &str, request: Value) -> Result<Value, String> {
            self.targets.lock().unwrap().push(provider.into());
            self.calls.lock().unwrap().push(request);
            tokio::time::sleep(self.delay).await;
            self.answered_at.store(now_ms(), Ordering::SeqCst);
            self.replies
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected AFT call")
        }
    }

    fn runtime(port: &Arc<Port>) -> Arc<ManagerRuntime> {
        let mut rt = (*super::super::tests::runtime()).clone();
        rt.store
            .register_inbox_test_head("scope-stop-head", "opencode", "head")
            .unwrap();
        rt.scope_kills.port = port.clone();
        *rt.work.dispatch_outcome_override.lock().unwrap() = Some(DispatchOutcome::Result {
            result_json: "{}".into(),
        });
        Arc::new(rt)
    }

    fn seed(rt: &ManagerRuntime, id: &str) {
        rt.store
            .record_task(
                &RecordTaskInput {
                    background_task_id: id.into(),
                    parent_session_id: Some("head".into()),
                    parent_provider_id: Some("prov".into()),
                    parent_directory: Some(rt.core_ctx.project_root.to_string_lossy().into()),
                    agent: Some("mason".into()),
                    substrate: Some("broca".into()),
                    owner_provider_id: Some("substrate:broca".into()),
                    task_state: Some("running".into()),
                    status_snapshot: "running".into(),
                    ..Default::default()
                },
                now_ms() - 1_000,
            )
            .unwrap();
        set_plan(rt, id, &["shell-fixture"]);
    }

    fn set_plan(rt: &ManagerRuntime, id: &str, providers: &[&str]) {
        use crate::fetch_plan::admission::PlanRecord;
        use crate::llm_runner_consumer::RecordedSend;
        let task = rt.store.get_task(id).unwrap().unwrap();
        let mut state = parse_llm_runner_run_state(&task);
        let plan = json!({
            "tool_items": providers.iter().map(|provider| json!({"provider":provider,"preset":"worker","params":{}})).collect::<Vec<_>>(),
            "composition": {"providers": providers.iter().map(|provider| json!({"provider":provider,"tools":[{"name":"bash","capabilities":["shell.exec/v1"]}]})).collect::<Vec<_>>()}
        });
        state.plan = Some(PlanRecord {
            identity: "frozen-test-plan".into(),
            composition_digest: "frozen-test-composition".into(),
            send_id: "plan-admission".into(),
            baseline: None,
            granted_capabilities: vec![],
        });
        state.send_requests.insert(
            "plan-admission".into(),
            RecordedSend {
                send_id: "plan-admission".into(),
                request: json!({"plan":plan}).into(),
                project_root: None,
                scope: None,
            },
        );
        rt.store
            .set_task_substrate_run_json(
                id,
                Some(&serde_json::to_string(&state).unwrap()),
                now_ms(),
            )
            .unwrap();
    }

    fn failed() -> Value {
        sample("kill_scope_failed")["reply"].clone()
    }

    fn sample(case: &str) -> Value {
        let samples: Value = serde_json::from_str(include_str!(
            "../../../test-vectors/aft-bash-kill-scope-v1/management-samples.json"
        ))
        .unwrap();
        samples["samples"]
            .as_array()
            .unwrap()
            .iter()
            .find(|sample| sample["case"] == case)
            .unwrap()
            .clone()
    }

    fn pending(rt: &ManagerRuntime, id: &str) -> EffectIntent {
        rt.store
            .pending_scope_kills(id)
            .unwrap()
            .into_iter()
            .next()
            .unwrap()
    }

    fn make_due(rt: &ManagerRuntime, id: &str) {
        rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap().execute(
            "UPDATE effect_intent SET next_reconcile_at=0, payload_json=json_set(payload_json,'$.next_attempt_at',0) WHERE task_id=?1 AND effect_type='kill_worker_scope' AND settled_at IS NULL", [id]).unwrap();
    }

    #[test]
    fn aft_scope_kill_producer_vectors_pin_request_and_reply_shapes() {
        let vectors = vectors();
        let scope = prefrontal_core_store::session_scope::SessionScopeRow {
            scope_ref: "worker-pause".into(),
            kind: prefrontal_core_store::session_scope::SessionScopeKind::Worker,
            scope_epoch: 1,
            harness: prefrontal_core_store::session_scope::ScopeHarness::Broca,
            agent_id: None,
            task_id: Some("worker".into()),
            bound_session: None,
            parent: None,
            removed_at: None,
        };
        let expected = |mut request: Value| {
            let owner = &mut request["params"]["scope"]["owner"]["module_id"];
            assert!(owner
                .as_str()
                .is_some_and(prefrontal_core::identity::is_self));
            *owner = json!(prefrontal_core::MODULE_ID);
            request
        };
        assert_eq!(
            request(&scope),
            expected(vectors["success"]["request"].clone())
        );
        for case in [
            "success",
            "unaccepted",
            "withdrawn_before_acceptance",
            "nothing_running",
        ] {
            assert!(success(&vectors[case]["reply"]), "{case}");
        }
        assert!(!success(&vectors["not_owner"]["reply"]));
        assert!(!success(&failed()));
        assert!(!success(&json!({"op":OP,"status":"ok","data":{}})));
        assert_eq!(running_tasks(&failed()), ["<TASK_ID>"]);
        assert_eq!(
            request(&scope),
            expected(sample("success")["request"].clone())
        );
        for case in ["success", "never_had_tasks", "already_ended"] {
            assert!(success(&sample(case)["reply"]), "{case}");
        }
        assert!(advertised(&catalog(), "shell-fixture"));
        let mut wrong_module = catalog();
        wrong_module[0]["module_id"] = json!("other");
        assert!(!advertised(&wrong_module, "shell-fixture"));
        let mut wrong_kind = catalog();
        wrong_kind[0]["roles"][0]["operations"][0]["kind"] = json!("query");
        assert!(!advertised(&wrong_kind, "shell-fixture"));
        assert!(!advertised(
            &[json!({"module_id":"shell-fixture","capabilities":{"provides":[OP]}})],
            "shell-fixture"
        ));
        assert_eq!(
            [0, 1, 2, 3, 4, 5, 100].map(backoff_ms),
            [30_000, 60_000, 120_000, 240_000, 480_000, 900_000, 900_000]
        );
    }

    #[tokio::test]
    async fn cancel_calls_kill_scope_once_for_the_persisted_worker_scope() {
        let port = Port::new(vec![Ok(vectors()["success"]["reply"].clone())]);
        let rt = runtime(&port);
        seed(&rt, "bg_kill_once");
        rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
            .unwrap()
            .execute(
                "UPDATE session_scope SET scope_epoch=7 WHERE task_id='bg_kill_once'",
                [],
            )
            .unwrap();
        let scope = rt
            .store
            .session_scope_for_task("bg_kill_once")
            .unwrap()
            .unwrap();
        let expected = request(&scope);
        let reply = rt
            .cancel_op(json!({"backgroundTaskId":"bg_kill_once"}))
            .await
            .unwrap();
        assert_eq!(reply["ok"], true, "{reply}");
        assert!(reply.get("commandStop").is_none(), "{reply}");
        rt.cancel_op(json!({"backgroundTaskId":"bg_kill_once"}))
            .await
            .unwrap();
        rt.run_reconcile_tick().await;
        assert_eq!(*port.calls.lock().unwrap(), vec![expected]);
        {
            let calls = port.calls.lock().unwrap();
            assert_eq!(calls[0]["params"]["scope"]["ref"], scope.scope_ref);
            assert_eq!(calls[0]["params"]["scope"]["scope_epoch"], 7);
            assert_eq!(
                calls[0]["params"]["scope"]["owner"],
                json!({"kind":"reserved","module_id":prefrontal_core::MODULE_ID})
            );
        }
        assert_eq!(*port.targets.lock().unwrap(), vec!["shell-fixture"]);
        assert!(rt
            .store
            .pending_scope_kills("bg_kill_once")
            .unwrap()
            .is_empty());
        assert!(rt
            .store
            .session_scope_for_task("bg_kill_once")
            .unwrap()
            .unwrap()
            .removed_at
            .is_some());
    }

    #[tokio::test(start_paused = true)]
    async fn slow_scope_stop_replies_within_budget_and_settles_without_duplicate_calls() {
        for (reply_budget_ms, inline_wait_ms) in [(2_200, 200), (10_000, 5_000)] {
            let mut port = Port::new(vec![Ok(vectors()["success"]["reply"].clone())]);
            Arc::get_mut(&mut port).unwrap().delay = Duration::from_secs(20);
            let rt = runtime(&port);
            let task_id = "bg_kill_slow";
            seed(&rt, task_id);

            let started = tokio::time::Instant::now();
            let reply = rt
                .work
                .cancel_op_with_reply_budget(
                    rt.owned_work_ports(),
                    json!({"backgroundTaskId":task_id}),
                    reply_budget_ms,
                )
                .await
                .unwrap();
            assert_eq!(reply, pending_reply(task_id));
            assert_eq!(reply["commandStop"], "pending");
            assert!(
                started.elapsed() <= Duration::from_millis(inline_wait_ms + 10),
                "cancel exceeded its inline wait: {:?}",
                started.elapsed()
            );
            let intent = pending(&rt, task_id);
            assert_eq!(port.calls.lock().unwrap().len(), 1);
            assert_eq!(port.answered_at.load(Ordering::SeqCst), 0);

            // A repeated cancel and the durable reconciler must share the call
            // already running, rather than replace it or send another stop.
            let reconcile = {
                let rt = Arc::clone(&rt);
                tokio::spawn(async move { rt.run_reconcile_tick().await })
            };
            let repeated = rt
                .work
                .cancel_op_with_reply_budget(
                    rt.owned_work_ports(),
                    json!({"backgroundTaskId":task_id}),
                    2_200,
                )
                .await
                .unwrap();
            assert_eq!(repeated["commandStop"], "pending");
            assert_eq!(port.calls.lock().unwrap().len(), 1);
            assert_eq!(port.answered_at.load(Ordering::SeqCst), 0);

            tokio::time::advance(Duration::from_secs(20)).await;
            reconcile.await.unwrap();
            assert_eq!(port.calls.lock().unwrap().len(), 1);
            assert_ne!(port.answered_at.load(Ordering::SeqCst), 0);
            assert!(rt.store.pending_scope_kills(task_id).unwrap().is_empty());
            let settled = rt.store.get_intent(&intent.effect_id).unwrap().unwrap();
            assert_eq!(settled.status, EffectStatus::Completed);
            assert!(rt
                .store
                .session_scope_for_task(task_id)
                .unwrap()
                .unwrap()
                .removed_at
                .is_some());
            assert!(rt
                .store
                .get_task(task_id)
                .unwrap()
                .unwrap()
                .finalized_at
                .is_some());
        }
    }

    #[tokio::test]
    async fn cancel_target_follows_the_frozen_shell_provider_when_renamed() {
        let port = Port::new(vec![Ok(sample("never_had_tasks")["reply"].clone())]);
        *port.providers.lock().unwrap() =
            vec!["shell-fixture".into(), "renamed-shell-provider".into()];
        let rt = runtime(&port);
        seed(&rt, "bg_plan_target");
        set_plan(&rt, "bg_plan_target", &["renamed-shell-provider"]);
        let mut state =
            parse_llm_runner_run_state(&rt.store.get_task("bg_plan_target").unwrap().unwrap());
        state.last_send = Some(crate::llm_runner_consumer::RecordedSend {
            send_id: "later-steer".into(),
            request: json!({"prompt":"continue"}).into(),
            project_root: None,
            scope: None,
        });
        rt.store
            .set_task_substrate_run_json(
                "bg_plan_target",
                Some(&serde_json::to_string(&state).unwrap()),
                now_ms(),
            )
            .unwrap();
        let reply = rt
            .cancel_op(json!({"backgroundTaskId":"bg_plan_target"}))
            .await
            .unwrap();
        assert_eq!(reply["ok"], true);
        assert_eq!(*port.targets.lock().unwrap(), ["renamed-shell-provider"]);
        assert_eq!(port.calls.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn plan_without_shell_provider_cancels_without_a_stop_obligation() {
        let port = Port::new(Vec::new());
        let rt = runtime(&port);
        seed(&rt, "bg_no_shell");
        set_plan(&rt, "bg_no_shell", &[]);
        let reply = rt
            .cancel_op(json!({"backgroundTaskId":"bg_no_shell"}))
            .await
            .unwrap();
        assert_eq!(reply["ok"], true);
        assert!(reply.get("commandStop").is_none());
        assert!(port.calls.lock().unwrap().is_empty());
        assert_eq!(
            rt.store
                .count_effect_intents_with_prefix("kill-scope-")
                .unwrap(),
            0
        );
    }

    #[tokio::test]
    async fn every_distinct_frozen_shell_provider_gets_its_own_stop_effect() {
        let port = Port::new(vec![Ok(sample("never_had_tasks")["reply"].clone()); 2]);
        *port.providers.lock().unwrap() = vec!["shell-one".into(), "shell-two".into()];
        let rt = runtime(&port);
        seed(&rt, "bg_two_shells");
        set_plan(
            &rt,
            "bg_two_shells",
            &["shell-two", "shell-one", "shell-two"],
        );
        let reply = rt
            .cancel_op(json!({"backgroundTaskId":"bg_two_shells"}))
            .await
            .unwrap();
        assert_eq!(reply["ok"], true);
        let mut targets = port.targets.lock().unwrap().clone();
        targets.sort();
        assert_eq!(targets, ["shell-one", "shell-two"]);
        assert_eq!(
            rt.store
                .count_effect_intents_with_prefix("kill-scope-")
                .unwrap(),
            2
        );
    }

    #[tokio::test]
    async fn pause_never_calls_kill_scope() {
        let port = Port::new(vec![Ok(vectors()["success"]["reply"].clone())]);
        let rt = runtime(&port);
        *rt.work.llm_runner_status_override.lock().unwrap() = Some(
            crate::llm_runner_consumer::decode_run_status_reply_for_test(
                json!({"state":"active", "run_id":"run"}),
            ),
        );
        seed(&rt, "bg_kill_pause");
        let task = rt.store.get_task("bg_kill_pause").unwrap().unwrap();
        rt.store
            .set_task_session("bg_kill_pause", "session", task.row_version, now_ms())
            .unwrap();
        let mut state =
            parse_llm_runner_run_state(&rt.store.get_task("bg_kill_pause").unwrap().unwrap());
        state.active_run_id = Some("run".into());
        state.latest_run_id = Some("run".into());
        rt.store
            .set_task_substrate_run_json(
                "bg_kill_pause",
                Some(&serde_json::to_string(&state).unwrap()),
                now_ms(),
            )
            .unwrap();
        assert_eq!(
            shell_providers(&rt.store.get_task("bg_kill_pause").unwrap().unwrap()).unwrap(),
            ["shell-fixture"]
        );
        *rt.work.pause_safe_stop_probe.lock().unwrap() =
            Some(Arc::new(worker_pause::SafeStopProbe {
                person_stopped: Default::default(),
                entered: Default::default(),
                release: Default::default(),
                block: false,
                unknown: false,
            }));
        rt.work
            .pause_worker_op(
                rt.work_context(),
                json!({"backgroundTaskId":"bg_kill_pause","callerSessionID":"head"}),
            )
            .await
            .unwrap();
        rt.run_reconcile_tick().await;
        assert!(
            port.calls.lock().unwrap().is_empty(),
            "pause must leave commands running"
        );
        assert!(rt
            .store
            .pending_scope_kills("bg_kill_pause")
            .unwrap()
            .is_empty());
    }

    #[tokio::test]
    async fn kill_scope_failed_retries_on_recovery_until_success() {
        let port = Port::new(vec![
            Ok(failed()),
            Err("transport disconnected".into()),
            Ok(vectors()["nothing_running"]["reply"].clone()),
        ]);
        let rt = runtime(&port);
        seed(&rt, "bg_kill_retry");
        let reply = rt
            .cancel_op(json!({"backgroundTaskId":"bg_kill_retry"}))
            .await
            .unwrap();
        assert_eq!(reply["ok"], true, "{reply}");
        assert_eq!(reply["commandStop"], "pending");
        assert_eq!(reply["message"], "The worker is cancelled, but its commands are not confirmed stopped yet. Core keeps trying to stop them; don't cancel again.");
        assert!(rt
            .store
            .get_task("bg_kill_retry")
            .unwrap()
            .unwrap()
            .finalized_at
            .is_none());
        let first = pending(&rt, "bg_kill_retry");
        assert_eq!(first.reconcile_attempts, 1);
        let obligation: Obligation = serde_json::from_str(&first.payload_json).unwrap();
        assert!(obligation.first_failure_at.unwrap() >= port.answered_at.load(Ordering::SeqCst));
        assert_eq!(
            obligation.next_attempt_at - obligation.first_failure_at.unwrap(),
            30_000
        );
        rt.cancel_op(json!({"backgroundTaskId":"bg_kill_retry"}))
            .await
            .unwrap();
        rt.run_reconcile_tick().await;
        assert_eq!(
            port.calls.lock().unwrap().len(),
            1,
            "backoff blocks eager retries too"
        );
        make_due(&rt, "bg_kill_retry");
        rt.run_reconcile_tick().await;
        assert_eq!(port.calls.lock().unwrap().len(), 2);
        assert_eq!(pending(&rt, "bg_kill_retry").reconcile_attempts, 2);
        make_due(&rt, "bg_kill_retry");
        rt.run_reconcile_tick().await;
        assert_eq!(port.calls.lock().unwrap().len(), 3);
        assert!(rt
            .store
            .pending_scope_kills("bg_kill_retry")
            .unwrap()
            .is_empty());
        assert!(rt
            .store
            .get_task("bg_kill_retry")
            .unwrap()
            .unwrap()
            .finalized_at
            .is_some());
        let calls = port.calls.lock().unwrap();
        assert!(
            calls.iter().all(|call| call == &calls[0]),
            "retries retain the original scope epoch"
        );
    }

    #[tokio::test]
    async fn restart_mid_scope_kill_obligation_reopens_the_durable_retry() {
        let port = Port::new(vec![
            Ok(failed()),
            Ok(vectors()["nothing_running"]["reply"].clone()),
        ]);
        let rt = runtime(&port);
        seed(&rt, "bg_kill_restart");
        rt.cancel_op(json!({"backgroundTaskId":"bg_kill_restart"}))
            .await
            .unwrap();
        let before = pending(&rt, "bg_kill_restart");
        let (conn, db, root) = (
            rt.core_ctx.connection_file.clone(),
            rt.core_ctx.sqlite_path.clone(),
            rt.core_ctx.project_root.clone(),
        );
        let reopen = prefrontal_test_support::prepare_store_restart(
            rt.store.as_ref(),
            "alfonso-mgr-test",
            &db,
        );
        drop(rt);
        let mut restarted = ManagerRuntime::new_for_tests(Arc::new(reopen()), conn, db, root);
        restarted.scope_kills.port = port.clone();
        let restarted = Arc::new(restarted);
        let after = pending(&restarted, "bg_kill_restart");
        assert_eq!(after.payload_json, before.payload_json);
        assert_eq!(after.next_reconcile_at, before.next_reconcile_at);
        assert_eq!(after.reconcile_attempts, 1);
        restarted.run_reconcile_tick().await;
        assert_eq!(
            port.calls.lock().unwrap().len(),
            1,
            "restart retains backoff"
        );
        make_due(&restarted, "bg_kill_restart");
        restarted.run_reconcile_tick().await;
        assert!(restarted
            .store
            .pending_scope_kills("bg_kill_restart")
            .unwrap()
            .is_empty());
        assert_eq!(port.calls.lock().unwrap().len(), 2);
        let calls = port.calls.lock().unwrap();
        assert_eq!(calls[0], calls[1]);
    }

    #[tokio::test]
    async fn cancel_without_advertised_operation_keeps_runner_only_behavior() {
        let port = Port::new(Vec::new());
        port.supported.store(false, Ordering::SeqCst);
        let rt = runtime(&port);
        seed(&rt, "bg_kill_unsupported");
        let reply = rt
            .cancel_op(json!({"backgroundTaskId":"bg_kill_unsupported"}))
            .await
            .unwrap();
        assert_eq!(reply["ok"], true, "{reply}");
        rt.run_reconcile_tick().await;
        assert!(port.calls.lock().unwrap().is_empty());
        assert!(rt
            .store
            .pending_scope_kills("bg_kill_unsupported")
            .unwrap()
            .is_empty());
    }

    #[tokio::test]
    async fn scope_stop_obligation_is_never_rehomed_to_a_host_provider() {
        let port = Port::new(vec![Ok(failed())]);
        let rt = runtime(&port);
        seed(&rt, "bg_kill_owner");
        rt.cancel_op(json!({"backgroundTaskId":"bg_kill_owner"}))
            .await
            .unwrap();
        let intent = pending(&rt, "bg_kill_owner");
        assert_eq!(
            rt.store
                .rehome_intent_owners(OWNER, "prov", now_ms())
                .unwrap(),
            0
        );
        assert!(!rt
            .store
            .rehome_intent_owner(&intent.effect_id, OWNER, "prov", now_ms())
            .unwrap());
        let after = pending(&rt, "bg_kill_owner");
        assert_eq!(after.owner_provider, OWNER);
        assert_eq!(after.payload_json, intent.payload_json);
    }

    #[tokio::test]
    async fn not_owner_is_a_permanent_failed_stop_not_a_completed_cancel() {
        let port = Port::new(vec![Ok(vectors()["not_owner"]["reply"].clone())]);
        let rt = runtime(&port);
        seed(&rt, "bg_kill_not_owner");
        assert_eq!(
            rt.cancel_op(json!({"backgroundTaskId":"bg_kill_not_owner"}))
                .await
                .unwrap_err()
                .code,
            "kill_scope_not_owner"
        );
        assert!(rt.store.scope_kill_failed("bg_kill_not_owner").unwrap());
        assert!(rt
            .store
            .pending_scope_kills("bg_kill_not_owner")
            .unwrap()
            .is_empty());
        rt.run_reconcile_tick().await;
        rt.store.prune_settled_intents(i64::MAX).unwrap();
        let mut restarted = ManagerRuntime::new_for_tests(
            rt.store.clone(),
            rt.core_ctx.connection_file.clone(),
            rt.core_ctx.sqlite_path.clone(),
            rt.core_ctx.project_root.clone(),
        );
        restarted.scope_kills.port = port.clone();
        let restarted = Arc::new(restarted);
        restarted.run_reconcile_tick().await;
        assert_eq!(
            restarted
                .cancel_op(json!({"backgroundTaskId":"bg_kill_not_owner"}))
                .await
                .unwrap_err()
                .code,
            "kill_scope_not_owner"
        );
        assert_eq!(port.calls.lock().unwrap().len(), 1);
        assert!(restarted
            .store
            .get_task("bg_kill_not_owner")
            .unwrap()
            .unwrap()
            .finalized_at
            .is_none());
    }

    #[tokio::test]
    async fn empty_or_removed_scope_completes_on_the_aft_empty_answer() {
        for removed in [false, true] {
            let port = Port::new(vec![Ok(vectors()["nothing_running"]["reply"].clone())]);
            let rt = runtime(&port);
            seed(&rt, "bg_kill_empty");
            if removed {
                rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
                    .unwrap()
                    .execute(
                        "UPDATE session_scope SET removed_at=1 WHERE task_id='bg_kill_empty'",
                        [],
                    )
                    .unwrap();
            }
            let reply = rt
                .cancel_op(json!({"backgroundTaskId":"bg_kill_empty"}))
                .await
                .unwrap();
            assert_eq!(reply["ok"], true, "{reply}");
            assert_eq!(
                port.calls.lock().unwrap().len(),
                1,
                "core must read AFT's answer even for an empty or removed scope"
            );
            assert!(rt
                .store
                .pending_scope_kills("bg_kill_empty")
                .unwrap()
                .is_empty());
        }
    }

    #[tokio::test]
    async fn capability_disappearing_after_failure_cannot_confirm_a_stop() {
        let port = Port::new(vec![
            Ok(failed()),
            Ok(vectors()["nothing_running"]["reply"].clone()),
        ]);
        let rt = runtime(&port);
        seed(&rt, "bg_kill_capability_gap");
        rt.cancel_op(json!({"backgroundTaskId":"bg_kill_capability_gap"}))
            .await
            .unwrap();
        port.supported.store(false, Ordering::SeqCst);
        make_due(&rt, "bg_kill_capability_gap");
        rt.run_reconcile_tick().await;
        assert_eq!(port.calls.lock().unwrap().len(), 1);
        assert_eq!(pending(&rt, "bg_kill_capability_gap").reconcile_attempts, 2);
        port.supported.store(true, Ordering::SeqCst);
        make_due(&rt, "bg_kill_capability_gap");
        rt.run_reconcile_tick().await;
        assert_eq!(port.calls.lock().unwrap().len(), 2);
        assert!(rt
            .store
            .pending_scope_kills("bg_kill_capability_gap")
            .unwrap()
            .is_empty());
    }

    #[tokio::test]
    async fn parent_terminal_campaign_worker_cascade_stops_each_cancelled_scope() {
        let port = Port::new(vec![Ok(vectors()["nothing_running"]["reply"].clone()); 3]);
        let rt = runtime(&port);
        seed(&rt, "bg_campaign_controller");
        let task = rt
            .store
            .get_task("bg_campaign_controller")
            .unwrap()
            .unwrap();
        rt.store
            .set_task_session(
                "bg_campaign_controller",
                "campaign-session",
                task.row_version,
                now_ms(),
            )
            .unwrap();
        for id in ["bg_campaign_a", "bg_campaign_b"] {
            seed(&rt, id);
            rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap().execute(
                "UPDATE manager_task SET parent_session_id='campaign-session' WHERE background_task_id=?1", [id]).unwrap();
        }
        let expected: Vec<_> = ["bg_campaign_controller", "bg_campaign_a", "bg_campaign_b"]
            .into_iter()
            .map(|id| request(&rt.store.session_scope_for_task(id).unwrap().unwrap()))
            .collect();
        let reply = rt
            .cancel_op(json!({"backgroundTaskId":"bg_campaign_controller"}))
            .await
            .unwrap();
        assert_eq!(reply["ok"], true, "{reply}");
        rt.drain_terminal_child_cascades().await;
        rt.run_reconcile_tick().await;
        let calls = port.calls.lock().unwrap();
        assert_eq!(calls.len(), 3);
        for scope in expected {
            assert_eq!(calls.iter().filter(|call| **call == scope).count(), 1);
        }
        for id in ["bg_campaign_controller", "bg_campaign_a", "bg_campaign_b"] {
            assert_eq!(
                rt.store
                    .get_task(id)
                    .unwrap()
                    .unwrap()
                    .task_state
                    .as_deref(),
                Some("cancelled")
            );
        }
    }

    #[tokio::test]
    async fn campaign_item_cancellation_closure_stops_each_execution_scope() {
        use prefrontal_core::work_graph::types::{MintGraphInput, MintSliceInput, RigorLevel};
        let port = Port::new(vec![Ok(vectors()["nothing_running"]["reply"].clone()); 2]);
        let rt = runtime(&port);
        let graph = rt
            .store
            .mint_graph(&MintGraphInput {
                campaign_id: "ct_00000000-0000-4000-8000-000000000102".into(),
                revision: 1,
                rigor: RigorLevel::R1,
                epic_title: "Stop both workers".into(),
                spec_document_ref: "draft.md".into(),
                slices: ["First", "Second"]
                    .into_iter()
                    .map(|title| MintSliceInput {
                        title: title.into(),
                        acceptance_criteria: vec!["ready".into()],
                        dependencies: vec![],
                        file_fence: vec![],
                        description: None,
                    })
                    .collect(),
            })
            .unwrap();
        let tasks = ["bg_campaign_item_a", "bg_campaign_item_b"];
        for (slice, task) in graph.item_ids.iter().zip(tasks) {
            seed(&rt, task);
            rt.store.link_execution(slice, task).unwrap();
        }
        let closure = rt
            .store
            .cancel_campaign_item_closure(&graph.epic_id)
            .unwrap();
        let mut cancelled = Vec::new();
        // The work(cancel) surface follows the committed item closure to its
        // executions, then delegates each worker stop to manager.cancel.
        for item in closure.cancelled.iter().chain(&closure.already_terminal) {
            for task in rt.store.executions(item).unwrap() {
                let reply = rt
                    .cancel_op(json!({"backgroundTaskId":task}))
                    .await
                    .unwrap();
                assert_eq!(reply["ok"], true, "{reply}");
                cancelled.push(task);
            }
        }
        cancelled.sort();
        assert_eq!(cancelled, tasks);
        let calls = port.calls.lock().unwrap();
        assert_eq!(calls.len(), 2);
        for task in tasks {
            let scope = rt.store.session_scope_for_task(task).unwrap().unwrap();
            assert_eq!(
                calls
                    .iter()
                    .filter(|call| **call == request(&scope))
                    .count(),
                1
            );
        }
    }

    #[tokio::test]
    async fn terminal_completion_and_paused_discard_never_stop_commands() {
        let port = Port::new(Vec::new());
        let rt = runtime(&port);
        seed(&rt, "bg_kill_completed");
        let task = rt.store.get_task("bg_kill_completed").unwrap().unwrap();
        rt.store
            .update_task_state(
                "bg_kill_completed",
                &TaskStateUpdate {
                    task_state: Some("completed".into()),
                    status_snapshot: Some("completed".into()),
                    ..Default::default()
                },
                task.row_version,
                now_ms(),
            )
            .unwrap();
        let reply = rt
            .cancel_op(json!({"backgroundTaskId":"bg_kill_completed"}))
            .await
            .unwrap();
        assert_eq!(reply["transition"], "noop_already_terminal");
        seed(&rt, "bg_kill_discard");
        rt.store
            .record_task_pause("bg_kill_discard", "head", "hold", None, now_ms())
            .unwrap();
        rt.discard_op(json!({"backgroundTaskId":"bg_kill_discard"}))
            .await
            .unwrap();
        rt.run_reconcile_tick().await;
        assert!(port.calls.lock().unwrap().is_empty());
        assert!(rt
            .store
            .pending_scope_kills("bg_kill_discard")
            .unwrap()
            .is_empty());
    }

    #[test]
    fn scope_stop_owner_notice_wording_is_exact() {
        assert_eq!(notice_text("bg_one", "shell-fixture", &["bash-a".into(), "bash-b".into()]), "Worker bg_one is cancelled, but these commands are still running after 10 minutes: bash-a, bash-b. Core keeps trying to stop them.");
        assert_eq!(notice_text("bg_one", "shell-fixture", &[]), "Worker bg_one is cancelled, but core has not reached shell-fixture to stop its commands for 10 minutes. Core keeps trying.");
        assert_eq!(not_owner_text("bg_one", "shell-fixture"), "Worker bg_one is cancelled, but shell-fixture refused to stop its commands because core does not own their scope. Core won't retry. This is a core defect; report it.");
    }

    #[test]
    fn scope_stop_notice_has_a_moved_inbox_manifest_row() {
        let rows = crate::inbox::manifest::rows();
        let matches: Vec<_> = rows
            .iter()
            .filter(|row| row.family == NOTICE_FAMILY)
            .collect();
        assert_eq!(matches.len(), 1);
        let row = matches[0];
        assert_eq!(row.status, crate::inbox::manifest::Status::Moved);
        assert_eq!(row.principal, "core");
        assert_eq!(row.delegated_source, NOTICE_FAMILY);
        assert_eq!(row.idempotency_key, "scope-stop-notice-{effect_id}");
        assert!(row.templates.is_empty());
    }

    #[tokio::test]
    async fn ten_minute_warning_is_recorded_once_across_restart_between_retries() {
        let port = Port::new(vec![Ok(failed())]);
        let rt = runtime(&port);
        seed(&rt, "bg_kill_warning");
        rt.cancel_op(json!({"backgroundTaskId":"bg_kill_warning"}))
            .await
            .unwrap();
        let intent = pending(&rt, "bg_kill_warning");
        let mut obligation: Obligation = serde_json::from_str(&intent.payload_json).unwrap();
        let now = now_ms();
        obligation.first_failure_at = Some(now - NOTICE_AFTER_MS);
        obligation.next_attempt_at = now + 300_000;
        rt.store
            .defer_scope_kill(
                &intent.effect_id,
                &serde_json::to_string(&obligation).unwrap(),
                now,
                "transport",
                now,
            )
            .unwrap();
        rt.drive_scope_kill(&intent.effect_id, now).await.unwrap();
        let notice_id = format!("scope-stop-notice-{}", intent.effect_id);
        let notice = rt
            .store
            .inbox_core_item_by_key(NOTICE_FAMILY, &notice_id)
            .unwrap()
            .unwrap();
        let cortexkit_role_agent_inbox::post::Content::Text(content) = &notice.notice.content
        else {
            panic!("plain inbox notice expected")
        };
        assert_eq!(
            content.text,
            notice_text("bg_kill_warning", "shell-fixture", &["<TASK_ID>".into()])
        );
        assert_eq!(
            notice.target,
            prefrontal_core_store::inbox::InboxTarget::Head("scope-stop-head".into())
        );
        assert!(!notice.dnd_exempt);
        assert!(
            rt.store.get_intent(&notice_id).unwrap().is_none(),
            "no legacy push intent"
        );
        assert!(
            serde_json::from_str::<Obligation>(&pending(&rt, "bg_kill_warning").payload_json)
                .unwrap()
                .notice_recorded
        );
        assert_eq!(
            port.calls.lock().unwrap().len(),
            1,
            "the warning does not advance the retry clock"
        );
        let mut restarted = ManagerRuntime::new_for_tests(
            rt.store.clone(),
            rt.core_ctx.connection_file.clone(),
            rt.core_ctx.sqlite_path.clone(),
            rt.core_ctx.project_root.clone(),
        );
        restarted.scope_kills.port = port.clone();
        restarted
            .drive_scope_kill(&intent.effect_id, now + 1)
            .await
            .unwrap();
        assert_eq!(
            restarted
                .store
                .inbox_core_item_by_key(NOTICE_FAMILY, &notice_id)
                .unwrap()
                .unwrap()
                .item_id,
            notice.item_id
        );
        let count: i64 = rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
            .unwrap()
            .query_row(
                "SELECT count(*) FROM inbox_item WHERE family=?1",
                [NOTICE_FAMILY],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(count, 1);
        assert_eq!(port.calls.lock().unwrap().len(), 1);
        let claim = rt
            .store
            .inbox_claim(&prefrontal_core_store::inbox::InboxClaim {
                target: notice.target.clone(),
                candidate_ids: vec![notice.item_id],
                trigger: prefrontal_core_store::inbox::ClaimTrigger::Wake,
                expected_residence_epoch: 1,
                observation: prefrontal_core_store::inbox::ActivityObservation {
                    boot_id: "test".into(),
                    sequence: 1,
                    idle: true,
                    capabilities: json!({}),
                },
                ride_only_ids: vec![],
                now_ms: now + 2,
            })
            .unwrap();
        assert!(
            matches!(claim, prefrontal_core_store::inbox::ClaimReply::Claimed(_)),
            "{claim:?}"
        );
    }

    #[tokio::test]
    async fn inbox_warning_rolls_back_with_its_marker_and_retires_after_stop_success() {
        use prefrontal_core_store::inbox::{
            ActivityObservation, ClaimReply, ClaimTrigger, InboxClaim,
        };
        let port = Port::new(vec![
            Ok(failed()),
            Ok(sample("never_had_tasks")["reply"].clone()),
        ]);
        let rt = runtime(&port);
        seed(&rt, "bg_notice_atomic");
        rt.cancel_op(json!({"backgroundTaskId":"bg_notice_atomic"}))
            .await
            .unwrap();
        let intent = pending(&rt, "bg_notice_atomic");
        let mut obligation: Obligation = serde_json::from_str(&intent.payload_json).unwrap();
        let now = now_ms();
        obligation.first_failure_at = Some(now - NOTICE_AFTER_MS);
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        conn.execute_batch("CREATE TRIGGER refuse_stop_notice BEFORE INSERT ON inbox_item BEGIN SELECT RAISE(ABORT,'test notice write failed'); END;").unwrap();
        assert!(rt
            .record_scope_kill_notice(&intent, &mut obligation, now)
            .is_err());
        let saved: Obligation =
            serde_json::from_str(&pending(&rt, "bg_notice_atomic").payload_json).unwrap();
        assert!(
            !saved.notice_recorded,
            "marker and notice must roll back together"
        );
        conn.execute_batch("DROP TRIGGER refuse_stop_notice;")
            .unwrap();
        obligation.notice_recorded = false;
        rt.record_scope_kill_notice(&intent, &mut obligation, now)
            .unwrap();
        let key = format!("scope-stop-notice-{}", intent.effect_id);
        let notice = rt
            .store
            .inbox_core_item_by_key(NOTICE_FAMILY, &key)
            .unwrap()
            .unwrap();
        make_due(&rt, "bg_notice_atomic");
        rt.drive_scope_kill(&intent.effect_id, now + 1)
            .await
            .unwrap();
        let claim = rt
            .store
            .inbox_claim(&InboxClaim {
                target: notice.target,
                candidate_ids: vec![notice.item_id],
                trigger: ClaimTrigger::Wake,
                expected_residence_epoch: 1,
                observation: ActivityObservation {
                    boot_id: "test".into(),
                    sequence: 1,
                    idle: true,
                    capabilities: json!({}),
                },
                ride_only_ids: vec![],
                now_ms: now + 2,
            })
            .unwrap();
        assert_eq!(claim, ClaimReply::NothingClaimable);
        let notice = rt
            .store
            .inbox_core_item_by_key(NOTICE_FAMILY, &key)
            .unwrap()
            .unwrap();
        assert_eq!(notice.retired_reason.as_deref(), Some("obsolete"));
    }
}
