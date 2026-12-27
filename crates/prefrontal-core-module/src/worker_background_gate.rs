//! A worker's final report is refused while background commands it started still run.
//! AFT, which runs those commands, is asked for the list. When AFT can't answer, the
//! report goes through, so a worker is never stuck because of it.

use super::*;
use prefrontal_core::held_memory::HeldBytes;
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use serde::{Deserialize, Serialize};
use std::future::Future;
use subc_client_rs::{CallOptions, ConsumerOptions, SubcConsumer};
use subc_protocol::{BindIdentity, RouteTarget};
use tokio::{sync::OnceCell, time::Instant};

const CAPABILITY: &str = "scope-background-tasks/v1";
const OP: &str = "scope.background_tasks";
const OWNER: &str = prefrontal_core::MODULE_ID;
const TIMEOUT: Duration = Duration::from_secs(3);
const MEMO_TTL: Duration = Duration::from_secs(60);
const RUNNING_MEMO_TTL: Duration = Duration::from_secs(5);
const LOG_INTERVAL: Duration = Duration::from_secs(600);
const PROGRESS_KEY: &str = "scopeBackgroundCompletion";
const FAILURE_KIND: &str = "background_commands_running";

#[async_trait::async_trait]
trait BackgroundTasksPort: Send + Sync {
    async fn catalog(&self) -> Result<Vec<Value>, String>;
    async fn call(&self, provider: &str, request: Value) -> Result<Value, String>;
}

struct SubcBackgroundTasksPort {
    connection_file: PathBuf,
    catalog_consumer: crate::catalog_follower::CatalogSlot,
    consumer: OnceCell<SubcConsumer>,
}

#[async_trait::async_trait]
impl BackgroundTasksPort for SubcBackgroundTasksPort {
    async fn catalog(&self) -> Result<Vec<Value>, String> {
        read_daemon_catalog_modules_for(&self.connection_file, &self.catalog_consumer, "", OP)
            .await
            .map_err(|error| error.message)
    }

    async fn call(&self, provider: &str, request: Value) -> Result<Value, String> {
        // The SDK caches the route to the provider on the consumer and reconnects if the transport drops.
        let consumer = self
            .consumer
            .get_or_try_init(|| {
                SubcConsumer::connect(&self.connection_file, ConsumerOptions::default())
            })
            .await
            .map_err(|e| e.to_string())?;
        let bytes = prefrontal_base::route_open::call(
            consumer,
            RouteTarget::ManagementSurface {
                module_id: provider.into(),
            },
            BindIdentity::new(OWNER, "worker-completion"),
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
struct InventoryFailure {
    kind: &'static str,
    reason: String,
}

impl InventoryFailure {
    fn new(kind: &'static str, reason: impl Into<String>) -> Self {
        Self {
            kind,
            reason: reason.into(),
        }
    }
}

#[derive(Clone, Deserialize)]
struct RunningTask {
    task_id: String,
    title: String,
}

/// The management reply wraps the inventory: `{op, status: "ok", data}` or
/// `{op, status: "error", data: {code, message}}` (AFT's scope-background-tasks-v1 samples).
#[derive(Deserialize)]
struct Envelope {
    status: String,
    #[serde(default)]
    data: Value,
}

#[derive(Deserialize)]
struct Inventory {
    complete: bool,
    reason: Option<String>,
    #[serde(default)]
    running: Vec<RunningTask>,
}

type InventoryOutcome = Result<Vec<RunningTask>, InventoryFailure>;
type MemoKey = (String, i64, String);
type MemoSlot = Arc<OnceCell<MemoEntry>>;

struct MemoEntry {
    expires_at: Instant,
    outcome: InventoryOutcome,
}

struct InventoryMemo {
    slots: HashMap<MemoKey, MemoSlot>,
    next_sweep: Instant,
    next_log: Instant,
    inventory_calls: u64,
    memo_hits: u64,
}

impl Default for InventoryMemo {
    fn default() -> Self {
        let now = Instant::now();
        Self {
            slots: HashMap::new(),
            next_sweep: now + MEMO_TTL,
            next_log: now + LOG_INTERVAL,
            inventory_calls: 0,
            memo_hits: 0,
        }
    }
}

impl InventoryMemo {
    fn slot(&mut self, key: MemoKey) -> MemoSlot {
        let now = Instant::now();
        if now >= self.next_sweep {
            // Keep slots in use so concurrent checks keep waiting on the same lookup.
            self.slots.retain(|_, slot| {
                Arc::strong_count(slot) > 1
                    || slot.get().is_some_and(|entry| now < entry.expires_at)
            });
            self.next_sweep = now + MEMO_TTL;
        }
        let slot = self.slots.entry(key).or_default();
        if slot.get().is_some_and(|entry| now >= entry.expires_at) {
            *slot = MemoSlot::default();
        }
        Arc::clone(slot)
    }

    fn log_if_due(&mut self) {
        let now = Instant::now();
        if now >= self.next_log {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] INFO: background completion inventory_calls={} memo_hits={}",
                self.inventory_calls, self.memo_hits
            );
            self.inventory_calls = 0;
            self.memo_hits = 0;
            self.next_log = now + LOG_INTERVAL;
        }
    }
}

#[derive(Clone)]
pub(super) struct BackgroundCompletion {
    port: Arc<dyn BackgroundTasksPort>,
    logged: Arc<Mutex<HashSet<(String, i64, &'static str)>>>,
    memo: Arc<Mutex<InventoryMemo>>,
}

impl BackgroundCompletion {
    pub(super) fn held_memory(&self, report: &mut prefrontal_core::held_memory::HeldReport) {
        report.collection("work.background_log", &self.logged);
        report.measured("work.background_inventories", &self.memo, |memo, meter| {
            let slots = memo.slots.iter().map(|(key, slot)| {
                let tasks = slot.get().and_then(|entry| entry.outcome.as_ref().ok());
                let tasks = tasks.map_or(0, |tasks| {
                    let text = tasks.iter().map(|task| {
                        std::mem::size_of::<RunningTask>()
                            + task.task_id.held_bytes(meter)
                            + task.title.held_bytes(meter)
                    });
                    text.sum::<usize>()
                });
                std::mem::size_of::<(MemoKey, MemoEntry)>() + key.held_bytes(meter) + tasks
            });
            let slots: usize = slots.sum();
            (memo.slots.len(), slots)
        });
    }
}

impl BackgroundCompletion {
    pub(super) fn new(
        connection_file: PathBuf,
        catalog_consumer: crate::catalog_follower::CatalogSlot,
    ) -> Self {
        Self {
            port: Arc::new(SubcBackgroundTasksPort {
                connection_file,
                catalog_consumer,
                consumer: OnceCell::new(),
            }),
            logged: Default::default(),
            memo: Default::default(),
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    pub(super) fn unsupported_for_tests() -> Self {
        Self {
            port: Arc::new(Unsupported),
            logged: Default::default(),
            memo: Default::default(),
        }
    }

    async fn memoized_inventory(
        &self,
        key: Option<MemoKey>,
        load: impl Future<Output = InventoryOutcome>,
    ) -> InventoryOutcome {
        let slot = {
            let mut memo = self
                .memo
                .lock()
                .expect("background completion memo poisoned");
            memo.log_if_due();
            key.map(|key| memo.slot(key))
        };
        let Some(slot) = slot else {
            return load.await;
        };
        let mut loaded = false;
        let entry = slot
            .get_or_init(|| async {
                loaded = true;
                let outcome = load.await;
                let ttl = match &outcome {
                    Ok(running) if !running.is_empty() => RUNNING_MEMO_TTL,
                    _ => MEMO_TTL,
                };
                MemoEntry {
                    expires_at: Instant::now() + ttl,
                    outcome,
                }
            })
            .await;
        if !loaded {
            self.memo
                .lock()
                .expect("background completion memo poisoned")
                .memo_hits += 1;
        }
        entry.outcome.clone()
    }

    async fn inventory(&self, scope: Value) -> InventoryOutcome {
        // One deadline includes discovery, connection establishment and the call.
        tokio::time::timeout(TIMEOUT, async {
            let modules = self
                .port
                .catalog()
                .await
                .map_err(|reason| InventoryFailure::new("catalog_error", reason))?;
            let mut providers: Vec<_> = modules
                .iter()
                .filter(|module| {
                    module["capabilities"]["provides"]
                        .as_array()
                        .is_some_and(|caps| caps.iter().any(|cap| cap == CAPABILITY))
                })
                .filter_map(|module| module["module_id"].as_str())
                .filter(|id| !id.is_empty())
                .collect();
            providers.sort_unstable();
            providers.dedup();
            let provider = match providers.as_slice() {
                [provider] => *provider,
                [] => {
                    return Err(InventoryFailure::new(
                        "no_provider",
                        "no provider advertises the inventory capability",
                    ))
                }
                _ => {
                    return Err(InventoryFailure::new(
                        "ambiguous_provider",
                        "multiple providers advertise the inventory capability",
                    ))
                }
            };
            self.memo
                .lock()
                .expect("background completion memo poisoned")
                .inventory_calls += 1;
            let reply = self
                .port
                .call(provider, json!({"op":OP, "params":{"scope":scope}}))
                .await
                .map_err(|reason| InventoryFailure::new("call_error", reason))?;
            let envelope: Envelope = serde_json::from_value(reply)
                .map_err(|error| InventoryFailure::new("invalid_reply", error.to_string()))?;
            if envelope.status != "ok" {
                return Err(InventoryFailure::new(
                    "refused",
                    format!(
                        "{}: {}",
                        envelope.data["code"].as_str().unwrap_or(&envelope.status),
                        envelope.data["message"].as_str().unwrap_or("")
                    ),
                ));
            }
            let inventory: Inventory = serde_json::from_value(envelope.data)
                .map_err(|error| InventoryFailure::new("invalid_reply", error.to_string()))?;
            // An incomplete list can still name commands that are certainly running, so
            // those refuse. Only an incomplete empty list says nothing, and lets the report through.
            if !inventory.complete && inventory.running.is_empty() {
                return Err(InventoryFailure::new(
                    "incomplete",
                    inventory
                        .reason
                        .unwrap_or_else(|| "provider returned complete: false".into()),
                ));
            }
            Ok(inventory.running)
        })
        .await
        .unwrap_or_else(|_| {
            Err(InventoryFailure::new(
                "timeout",
                "inventory exceeded the 3 s deadline",
            ))
        })
    }

    fn log_once(&self, task: &ManagerTaskRecord, failure: InventoryFailure) {
        let key = (
            task.background_task_id.clone(),
            task.started_at.unwrap_or(task.time_created),
            failure.kind,
        );
        if self
            .logged
            .lock()
            .expect("background completion logs poisoned")
            .insert(key)
        {
            eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: background completion fail-open task_id={} reason={} detail={}",
                task.background_task_id, failure.kind, failure.reason);
        }
    }
}

#[cfg(any(test, feature = "test-support"))]
struct Unsupported;
#[cfg(any(test, feature = "test-support"))]
#[async_trait::async_trait]
impl BackgroundTasksPort for Unsupported {
    async fn catalog(&self) -> Result<Vec<Value>, String> {
        Ok(Vec::new())
    }
    async fn call(&self, _: &str, _: Value) -> Result<Value, String> {
        panic!("unadvertised background inventory")
    }
}

#[derive(Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct Refusals {
    run_started_at: i64,
    reports: Vec<String>,
}

impl ManagerRuntime {
    async fn background_inventory(&self, task_id: &str) -> InventoryOutcome {
        let scope = match self.store.session_scope_for_task(task_id) {
            Ok(Some(scope)) => scope,
            other => {
                return Err(InventoryFailure::new(
                    "scope_unavailable",
                    format!("{other:?}"),
                ));
            }
        };
        // Session scope rows are owned by core. Never accept a scope from a declaration.
        let scope_value = json!({"owner":{"kind":"reserved", "module_id":OWNER}, "ref":scope.scope_ref, "epoch":scope.scope_epoch});
        self.background_completion.inventory(scope_value).await
    }

    pub(super) async fn check_background_completion(
        &self,
        task: &ManagerTaskRecord,
        report: Option<String>,
    ) -> ContractCheck {
        let anchor = task.started_at.unwrap_or(task.time_created);
        let key = report
            .as_ref()
            .map(|report| (task.background_task_id.clone(), anchor, report.clone()));
        let running = match self
            .background_completion
            .memoized_inventory(key, self.background_inventory(&task.background_task_id))
            .await
        {
            Ok(running) if running.is_empty() => return ContractCheck::Satisfied,
            Ok(running) => running,
            Err(failure) => {
                self.background_completion.log_once(task, failure);
                return ContractCheck::Satisfied;
            }
        };
        let Some(report) = report else {
            return ContractCheck::Unknown;
        };
        // Count distinct declarations durably, not gate polls. No store writer is
        // held during discovery or the provider call above.
        let decision =
            self.work
                .update_progress_with_retry(&task.background_task_id, now_ms(), |fresh| {
                    if fresh.session_id != task.session_id
                        || fresh.started_at.unwrap_or(fresh.time_created) != anchor
                        || fresh.task_state.as_deref() != Some("running")
                        || parse_llm_runner_run_state(fresh).active_run_id.is_some()
                    {
                        return ProgressEdit::Done(None);
                    }
                    let mut refusals: Refusals = fresh
                        .progress_json
                        .as_deref()
                        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
                        .and_then(|root| serde_json::from_value(root[PROGRESS_KEY].clone()).ok())
                        .filter(|recorded: &Refusals| recorded.run_started_at == anchor)
                        .unwrap_or_default();
                    refusals.run_started_at = anchor;
                    if refusals.reports.contains(&report) {
                        return ProgressEdit::Done(Some(false));
                    }
                    if refusals.reports.len() >= 2 {
                        return ProgressEdit::Done(Some(true));
                    }
                    refusals.reports.push(report.clone());
                    let progress = write_progress_key(
                        fresh.progress_json.as_deref(),
                        PROGRESS_KEY,
                        Some(json!(refusals)),
                    );
                    ProgressEdit::progress(progress, Some(false))
                });
        match decision {
            Some(Some(false)) => {
                let tasks = running
                    .iter()
                    .map(|task| format!("- {}: {}", task.task_id, task.title))
                    .collect::<Vec<_>>()
                    .join("\n");
                let text = format!("Your final report wasn't accepted: these background commands you started are still running.\n{tasks}\nTo wait for them, end your turn: each result reaches you as a message. Stop one you no longer need (bash_kill). Submit your report again when none is left.");
                ContractCheck::Failed {
                    kind: FAILURE_KIND,
                    nudge_text: text.clone(),
                    refusal: text,
                    counts_attempt: false,
                }
            }
            Some(None) => ContractCheck::Unknown,
            other => {
                self.background_completion.log_once(
                    task,
                    if other.is_none() {
                        InventoryFailure::new(
                            "counter_unavailable",
                            "could not persist the refusal counter",
                        )
                    } else {
                        InventoryFailure::new(
                            "refusal_limit",
                            "accepting the third declaration with commands still running",
                        )
                    },
                );
                ContractCheck::Satisfied
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use prefrontal_core::manager::canonical::{CanonicalMessage, CanonicalPart};

    struct Port {
        modules: Result<Vec<Value>, String>,
        reply: Mutex<Result<Value, String>>,
        calls: Mutex<Vec<(String, Value)>>,
        catalog_delay: Duration,
        call_delay: Duration,
    }

    impl Port {
        fn new(reply: Result<Value, String>) -> Self {
            Self {
                modules: Ok(vec![
                    json!({"module_id":"command-inventory", "capabilities":{"provides":[CAPABILITY]}}),
                ]),
                reply: Mutex::new(reply),
                calls: Default::default(),
                catalog_delay: Duration::ZERO,
                call_delay: Duration::ZERO,
            }
        }
    }

    #[async_trait::async_trait]
    impl BackgroundTasksPort for Port {
        async fn catalog(&self) -> Result<Vec<Value>, String> {
            tokio::time::sleep(self.catalog_delay).await;
            self.modules.clone()
        }
        async fn call(&self, provider: &str, request: Value) -> Result<Value, String> {
            self.calls.lock().unwrap().push((provider.into(), request));
            tokio::time::sleep(self.call_delay).await;
            self.reply.lock().unwrap().clone()
        }
    }

    fn ok(data: Value) -> Value {
        json!({"op":"scope.background_tasks", "status":"ok", "data":data})
    }

    fn running() -> Value {
        ok(json!({"complete":true, "running":[
            {"task_id":"bash-build-7", "title":"Build core", "command":"masked", "started_at_ms":1234, "remote":{"job_id":"job-9"}},
            {"task_id":"bash-test-8", "title":"Test completion gate", "command":"masked", "started_at_ms":1235}
        ]}))
    }

    fn fixture(port: Port) -> (Arc<ManagerRuntime>, Arc<Port>) {
        fixture_with_worktree(port, None)
    }

    fn fixture_with_worktree(
        port: Port,
        worktree_json: Option<String>,
    ) -> (Arc<ManagerRuntime>, Arc<Port>) {
        let port = Arc::new(port);
        let mut rt = (*super::super::tests::runtime()).clone();
        rt.background_completion.port = port.clone();
        rt.store
            .register_inbox_test_head("inventory-head", "opencode", "head")
            .unwrap();
        let recorded = rt
            .store
            .record_task(
                &RecordTaskInput {
                    background_task_id: "worker".into(),
                    parent_session_id: Some("head".into()),
                    agent: Some("mason".into()),
                    task_state: Some("running".into()),
                    status_snapshot: "running".into(),
                    owner_provider_id: Some("prov".into()),
                    worktree_json,
                    ..Default::default()
                },
                1_000,
            )
            .unwrap();
        rt.store
            .set_task_session("worker", "session", recorded.row_version, 1_001)
            .unwrap();
        *rt.work.dispatch_outcome_override.lock().unwrap() = Some(DispatchOutcome::Result {
            result_json: "{}".into(),
        });
        (Arc::new(rt), port)
    }

    fn declaration() -> Value {
        json!({"status":"completed", "changed_files":[], "commit_sha":"", "verified":[], "notes":[],
            "confidence":null, "least_confident":[], "mutation_evidence":[],
            "scope":{"owner":"untrusted", "ref":"caller-scope", "epoch":999}})
    }

    fn messages(number: i64) -> Vec<CanonicalMessage> {
        report_messages(number, declaration())
    }

    fn report_messages(number: i64, report: Value) -> Vec<CanonicalMessage> {
        vec![CanonicalMessage {
            notice: false,
            message_id: Some(format!("report-{number}")),
            role: "assistant".into(),
            parts: vec![CanonicalPart::Text {
                text: format!(
                    "<alfonso_background_result>\n{report}\n</alfonso_background_result>"
                ),
            }],
            created_at: 2_000 + number,
            completed_at: Some(2_000 + number),
            seq: None,
            is_compaction: false,
            error: None,
        }]
    }

    fn submit(rt: &ManagerRuntime, number: i64) {
        let task = rt.store.get_task("worker").unwrap().unwrap();
        let mut state = parse_llm_runner_run_state(&task);
        let run = format!("run-{number}");
        state.latest_run_id = Some(run.clone());
        state.mason_run_anchors.insert(run.clone(), 1_000);
        state.mason_submissions.insert(run.clone(), crate::finalization_contract::MasonSubmission {
            run_id: run, started_at: 1_000, snapshotted_at: 2_000 + number,
            report: json!({"mode":"submit_tool", "enforcement":"enforced", "validation":"passed", "value":declaration()}),
        });
        rt.store
            .set_task_substrate_run_json(
                "worker",
                Some(&serde_json::to_string(&state).unwrap()),
                2_000 + number,
            )
            .unwrap();
    }

    fn refused(check: ContractCheck) -> String {
        match check {
            ContractCheck::Failed {
                kind,
                nudge_text,
                refusal,
                counts_attempt,
            } => {
                assert_eq!(kind, FAILURE_KIND);
                assert!(
                    !counts_attempt,
                    "the command hold has its own bounded budget"
                );
                assert_eq!(refusal, nudge_text);
                assert!(nudge_text.starts_with("Your final report wasn't accepted"));
                for text in [
                    "bash-build-7",
                    "Build core",
                    "bash-test-8",
                    "Test completion gate",
                ] {
                    assert!(nudge_text.contains(text), "{nudge_text}");
                }
                nudge_text
            }
            _ => panic!("running commands must refuse the completion declaration"),
        }
    }

    #[tokio::test]
    async fn background_gate_refuses_structured_and_legacy_reports_with_stored_scope() {
        for structured in [false, true] {
            let (rt, port) = fixture(Port::new(Ok(running())));
            let messages = if structured {
                submit(&rt, 1);
                vec![]
            } else {
                messages(1)
            };
            refused(
                rt.work
                    .check_finalization_contract(rt.work_context().ports, "session", &messages)
                    .await,
            );
            assert_eq!(
                rt.store
                    .get_task("worker")
                    .unwrap()
                    .unwrap()
                    .task_state
                    .as_deref(),
                Some("running")
            );
            assert!(rt.store.get_result("worker").unwrap().is_none());
            let stored = rt.store.session_scope_for_task("worker").unwrap().unwrap();
            let calls = port.calls.lock().unwrap();
            assert_eq!(
                calls.as_slice(),
                &[(
                    "command-inventory".into(),
                    json!({"op":"scope.background_tasks", "params":{"scope":{
                        "owner":{"kind":"reserved", "module_id":prefrontal_core::MODULE_ID}, "ref":stored.scope_ref, "epoch":stored.scope_epoch
                    }}})
                )]
            );
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn mason_terminal_gate_observes_git_only_when_required() {
        use prefrontal_test_support::{current_test_exe, stable_executable_dir, ScratchDir};

        const SPY_ROOT: &str = "PREFRONTAL_MASON_GIT_SPY";
        let Some(root) = std::env::var_os(SPY_ROOT).map(PathBuf::from) else {
            // Give the Git spy its own PATH and TMPDIR; Git subprocesses inherit both.
            let scratch = ScratchDir::new("mason-terminal-git-spy");
            let root = scratch.path().canonicalize().unwrap();
            let bin = stable_executable_dir(&[(
                "git",
                br#"#!/bin/sh
if [ "$PWD" = "$TMPDIR/checkout" ]; then
    case "$*" in
        *"rev-parse HEAD") echo head >> "$TMPDIR/calls" ;;
        *"status --porcelain --untracked-files=all") echo status >> "$TMPDIR/calls" ;;
    esac
fi
PATH="${PATH#*:}" exec git "$@"
"#,
            )]);
            let path = std::env::var_os("PATH").unwrap();
            let path =
                std::env::join_paths(std::iter::once(bin).chain(std::env::split_paths(&path)))
                    .unwrap();
            let output = std::process::Command::new(current_test_exe().unwrap())
                .args([
                    "--exact",
                    std::thread::current().name().unwrap(),
                    "--nocapture",
                ])
                .env(SPY_ROOT, &root)
                .env("TMPDIR", root)
                .env("PATH", path)
                .output()
                .unwrap();
            let stdout = String::from_utf8_lossy(&output.stdout);
            assert!(
                output.status.success() && stdout.contains("1 passed"),
                "{stdout}\n{}",
                String::from_utf8_lossy(&output.stderr)
            );
            return;
        };

        let checkout = root.join("checkout");
        std::fs::create_dir(&checkout).unwrap();
        let git = |args: &[&str]| {
            let output = prefrontal_process::native_git_command()
                .current_dir(&checkout)
                .args(["-c", "user.name=Test", "-c", "user.email=test@example.test"])
                .args(args)
                .output()
                .unwrap();
            assert!(output.status.success(), "{output:?}");
            String::from_utf8(output.stdout).unwrap().trim().to_owned()
        };
        git(&["init", "-q", "-b", "worker"]);
        git(&["commit", "-q", "--allow-empty", "-m", "base"]);
        let base = git(&["rev-parse", "HEAD"]);
        std::fs::write(checkout.join("dirty.txt"), "not committed\n").unwrap();
        let calls = root.join("calls");

        for (case, status, base_sha) in [
            ("missing", None, base.as_str()),
            ("blocked", Some("blocked"), base.as_str()),
            ("failed", Some("failed"), base.as_str()),
            ("empty base", Some("completed"), ""),
            ("dirty", Some("completed"), base.as_str()),
        ] {
            let worktree = json!({
                "path": checkout, "repoRoot": checkout, "branch": "worker", "baseSha": base_sha,
            });
            let (rt, port) =
                fixture_with_worktree(Port::new(Ok(running())), Some(worktree.to_string()));
            let messages = status.map_or_else(Vec::new, |status| {
                let mut report = declaration();
                report["status"] = json!(status);
                if case == "dirty" {
                    report["changed_files"] = json!(["dirty.txt"]);
                    report["commit_sha"] = json!(base);
                }
                report_messages(1, report)
            });
            std::fs::write(&calls, "").unwrap();
            let check = rt
                .work
                .check_finalization_contract(rt.work_context().ports, "session", &messages)
                .await;
            let expected_git = if case == "dirty" {
                "head\nstatus\n"
            } else {
                ""
            };
            assert_eq!(
                std::fs::read_to_string(&calls).unwrap(),
                expected_git,
                "Git calls for {case}"
            );
            let expected_refusal = match case {
                "missing" => (
                    "missing_contract",
                    "missing_contract: no <alfonso_background_result> block was found in this run's replies",
                    "Why it was refused: no <alfonso_background_result> block was found in your replies for this run.",
                ),
                "dirty" => (
                    "worktree_dirty",
                    "worktree_dirty: declared paths are uncommitted: ?? dirty.txt",
                    "Dirty entries from the worktree right now:\n```text\n?? dirty.txt\n```",
                ),
                _ => {
                    refused(check);
                    assert_eq!(port.calls.lock().unwrap().len(), 1, "inventory calls for {case}");
                    continue;
                }
            };
            let ContractCheck::Failed {
                kind,
                nudge_text,
                refusal,
                counts_attempt,
            } = check
            else {
                panic!("expected a contract refusal for {case}");
            };
            assert_eq!(kind, expected_refusal.0);
            assert_eq!(refusal, expected_refusal.1);
            assert!(nudge_text.contains(expected_refusal.2), "{nudge_text}");
            assert!(
                counts_attempt,
                "the {case} refusal consumes a nudge attempt"
            );
            assert!(
                port.calls.lock().unwrap().is_empty(),
                "inventory calls for {case}"
            );
        }
    }

    #[tokio::test]
    async fn background_gate_accepts_empty_incomplete_errors_and_missing_provider_once() {
        let cases = [
            (
                Port::new(Ok(ok(json!({"complete":true, "running":[]})))),
                None,
            ),
            (
                Port::new(Ok(ok(
                    json!({"complete":false, "reason":"inventory unavailable"}),
                ))),
                Some("incomplete"),
            ),
            (
                Port::new(Err("owner call refused".into())),
                Some("call_error"),
            ),
            (
                Port::new(Ok(json!({"op":"scope.background_tasks", "status":"error",
                    "data":{"code":"scope_owner_mismatch", "message":"scope.background_tasks requires the scope's owner"}}))),
                Some("refused"),
            ),
            (
                Port::new(Ok(json!({"complete":true, "running":[]}))),
                Some("invalid_reply"),
            ),
            (
                Port {
                    modules: Err("daemon unavailable".into()),
                    ..Port::new(Ok(running()))
                },
                Some("catalog_error"),
            ),
            (
                Port {
                    modules: Ok(vec![
                        json!({"module_id":"aft", "capabilities":{"provides":["tool-provider/v1"]}}),
                    ]),
                    ..Port::new(Ok(running()))
                },
                Some("no_provider"),
            ),
        ];
        for (port, reason) in cases {
            let (rt, port) = fixture(port);
            for _ in 0..2 {
                assert!(matches!(
                    rt.work
                        .check_finalization_contract(
                            rt.work_context().ports,
                            "session",
                            &messages(1)
                        )
                        .await,
                    ContractCheck::Satisfied
                ));
            }
            let logs = rt.background_completion.logged.lock().unwrap();
            assert_eq!(logs.len(), usize::from(reason.is_some()));
            if let Some(reason) = reason {
                assert!(logs.iter().any(|(_, _, kind)| *kind == reason));
            }
            if reason == Some("no_provider") || reason == Some("catalog_error") {
                assert!(port.calls.lock().unwrap().is_empty());
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn background_gate_memoizes_empty_or_missing_inventory_for_sixty_seconds() {
        for reply in [
            empty(),
            ok(json!({"complete":false, "reason":"store_read_failed"})),
        ] {
            let (rt, port) = fixture(Port::new(Ok(reply)));
            let first_report = messages(1);
            let check_first_report = || {
                rt.work.check_finalization_contract(
                    rt.work_context().ports,
                    "session",
                    &first_report,
                )
            };
            let assert_outcome = |check| assert!(matches!(check, ContractCheck::Satisfied));

            let (first, concurrent) = tokio::join!(check_first_report(), check_first_report());
            assert_outcome(first);
            assert_outcome(concurrent);
            assert_eq!(port.calls.lock().unwrap().len(), 1);

            tokio::time::advance(Duration::from_secs(59)).await;
            assert_outcome(check_first_report().await);
            assert_eq!(port.calls.lock().unwrap().len(), 1);

            assert_outcome(
                rt.work
                    .check_finalization_contract(rt.work_context().ports, "session", &messages(2))
                    .await,
            );
            assert_eq!(port.calls.lock().unwrap().len(), 2);

            tokio::time::advance(Duration::from_secs(1)).await;
            assert_outcome(check_first_report().await);
            assert_eq!(port.calls.lock().unwrap().len(), 3);

            let task = rt.store.get_task("worker").unwrap().unwrap();
            rt.store
                .update_task_state(
                    "worker",
                    &TaskStateUpdate {
                        started_at: Some(1_500),
                        ..Default::default()
                    },
                    task.row_version,
                    3_000,
                )
                .unwrap();
            assert_outcome(check_first_report().await);
            assert_eq!(port.calls.lock().unwrap().len(), 4);
        }
    }

    fn empty() -> Value {
        ok(json!({"complete":true, "running":[]}))
    }

    #[tokio::test(start_paused = true)]
    async fn background_gate_rechecks_same_report_after_running_inventory_expires() {
        let (rt, port) = fixture(Port::new(Ok(running())));
        let report = messages(1);
        let check = || {
            rt.work
                .check_finalization_contract(rt.work_context().ports, "session", &report)
        };

        refused(check().await);
        let progress_after_first_refusal =
            rt.store.get_task("worker").unwrap().unwrap().progress_json;

        tokio::time::advance(Duration::from_secs(4)).await;
        refused(check().await);
        assert_eq!(port.calls.lock().unwrap().len(), 1);

        tokio::time::advance(Duration::from_secs(1)).await;
        let (first, concurrent) = tokio::join!(check(), check());
        refused(first);
        refused(concurrent);
        assert_eq!(port.calls.lock().unwrap().len(), 2);
        assert_eq!(
            rt.store.get_task("worker").unwrap().unwrap().progress_json,
            progress_after_first_refusal,
        );

        *port.reply.lock().unwrap() = Ok(empty());
        tokio::time::advance(Duration::from_secs(5)).await;
        assert!(matches!(check().await, ContractCheck::Satisfied));
        assert_eq!(port.calls.lock().unwrap().len(), 3);
    }

    #[tokio::test(start_paused = true)]
    async fn background_gate_timeout_bounds_discovery_and_call_together() {
        let (rt, port) = fixture(Port {
            catalog_delay: Duration::from_secs(2),
            call_delay: Duration::from_secs(2),
            ..Port::new(Ok(running()))
        });
        let started = tokio::time::Instant::now();
        assert!(matches!(
            rt.work
                .check_finalization_contract(rt.work_context().ports, "session", &messages(1))
                .await,
            ContractCheck::Satisfied
        ));
        assert_eq!(started.elapsed(), TIMEOUT);
        assert_eq!(port.calls.lock().unwrap().len(), 1);
        assert!(rt
            .background_completion
            .logged
            .lock()
            .unwrap()
            .iter()
            .any(|(_, _, kind)| *kind == "timeout"));
    }

    #[tokio::test]
    async fn background_gate_accepts_third_distinct_report_not_third_poll_and_resets_on_revival() {
        for structured in [false, true] {
            let (rt, _) = fixture(Port::new(Ok(running())));
            for number in 1..=3 {
                let messages = if structured {
                    submit(&rt, number);
                    vec![]
                } else {
                    messages(number)
                };
                for _ in 0..3 {
                    let check = rt
                        .work
                        .check_finalization_contract(rt.work_context().ports, "session", &messages)
                        .await;
                    if number <= 2 {
                        refused(check);
                    } else {
                        assert!(matches!(check, ContractCheck::Satisfied));
                    }
                }
            }
            assert!(rt
                .background_completion
                .logged
                .lock()
                .unwrap()
                .iter()
                .any(|(_, _, kind)| *kind == "refusal_limit"));
            let task = rt.store.get_task("worker").unwrap().unwrap();
            rt.store
                .update_task_state(
                    "worker",
                    &TaskStateUpdate {
                        started_at: Some(2_000),
                        ..Default::default()
                    },
                    task.row_version,
                    4_000,
                )
                .unwrap();
            refused(
                rt.work
                    .check_finalization_contract(rt.work_context().ports, "session", &messages(4))
                    .await,
            );
        }
    }

    #[tokio::test]
    async fn background_gate_reuses_contract_nudge_prompt_path() {
        let (rt, _) = fixture(Port::new(Ok(running())));
        let text = refused(
            rt.work
                .check_finalization_contract(rt.work_context().ports, "session", &messages(1))
                .await,
        );
        rt.work
            .drive_contract_stall_action(
                rt.work_context().ports,
                "session",
                "prov",
                0,
                None,
                Some(&text),
                Some(&text),
                now_ms(),
            )
            .await;
        let payload: String = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap().query_row(
            "SELECT payload_json FROM effect_intent WHERE task_id='worker' AND effect_id LIKE 'contract-nudge-%'",
            [], |row| row.get(0),
        ).unwrap();
        assert!(
            payload.contains("bash-build-7")
                && payload.contains("Build core")
                && payload.contains("Your final report wasn't accepted"),
            "{payload}"
        );
        assert!(rt.store.get_result("worker").unwrap().is_none());
    }

    fn aft_sample(name: &str) -> Value {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../test-vectors/scope-background-tasks-v1")
            .join(name);
        serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap()
    }

    /// The provider's own serializer samples, copied into test-vectors/scope-background-tasks-v1:
    /// core sends the request shape the provider reads, and decodes each reply the way the gate needs.
    #[tokio::test]
    async fn background_gate_decodes_aft_scope_background_tasks_samples() {
        let (rt, port) = fixture(Port::new(Ok(aft_sample("running.response.json"))));
        match rt
            .work
            .check_finalization_contract(rt.work_context().ports, "session", &messages(1))
            .await
        {
            ContractCheck::Failed {
                kind, nudge_text, ..
            } => {
                assert_eq!(kind, FAILURE_KIND);
                assert!(
                    nudge_text.contains("- bash-0000000000000001: cargo test"),
                    "{nudge_text}"
                );
            }
            _ => panic!("AFT's running sample must refuse the report"),
        }
        let stored = rt.store.session_scope_for_task("worker").unwrap().unwrap();
        let mut expected = aft_sample("running.request.json");
        expected["params"]["scope"]["ref"] = json!(stored.scope_ref);
        expected["params"]["scope"]["epoch"] = json!(stored.scope_epoch);
        let owner = &mut expected["params"]["scope"]["owner"]["module_id"];
        assert!(owner
            .as_str()
            .is_some_and(prefrontal_core::identity::is_self));
        *owner = json!(prefrontal_core::MODULE_ID);
        assert_eq!(port.calls.lock().unwrap()[0].1, expected);

        for (name, logged) in [
            ("empty.response.json", None),
            ("incomplete.response.json", Some("incomplete")),
            ("refused.response.json", Some("refused")),
        ] {
            let (rt, _) = fixture(Port::new(Ok(aft_sample(name))));
            assert!(
                matches!(
                    rt.work
                        .check_finalization_contract(
                            rt.work_context().ports,
                            "session",
                            &messages(1)
                        )
                        .await,
                    ContractCheck::Satisfied
                ),
                "{name}"
            );
            let logs = rt.background_completion.logged.lock().unwrap();
            assert_eq!(
                logs.iter().map(|(_, _, kind)| *kind).collect::<Vec<_>>(),
                logged.into_iter().collect::<Vec<_>>(),
                "{name}"
            );
        }
    }

    #[tokio::test]
    async fn background_gate_refuses_commands_named_by_an_incomplete_inventory() {
        let (rt, _) = fixture(Port::new(Ok(ok(
            json!({"complete":false, "reason":"budget_exhausted",
            "running":[{"task_id":"bash-build-7", "title":"Build core", "command":"masked", "started_at_ms":1234}]}),
        ))));
        match rt
            .work
            .check_finalization_contract(rt.work_context().ports, "session", &messages(1))
            .await
        {
            ContractCheck::Failed { nudge_text, .. } => {
                assert!(
                    nudge_text.contains("- bash-build-7: Build core"),
                    "{nudge_text}"
                )
            }
            _ => panic!("a command an incomplete inventory names is still running"),
        }
    }
}
