use super::*;

use crate::{bind_identity_tests::initialized_handler_at, desktop_operator_vectors::exchange};
use prefrontal_base::fetch_plan::{
    module_hooks::HookPolicy,
    preflight::{ManifestCache, PreflightError, PreflightPort, Preflighter, StepDeclaration},
};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    future::Future,
    path::{Path, PathBuf},
    pin::Pin,
};
use subc_client_rs::{test_support::ModuleHarness, RouteHandle};
use subc_protocol::{scope::ScopeStamp, BindIdentity, FrameType, Principal};

const NOW: i64 = 1_800_000_000_000;
const CONTEXT: &str = "session-context-fixture";
const EDITOR: &str = "repository-tools-fixture";
const SEARCH: &str = "search-tools-fixture";

#[derive(Default)]
struct Fixture {
    sent: Mutex<Vec<Value>>,
    cleanup: Mutex<Vec<&'static str>>,
    erase_samples: Mutex<std::collections::VecDeque<EraseSample>>,
    lose_first_reply: std::sync::atomic::AtomicBool,
    /// What the runner answers to the next first message, instead of taking it.
    first_send_error: Mutex<Option<FirstSendError>>,
    /// What the runner says became of the first send, one for each time it's asked.
    fates: Mutex<std::collections::VecDeque<SendFate>>,
    /// Every `session.refresh` that reached the runner.
    changes: Mutex<Vec<Value>>,
    /// What the runner answers to the next ones, instead of taking them.
    change_answers: Mutex<std::collections::VecDeque<Result<Value, subc_client_rs::CallError>>>,
    model_reads: Mutex<Vec<(String, Value)>>,
    model_read_answers: Mutex<std::collections::VecDeque<Reply>>,
    /// What the runner says became of a change, one for each time it's asked.
    change_fates: Mutex<std::collections::VecDeque<ChangeFate>>,
    /// The model of the runner's session, and the number of its last change.
    runner_model: Mutex<Option<(u64, ModelRef)>>,
    /// How many milliseconds have passed since `NOW`.
    passed_ms: std::sync::atomic::AtomicI64,
    picked_unavailable: std::sync::atomic::AtomicBool,
    /// Both tool providers answer for their selected tools only once both are asked.
    asked_together: Option<tokio::sync::Barrier>,
    reject_backup: bool,
    omit_editor: bool,
    omit_keep: bool,
    /// A tool that the editor lists, but leaves out when it's asked for its
    /// selected tools.
    withheld: Mutex<Option<&'static str>>,
    /// The runner doesn't list the role that a plan's compaction needs.
    runner_cannot_compact: bool,
    /// The one module that isn't CortexKit's own on this computer.
    hook_module: Mutex<Option<HookModule>>,
    /// What Chat Views answers to the next requests to forget the chat. After them it does.
    views_answers: Mutex<std::collections::VecDeque<Result<Value, subc_client_rs::CallError>>>,
    /// The last of those requests.
    forgotten: Mutex<Value>,
    hold_erase: Option<tokio::sync::Notify>,
    scope_release_file: Option<PathBuf>,
}

/// A module that masks keys in what the model reads.
#[derive(Clone, Copy)]
struct HookModule {
    state: &'static str,
    allowed: bool,
    answers: Answers,
}

#[derive(Clone, Copy)]
enum Answers {
    Nothing,
    ItsHooks,
    /// Its hooks, and that it needs a group which the runner doesn't declare.
    NeedsAGroup,
    /// Something that isn't a declaration.
    Unusable,
}

const GUARD: &str = "key-guard";

impl HookModule {
    fn hooks() -> Value {
        json!([{"hook":"pre_user","ops":["replace"]},{"hook":"post_tool","ops":["replace"]}])
    }

    fn entry(&self) -> Value {
        json!({"module_id":GUARD,"state":self.state,"nonce_verified":true,"hooks":Self::hooks(),
            "configured_enabled":self.state != "disabled",
            "capabilities":{"provides":["step-transform-provider/v2"]}})
    }

    fn policy(&self) -> HookPolicy {
        use prefrontal_core_store::module_hook_permission::{HookAnswer, ModuleHookPermission};
        let saved = ModuleHookPermission {
            module_id: GUARD.into(),
            allowed: self.allowed.then(|| HookAnswer {
                hooks: Self::hooks().to_string(),
                at_ms: 1,
                card_id: None,
            }),
            ..Default::default()
        };
        let catalog = prefrontal_base::catalog_follower::RawCatalog {
            modules: vec![self.entry()],
            complete: Some(true),
        };
        HookPolicy::new(vec![saved], &catalog)
    }
}

type CatalogReply<'a> = Pin<Box<dyn Future<Output = Result<Value, PreflightError>> + Send + 'a>>;

impl PreflightPort for &Fixture {
    fn catalog<'a>(&'a self, module: &'a str, _: &'a Path, request: Value) -> CatalogReply<'a> {
        Box::pin(async move {
            let tools: &[(&str, &str)] = match module {
                CONTEXT => {
                    assert_eq!(request["preset"], "session");
                    if self.omit_keep {
                        &[("ctx_expand", "")]
                    } else {
                        &[
                            ("ctx_keep", ""),
                            ("ctx_reduce", ""),
                            ("ctx_expand", ""),
                            ("ctx_memory", ""),
                        ]
                    }
                }
                EDITOR => &[
                    ("read", "code.read/v1"),
                    ("edit", "code.edit/v1"),
                    ("new_semantic_search", "code.search/v1"),
                    ("outline", "code.outline/v1"),
                    ("glob", "code.files/v1"),
                    ("inspect", "code.diagnostics/v1"),
                    ("bash", "shell.exec/v1"),
                    ("other_tool", "browser.use/v1"),
                ],
                SEARCH => &[
                    ("web_search", "web.search/v1"),
                    ("code_search", "code.search.public/v1"),
                    ("other_tool", "browser.use/v1"),
                ],
                _ => panic!("unexpected provider {module}"),
            };
            let selected = request["params"]["tools"].as_array();
            let together = self.asked_together.as_ref();
            if let Some(both) = together.filter(|_| selected.is_some() && module != CONTEXT) {
                both.wait().await;
                if module == EDITOR {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            }
            let withheld = selected.and(*self.withheld.lock().unwrap());
            let tools: Vec<_> = tools
                .iter()
                .filter(|(name, _)| selected.is_none_or(|names| names.contains(&json!(name))))
                .filter(|(name, _)| withheld != Some(*name))
                .map(|(name, tag)| {
                    if tag.is_empty() {
                        json!({"name":name})
                    } else {
                        json!({"name":name,"capabilities":[tag]})
                    }
                })
                .collect();
            let mut answer = json!({"tools":tools});
            if module == EDITOR && request.get("preset").is_none() {
                assert!(selected.is_none());
                answer["presets"] = json!(["head"]);
            }
            Ok(answer)
        })
    }

    fn step_declaration<'a>(
        &'a self,
        module: &'a str,
        _: &'a Path,
        preset: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<StepDeclaration, PreflightError>> + Send + 'a>> {
        Box::pin(async move {
            assert_eq!((module, preset), (GUARD, "head"));
            let answers = self.hook_module.lock().unwrap().unwrap().answers;
            if let Answers::Unusable = answers {
                return Ok(json!({"hooks":[]}).into());
            }
            if let Answers::ItsHooks | Answers::NeedsAGroup = answers {
                let mut declared = StepDeclaration::from(json!({"subscriptions":[
                    {"hook":"pre_user","ops":["replace"],"on_unavailable":"refuse","budget_ms":900},
                    {"hook":"post_tool","ops":["replace"],"reads_structured":true,
                        "on_unavailable":"refuse","budget_ms":900},
                    {"hook":"post_assistant","ops":["append"],"on_unavailable":"pass","budget_ms":900},
                ]}));
                if let Answers::NeedsAGroup = answers {
                    declared.runner_groups = vec!["delivery_order".into(), "example_group".into()];
                }
                return Ok(declared);
            }
            Err(live::hook_request_error(
                module,
                "transform.declare",
                subc_client_rs::CallError::NotSent("route closed".into()),
            ))
        })
    }

    fn describe<'a>(&'a self, module: &'a str, _: &'a Path) -> CatalogReply<'a> {
        Box::pin(async move {
            use cortexkit_role_llm_runner::delivery_order::{
                template_digest, PlanSender, Template,
            };
            use cortexkit_role_tool_provider as role;
            let mut description = json!({"majors":[{"version":role::PROVIDES,"ops":["role.describe","tool.catalog"],"stability":"alpha"}],
                "implementation_version":"fixture","capabilities":[role::CATALOG_TOOLS,role::CATALOG_DIRECT]});
            if module == CONTEXT {
                let full = Template::new(
                    "context.full.v1",
                    "This chat is nearly full.",
                    Default::default(),
                );
                description["reminder_templates"] = json!({
                    "templates": [{"id":full.id,"digest":template_digest(&full),"delivery":["tool_result"]}],
                    "sender": PlanSender::new(CONTEXT).with_templates(vec![full]),
                });
            }
            Ok(description)
        })
    }
}

struct EraseSample(&'static str);

impl EraseSample {
    fn read(&self, row: &StoredSession) -> Result<(), ErrorBody> {
        let sample: Value = serde_json::from_str(self.0).unwrap();
        let mut sample_row = row.clone();
        sample_row.session = sample["request"]["params"]["session"]
            .as_str()
            .unwrap()
            .into();
        assert_eq!(live::erase_request(&sample_row), sample["request"]);
        live::read_erase(Ok(sample["response"].clone()))
    }
}

const ERASED: &str = include_str!("../../../../test-vectors/mc-chat-erase-v1/erased.json");
const ABSENT: &str = include_str!("../../../../test-vectors/mc-chat-erase-v1/absent.json");
const CHAT_LIVE: &str = include_str!("../../../../test-vectors/mc-chat-erase-v1/chat_live.json");
const NOT_A_SESSION: &str =
    include_str!("../../../../test-vectors/mc-chat-erase-v1/not_a_session.json");

#[subc_client_rs::async_trait]
impl SessionPort for Fixture {
    fn now_ms(&self) -> i64 {
        NOW + self.passed_ms.load(std::sync::atomic::Ordering::Relaxed)
    }

    fn computer(&self, _: &AlfonsoCoreStore) -> Result<Value, ErrorBody> {
        Ok(json!({"id":"example-computer","name":"Example Computer"}))
    }

    async fn resolve_open(
        &self,
        store: &AlfonsoCoreStore,
        key: &str,
        request: &Open,
    ) -> Result<StoredSession, ErrorBody> {
        let allowed: &[&str] = match request.project_id.as_deref() {
            Some("proj_example") => &["/Projects/Example"],
            Some("proj_two_roots") => &["/Projects/Example", "/Projects/Second"],
            Some("proj_no_folder") => return Err(refusal("session_needs_folder")),
            None => &[],
            _ => return Err(refusal("project_not_found")),
        };
        let folder = match (request.project_id.as_deref(), request.folder.as_deref()) {
            (Some(_), folder) => {
                let folder = folder.unwrap_or(allowed[0]);
                if !allowed.contains(&folder) {
                    return Err(refusal("folder_not_approved"));
                }
                Some(folder.to_owned())
            }
            (None, Some(folder)) => {
                if self
                    .picked_unavailable
                    .swap(false, std::sync::atomic::Ordering::Relaxed)
                {
                    return Err(refusal("folder_unavailable"));
                }
                Some(picked_folder::resolve(folder).await?)
            }
            (None, None) => None,
        };
        if request.host.runner == "unavailable" {
            return Err(refusal("host_unavailable"));
        }
        if request.model.provider != "example" || request.model.model != "example-model" {
            return Err(refusal("model_unavailable"));
        }
        let short = request
            .persona
            .strip_prefix("@cortexkit/persona-session-")
            .unwrap_or("fixture")
            .replace('-', "_");
        let (id, session, scope) = if key == "open-spend-check" {
            // Each reservation gets fresh identifiers: the store won't let
            // a later chat reuse a retired session name.
            let n = self.sent.lock().unwrap().len();
            (
                format!("qs_spend_check_{n}"),
                format!("quick-session-spend-check-{n}"),
                format!("{n:032x}"),
            )
        } else if key == "open-folder" {
            // The folder case needs its own row so the earlier list pages keep
            // their recorded bytes. It uses the code persona with a distinct id.
            (
                "qs_folder".to_string(),
                "quick-session-folder".to_string(),
                format!("{:032x}", 4),
            )
        } else if request.project_id.is_some()
            && matches!(
                request.persona.as_str(),
                SESSION_CHAT | SESSION_CODE | SESSION_WEB
            )
        {
            (
                format!("qs_{short}"),
                format!("quick-session-{short}"),
                format!(
                    "{:032x}",
                    match request.persona.as_str() {
                        SESSION_CHAT => 1,
                        SESSION_CODE => 2,
                        SESSION_WEB => 3,
                        _ => unreachable!(),
                    }
                ),
            )
        } else {
            let scope = format!("{:x}", Sha256::digest(key.as_bytes()));
            (
                format!("qs_{key}"),
                format!("quick-session-{key}"),
                scope[..32].into(),
            )
        };
        let own_folder = folder.is_none();
        let folder = match folder {
            Some(folder) => folder,
            None => own_folder::spelling(store, &id)?,
        };
        Ok(StoredSession {
            id,
            project_id: request.project_id.clone(),
            folder,
            own_folder,
            persona: request.persona.clone(),
            persona_version: String::new(),
            persona_incarnation: String::new(),
            persona_revision_json: String::new(),
            persona_templates_json: String::new(),
            title: request.title.clone(),
            person_title: None,
            model_provider: request.model.provider.clone(),
            model_id: request.model.model.clone(),
            model_variant: request.model.variant.clone(),
            model_service_tier: request.model.service_tier.as_ref().map(|tier| {
                serde_json::to_value(tier)
                    .expect("fixture service tier serializes")
                    .as_str()
                    .expect("service tier serializes as a string")
                    .to_owned()
            }),
            runner: request.host.runner.clone(),
            harness: request.host.harness.clone(),
            session,
            scope,
            scope_epoch: 1,
            restore_folder: None,
            created_at_ms: NOW,
            open_request_key: key.into(),
            context_provider: None,
            last_activity_at_ms: None,
            last_turn_failed: None,
        })
    }

    async fn offered(&self, row: &StoredSession) -> Result<(), ErrorBody> {
        match (row.model_provider.as_str(), row.model_id.as_str()) {
            ("example", "example-model" | "second-model") => Ok(()),
            _ => Err(refusal("model_unavailable")),
        }
    }

    async fn model_change_read(&self, _: &StoredSession, method: &str, params: Value) -> Reply {
        self.model_reads
            .lock()
            .unwrap()
            .push((method.into(), params));
        self.model_read_answers
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected model read")
    }

    async fn change(
        &self,
        row: &StoredSession,
        params: Value,
    ) -> Result<Option<String>, super::model::ChangeError> {
        // The contract's own strict reader.
        let request: cortexkit_role_llm_runner::session_change::RefreshRequest =
            serde_json::from_value(params.clone()).unwrap();
        assert_eq!(request.policy, "immediately");
        assert_eq!(request.plan["compaction_item"]["provider"], CONTEXT);
        self.changes.lock().unwrap().push(params.clone());
        let answer = self.change_answers.lock().unwrap().pop_front();
        let answer = answer.unwrap_or_else(|| {
            Ok(json!({"result":{"accepted_generation":request.generation,
                "pending":{"generation":request.generation,"policy":"immediately"},
                "run_in_progress":false,"applies_from_next_run":true}}))
        });
        live::read_change(row, &params["generation"], answer)
    }

    async fn session_model(&self, _: &StoredSession) -> Option<ModelRef> {
        let model = self.runner_model.lock().unwrap().clone();
        model.map(|(_, model)| model)
    }

    async fn change_fate(&self, _: &StoredSession, generation: u64) -> ChangeFate {
        if let Some((accepted, model)) = self.runner_model.lock().unwrap().clone() {
            return if accepted >= generation {
                ChangeFate::Taken(model)
            } else {
                ChangeFate::NotTaken
            };
        }
        let fate = self.change_fates.lock().unwrap().pop_front();
        fate.unwrap_or(ChangeFate::Unknown)
    }

    async fn prepare(&self, row: &StoredSession, needs: &[&str]) -> Result<Value, ErrorBody> {
        assert!(needs.is_empty() || needs == ["head_selection", "session_change"]);
        if row.own_folder {
            assert!(Path::new(&row.folder).is_dir());
        }
        let provider =
            |name: &str, role: &str| json!({"module_id":name,"capabilities":{"provides":[role]}});
        let also = |mut entry: Value, role: &str| {
            entry["capabilities"]["provides"]
                .as_array_mut()
                .unwrap()
                .push(json!(role));
            entry
        };
        let mut modules = vec![
            also(
                provider(CONTEXT, cortexkit_role_compaction::COMPACTION_PROVIDES),
                cortexkit_role_tool_provider::PROVIDES,
            ),
            provider("occipital", "app-server/v1"),
            provider(SEARCH, cortexkit_role_tool_provider::PROVIDES),
            provider(
                prefrontal_core::MODULE_ID,
                cortexkit_role_tool_provider::PROVIDES,
            ),
        ];
        if !self.runner_cannot_compact {
            modules.push(provider(
                &row.runner,
                cortexkit_role_compaction::COMPACTION_RUNNER_PROVIDES,
            ));
        }
        if !self.omit_editor {
            let mut editor = also(
                provider(EDITOR, cortexkit_role_tool_provider::PROVIDES),
                cortexkit_role_tool_provider::SESSION_NOTICES_V1,
            );
            editor["display_name"] = json!("Repository Tools");
            modules.push(editor);
        }
        let mut describe = json!({"capabilities":["delivery_order","app_readers","call_yield"]});
        let mut preflighter =
            Preflighter::new(Arc::new(ManifestCache::new()), self, "test-machine");
        let hook_module = *self.hook_module.lock().unwrap();
        if let Some(module) = hook_module {
            if module.state == "running" {
                modules.push(module.entry());
            }
            describe["step_hooks"] = json!(["pre_user", "post_tool"]);
            describe["capabilities"]
                .as_array_mut()
                .unwrap()
                .extend([json!("pre_user_replace"), json!("hook_structured")]);
            preflighter = preflighter.with_hook_policy(Arc::new(module.policy()));
        }
        let plan = plan::compose(preflighter, row, &modules, &describe).await?;
        let tools: std::collections::BTreeSet<&str> = plan["composition"]["providers"]
            .as_array()
            .unwrap()
            .iter()
            .flat_map(|item| item["tools"].as_array().into_iter().flatten())
            .filter_map(|tool| tool["name"].as_str())
            .collect();
        let mut expected = std::collections::BTreeSet::from(["ctx_keep"]);
        if matches!(row.persona.as_str(), SESSION_CODE | SESSION_WEB) {
            expected.extend(["ctx_reduce", "ctx_expand"]);
            if !self.omit_editor {
                expected.extend([
                    "bash",
                    "read",
                    "edit",
                    "new_semantic_search",
                    "outline",
                    "glob",
                    "inspect",
                ]);
            }
        }
        if row.persona == SESSION_WEB {
            expected.extend(["web_search", "code_search"]);
        }
        if row.persona == SESSION_READER {
            expected.extend(["ctx_reduce", "ctx_expand", "read"]);
        }
        assert_eq!(tools, expected);
        assert_eq!(plan["compaction_item"]["provider"], CONTEXT);
        assert_eq!(plan["model"], row_model(row).selection());
        if matches!(row.persona.as_str(), SESSION_CODE | SESSION_WEB) && !self.omit_editor {
            let editor = plan["tool_items"]
                .as_array()
                .unwrap()
                .iter()
                .find(|item| item["provider"] == EDITOR)
                .unwrap();
            assert_eq!(editor["preset"], "head");
        }
        assert_eq!(plan["compaction_item"]["preset"], "session");
        // Magic Context refuses a part with a parameter that only another part has,
        // and then the runner refuses the chat.
        assert_eq!(plan["compaction_item"]["params"], json!({}));
        let text = plan["system_text_items"].as_array().unwrap();
        let context = text
            .iter()
            .find(|item| item["provider"] == CONTEXT)
            .unwrap();
        assert_eq!(context["params"], json!({"compacting": true}));
        assert_eq!(plan["readers"], json!(["occipital"]));
        // The person writes through the app, the context provider warns of a full
        // chat, and the editor reports a finished background command.
        let senders = plan["senders"].as_array().unwrap();
        assert_eq!(senders[0]["module"], "occipital");
        assert_eq!(senders[0]["person"], true);
        assert_eq!(senders[1]["module"], CONTEXT);
        assert_eq!(senders[1]["templates"][0]["id"], "context.full.v1");
        assert!(senders[1].get("idle_start").is_none());
        let edits = matches!(
            row.persona.as_str(),
            SESSION_CODE | SESSION_WEB | SESSION_READER
        ) && !self.omit_editor;
        assert_eq!(senders.len(), if edits { 3 } else { 2 });
        if edits {
            assert_eq!(senders[2], json!({"module":EDITOR,"idle_start":true}));
        }
        assert!(plan["tool_items"]
            .as_array()
            .unwrap()
            .iter()
            .all(|item| item["provider"] != "prefrontal"));
        if row.persona == SESSION_CHAT {
            assert_eq!(
                plan["tool_items"][0]["params"]["tools"],
                json!(["ctx_keep"])
            );
            assert!(!plan.to_string().contains("ctx_reduce"));
        }
        Ok(plan)
    }

    async fn send(&self, row: &StoredSession, params: Value) -> Result<Value, FirstSendError> {
        assert_eq!(params["retention_policy"]["keep"], "forever");
        assert_eq!(params["client_message_id"], "message-example");
        assert_eq!(params["session_class"] == "head", row.runner == "broca");
        let backup = params["retention_policy"]["backup"] == true;
        self.sent.lock().unwrap().push(params);
        if let Some(error) = self.first_send_error.lock().unwrap().take() {
            return Err(error);
        }
        if self.reject_backup && backup {
            return Err(FirstSendError::BackupUnsupported);
        }
        if self
            .lose_first_reply
            .swap(false, std::sync::atomic::Ordering::Relaxed)
        {
            return Err(FirstSendError::Uncertain);
        }
        Ok(json!({"result":{"run_id":"run-example"}}))
    }

    async fn first_send_fate(&self, _: &StoredSession, send_id: &str) -> SendFate {
        assert_eq!(
            self.sent.lock().unwrap().last().unwrap()["send_id"],
            send_id
        );
        self.fates
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or(SendFate::Unknown)
    }

    async fn forget_views(&self, row: &StoredSession) -> Result<(), ErrorBody> {
        self.cleanup.lock().unwrap().push("chats.forget");
        *self.forgotten.lock().unwrap() = live::forget_request(row);
        let answer = self.views_answers.lock().unwrap().pop_front();
        live::read_forgotten(answer.unwrap_or_else(|| Ok(forgotten_answer("02-deleted"))))
    }

    async fn release_runner(&self, _: &StoredSession) -> Result<(), ErrorBody> {
        self.cleanup.lock().unwrap().push("session.release");
        Ok(())
    }

    async fn erase_context(&self, row: &StoredSession) -> Result<(), ErrorBody> {
        assert_eq!(row.context_provider.as_deref(), Some(CONTEXT));
        self.cleanup.lock().unwrap().push("chat.erase");
        if let Some(hold) = &self.hold_erase {
            hold.notified().await;
        }
        self.erase_samples
            .lock()
            .unwrap()
            .pop_front()
            .expect("erase fixture")
            .read(row)
    }

    async fn release_scope(&self) -> Result<(), ErrorBody> {
        if let Some(path) = &self.scope_release_file {
            assert_eq!(std::fs::read(path).unwrap(), b"created in chat");
        }
        self.cleanup.lock().unwrap().push("scope.release");
        Ok(())
    }
}

fn open(persona: &str) -> Value {
    let host = if persona == SESSION_WEB {
        json!({"runner":"thalamus-harness","harness":"opencode2"})
    } else {
        json!({"runner":"broca","harness":"broca"})
    };
    let slug = persona
        .strip_prefix("@cortexkit/persona-session-")
        .unwrap_or("fixture")
        .replace('-', "_");
    json!({"request_key":format!("open-{slug}"),"project_id":"proj_example","persona":persona,
           "model":{"provider":"example","model":"example-model"},"host":host,"message":{"text":"Hello","client_message_id":"message-example"}})
}

fn without_project(key: &str) -> Value {
    let mut params = open(SESSION_CHAT);
    params["request_key"] = json!(key);
    params.as_object_mut().unwrap().remove("project_id");
    params
}

fn picked_request(key: &str, folder: &Path) -> Value {
    let mut params = without_project(key);
    params["folder"] = json!(folder.to_str().unwrap());
    params
}

fn bind(channel: u16, harness: &str, module: &str) -> crate::RouteBindRequest {
    crate::RouteBindRequest::new(
        RouteHandle::detached(channel, 1),
        crate::RouteTarget::ManagementSurface {
            module_id: prefrontal_core::MODULE_ID.into(),
        },
        BindIdentity::new(harness, "example-install"),
    )
    .with_principal(Principal::Reserved {
        module_id: module.into(),
    })
}

const SESSION_ROOT: &str = "@cortexkit/persona-session";
const SESSION_CHAT: &str = "@cortexkit/persona-session-chat";
const SESSION_CODE: &str = "@cortexkit/persona-session-code";
const SESSION_WEB: &str = "@cortexkit/persona-session-code-web";
/// A persona that can't do its work without the editor's `read`.
const SESSION_READER: &str = "@example/persona-session-reader";
const ALFONSO: &str = "@example/persona-alfonso";

mod activity;
mod catalogs;
mod mandatory_tools;
mod model;
mod opens;
mod private_slots;
mod rename;
mod turn_failures;
mod workspaces;

fn catalog_pins(root: &Path) -> Vec<Value> {
    catalog_pins_with_web_prompt(root, "Fixture web.\n")
}

fn catalog_pins_with_web_prompt(root: &Path, web_prompt: &str) -> Vec<Value> {
    use prefrontal_core_module::persona_selection_test_support::package_pin;
    [
        (SESSION_ROOT, None, false, &[][..], "Fixture session root.\n"),
        (SESSION_CHAT, Some(SESSION_ROOT), true, &[][..], "Fixture chat.\n"),
        (SESSION_CODE, Some(SESSION_ROOT), true, &[
            "code.read/v1", "code.edit/v1", "code.search/v1", "code.outline/v1", "code.files/v1",
            "code.diagnostics/v1", "shell.exec/v1",
        ][..], "Fixture code.\n"),
        (SESSION_WEB, Some(SESSION_CODE), true, &["web.search/v1", "code.search.public/v1"][..], web_prompt),
        ("@cortexkit/persona-base", None, false, &[][..], "Fixture Alfonso root.\n"),
        (ALFONSO, Some("@cortexkit/persona-base"), true, &[][..], "Fixture Alfonso.\n"),
    ].into_iter().map(|(name, base, direct, tags, prompt)| {
        let caps: Vec<_> = tags.iter().map(|tag| json!({"capability":tag,"need":"recommended","delivery":"direct"})).collect();
        package_pin(root, json!({"schema":"ck-package/v1", "name":name, "version":"1.0.0", "kind":"persona",
            "summary":"A quick-session persona for tests.", "license":"MIT", "source":"https://example.test/personas",
            "requires":{"capabilities":[], "packages":base.map(|base| BTreeMap::from([(base,"=1.0.0")])).unwrap_or_default()},
            "body":{"prompt":"PROMPT.md","capabilities":caps,"skills":[],"flows":[]},
        }), base, prompt, direct)
    }).collect()
}

#[tokio::test]
async fn quick_sessions_catalog_roots_remain_hire_choices() {
    let (handler, scratch) = initialized_handler_at();
    let state = handler.state().unwrap();
    let root = scratch.as_path();
    let catalog = install_session_catalog(&state, root).await;
    let choices = prefrontal_base::agent_persona::choices(
        &state.store,
        &catalog.cache,
        &catalog.installed_packages(),
        json!({}),
    )
    .unwrap();
    let ids: Vec<_> = choices["choices"]
        .as_array()
        .unwrap()
        .iter()
        .map(|choice| choice["id"].as_str().unwrap())
        .collect();
    assert!(ids.contains(&ALFONSO), "{choices}");
    assert!(
        ids.contains(&SESSION_WEB),
        "installed session root is missing from hire choices: {choices}"
    );
}

#[tokio::test]
async fn quick_sessions_set_personas_rejects_wrong_count() {
    let (handler, root) = initialized_handler_at();
    let state = handler.state().unwrap();
    install_session_catalog(&state, &root).await;
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let desktop = module
        .bind_route(operator_app_authority::desktop_bind_request(
            1110,
            "ck-desktop",
            "example-install",
        ))
        .await;
    for personas in [
        vec![SESSION_CHAT, SESSION_CODE],
        vec![SESSION_CHAT, SESSION_CODE, SESSION_WEB, SESSION_CODE],
    ] {
        let reply = exchange(
            &mut module,
            desktop,
            &json!({}),
            "session.set_personas",
            json!({"personas":personas}),
        )
        .await;
        assert_eq!(reply["reply"]["code"], "invalid_params", "{reply}");
        assert!(reply["reply"]["detail"].is_null(), "{reply}");
        assert!(state.store.quick_session_personas().unwrap().is_none());
    }
    module.shutdown().await;
}

async fn install_session_catalog(state: &CoreState, root: &Path) -> Arc<CatalogConsumer> {
    prefrontal_core_module::persona_selection_test_support::publish_catalog(
        &state.manager,
        root,
        &catalog_pins(root),
    )
    .await
}

fn save_private_session_fixture(state: &CoreState) -> Value {
    state.manager.dispatch_persona_authoring(
        prefrontal_core_module::persona_authoring::SAVE,
        json!({"request_key":"private-session-vector", "slug":"private-session",
            "title":"Z private helper", "summary":"Private quick-session persona.",
            "prompt":"Review recent activity.", "capabilities":[],"skills":[],"flows":[],"options":[]}),
    ).unwrap()
}

async fn watch_event(module: &mut ModuleHarness, corr: u64) -> Value {
    let frame = tokio::time::timeout(Duration::from_secs(5), module.next_frame())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(frame.header.corr, corr);
    assert_eq!(frame.header.ty, FrameType::StreamData, "{frame:?}");
    serde_json::from_slice(&frame.body).unwrap()
}

fn assert_samples(set: &str, samples: BTreeMap<&str, Value>) {
    let root = std::env::var_os("QUICK_SESSION_VECTOR_OUT")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors"))
        .join(set);
    let update = std::env::var_os("UPDATE_QUICK_SESSION_VECTORS").is_some();
    if update {
        std::fs::create_dir_all(&root).unwrap();
    }
    let mut sums = String::new();
    for (name, value) in samples {
        let formatted = format!("{}\n", serde_json::to_string_pretty(&value).unwrap());
        if update {
            std::fs::write(root.join(name), &formatted).unwrap();
        } else {
            assert_eq!(
                std::fs::read_to_string(root.join(name)).unwrap(),
                formatted,
                "{name}"
            );
        }
        use std::fmt::Write;
        writeln!(&mut sums, "{:x}  {name}", Sha256::digest(formatted)).unwrap();
    }
    if update {
        std::fs::write(root.join("SHA256SUMS"), sums).unwrap();
    } else {
        assert_eq!(
            std::fs::read_to_string(root.join("SHA256SUMS")).unwrap(),
            sums
        );
    }
}

#[test]
fn a_session_without_a_title_takes_the_start_of_its_first_message() {
    for (text, title) in [
        ("What's 2x12+3?", "What's 2x12+3?"),
        (
            "\n  Why does\tthis   fail? \nIt worked before.",
            "Why does this fail?",
        ),
        (
            "Look at the test that fails on Windows, please, and tell me whether the path is wrong",
            "Look at the test that fails on Windows, please, and tell me…",
        ),
        (
            "Rename the three files in the folder beside this one, please, and say when done",
            "Rename the three files in the folder beside this one…",
        ),
        (&"字".repeat(61), &format!("{}…", "字".repeat(60))),
    ] {
        assert_eq!(title_from(text), title);
    }
}

#[tokio::test]
async fn quick_sessions_vectors_match_serving_handlers() {
    let (handler, root) = initialized_handler_at();
    let state = handler.state().unwrap();
    install_session_catalog(&state, &root).await;
    let fixture = Arc::new(Fixture {
        hold_erase: Some(tokio::sync::Notify::new()),
        ..Default::default()
    });
    fixture
        .erase_samples
        .lock()
        .unwrap()
        .push_back(EraseSample(ERASED));
    service(&state).fixture.set(fixture.clone()).ok().unwrap();
    let run_events = prefrontal_core_module::bus::run_events(&state.manager);
    service(&state).listen_for_runs(run_events, None);
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let desktop = module
        .bind_route(operator_app_authority::desktop_bind_request(
            1110,
            "ck-desktop",
            "example-install",
        ))
        .await;
    let paired = module
        .bind_route(bind(1111, "fed-app:example", "callosum"))
        .await;
    let reader = module
        .bind_route(bind(1112, "external-reader", "astrocyte"))
        .await;
    let paired_label =
        json!({"principal":"reserved:callosum","surface":"management","harness":"fed-app:example"});
    let local_label = json!({"principal":"direct","surface":"management","harness":"ck-desktop"});

    let watch_body = json!({"method":WATCH,"params":{}}).to_string().into_bytes();
    let watch = module.send_request(paired, watch_body.clone()).await;
    let baseline = watch_event(&mut module, watch).await;
    assert_eq!(baseline, json!({"version":0,"changed":[]}));

    let mut samples = BTreeMap::new();
    let chat = open(SESSION_CHAT);
    let first = exchange(&mut module, desktop, &local_label, OPEN, chat.clone()).await;
    assert_eq!(
        first["reply"]["result"]["session"]["open_request_key"], "open-chat",
        "{first}"
    );
    let change = module
        .observed_frames()
        .iter()
        .find(|frame| {
            frame.header.corr == watch
                && frame.header.ty == FrameType::StreamData
                && frame.body != baseline.to_string().into_bytes()
        })
        .and_then(|frame| serde_json::from_slice::<Value>(&frame.body).ok());
    let change = match change {
        Some(change) => change,
        None => watch_event(&mut module, watch).await,
    };
    assert_eq!(change, json!({"version":1,"changed":["qs_chat"]}));
    module.cancel_request(paired, watch).await;
    assert_eq!(
        module.read_reply(paired, watch).await.header.ty,
        FrameType::StreamEnd
    );
    samples.insert("open-chat.json", first.clone());

    let replay = exchange(&mut module, desktop, &local_label, OPEN, chat.clone()).await;
    assert_eq!(replay, first);
    assert_eq!(fixture.sent.lock().unwrap().len(), 1);

    for (name, persona) in [
        ("open-code.json", SESSION_CODE),
        ("open-code-web.json", SESSION_WEB),
    ] {
        let opened = exchange(&mut module, paired, &paired_label, OPEN, open(persona)).await;
        assert_eq!(
            opened["reply"]["result"]["session"]["persona"], persona,
            "{opened}"
        );
        samples.insert(name, opened);
    }

    let mut refusals = Vec::new();
    for (code, field, value) in [
        ("project_not_found", "project_id", json!("missing")),
        (
            "session_needs_folder",
            "project_id",
            json!("proj_no_folder"),
        ),
        ("folder_not_approved", "folder", json!("/Other")),
        (
            "persona_not_installed",
            "persona",
            json!("@example/missing"),
        ),
        ("not_a_session_persona", "persona", json!(ALFONSO)),
        (
            "host_unavailable",
            "host",
            json!({"runner":"unavailable","harness":"broca"}),
        ),
        (
            "model_unavailable",
            "model",
            json!({"provider":"example","model":"unavailable"}),
        ),
        (
            "session_parts_unsupported",
            "message",
            json!({"text":"Hello","client_message_id":"message-example","parts":[]}),
        ),
    ] {
        let mut params = chat.clone();
        params["request_key"] = json!(format!("refusal-{code}"));
        params[field] = value;
        let refused = exchange(&mut module, paired, &paired_label, OPEN, params).await;
        assert_eq!(refused["reply"]["code"], code, "{refused}");
        refusals.push(refused);
    }
    let disk = root.ancestors().last().unwrap().to_path_buf();
    for (code, folder, sample_path) in [
        (
            "folder_not_found",
            root.join("no-such-folder"),
            "/Projects/Missing",
        ),
        ("folder_too_broad", disk, "/"),
        (
            "folder_unavailable",
            root.join("unavailable"),
            "/Volumes/Unavailable/Project",
        ),
    ] {
        if code == "folder_unavailable" {
            fixture
                .picked_unavailable
                .store(true, std::sync::atomic::Ordering::Relaxed);
        }
        let key = format!("refusal-{code}");
        let mut refused = exchange(
            &mut module,
            paired,
            &paired_label,
            OPEN,
            picked_request(&key, &folder),
        )
        .await;
        assert_eq!(refused["reply"]["code"], code, "{refused}");
        assert!(state
            .store
            .pending_quick_session_open(&key)
            .unwrap()
            .is_none());
        refused["request"]["params"]["folder"] = json!(sample_path);
        refusals.push(refused);
    }
    assert!(!own_folder::root(&state.store)
        .unwrap()
        .join("quick-sessions")
        .exists());
    assert_eq!(fixture.sent.lock().unwrap().len(), 3);
    let mut different = chat;
    different["title"] = json!("A different title");
    let reused = exchange(&mut module, desktop, &local_label, OPEN, different).await;
    assert_eq!(reused["reply"]["code"], "request_key_reused", "{reused}");
    refusals.push(reused);
    // A module that the person allowed holds this one up, and trying again
    // doesn't help.
    for (answers, reason) in [
        (Answers::Unusable, "answer_unusable"),
        (Answers::NeedsAGroup, "runner_lacks_group"),
    ] {
        *fixture.hook_module.lock().unwrap() = Some(HookModule {
            state: "running",
            allowed: true,
            answers,
        });
        let request = picked_request(&format!("refusal-{reason}"), &root);
        let mut refused = exchange(&mut module, paired, &paired_label, OPEN, request).await;
        assert_eq!(refused["reply"]["detail"]["reason"], reason, "{refused}");
        refused["request"]["params"]["folder"] = json!("/Projects/Example");
        refusals.push(refused);
    }
    *fixture.hook_module.lock().unwrap() = None;

    // One session works, one is idle again, and no event told of the third.
    let code = |kind, seq| activity::broca_event("quick-session-code", kind, "epoch", seq);
    for (event, at_ms) in [
        (code("run.started", 3), NOW + 1_000),
        (code("run.ended", 9), NOW + 61_000),
        (
            activity::turn_event("quick-session-code_web", "turn_started", 4_096),
            NOW + 90_000,
        ),
    ] {
        activity::deliver(run_events, &event, at_ms).await;
    }
    let list = exchange(
        &mut module,
        paired,
        &paired_label,
        LIST,
        json!({"project_id":"proj_example","limit":2}),
    )
    .await;
    let sessions = &list["reply"]["result"]["sessions"];
    assert_eq!(sessions[0]["id"], "qs_code_web", "{list}");
    assert_eq!(sessions[1]["id"], "qs_code");
    assert_eq!(sessions[0]["activity"], "working");
    assert_eq!(sessions[0]["last_activity_at_ms"], NOW + 90_000);
    assert_eq!(sessions[1]["activity"], "idle");
    assert_eq!(sessions[1]["last_activity_at_ms"], NOW + 61_000);
    let cursor = &list["reply"]["result"]["next_cursor"];
    let next = exchange(
        &mut module,
        paired,
        &paired_label,
        LIST,
        json!({"project_id":"proj_example","limit":2,"cursor":cursor}),
    )
    .await;
    assert_eq!(
        next["reply"]["result"]["sessions"][0]["id"], "qs_chat",
        "{next}"
    );
    for member in ["activity", "last_activity_at_ms"] {
        assert!(next["reply"]["result"]["sessions"][0].get(member).is_none());
    }
    // The last page carries no cursor at all, not a null cursor.
    assert!(
        !next["reply"]["result"]
            .as_object()
            .unwrap()
            .contains_key("next_cursor"),
        "{next}"
    );
    samples.insert("list.json", list);
    samples.insert("list-final-page.json", next);

    let row = state.store.quick_session("qs_chat").unwrap().unwrap();
    let scope = prefrontal_base::scope_owner::quick_sessions::quick_session_scope(&row);
    let runner = Principal::Reserved {
        module_id: row.runner.clone(),
    };
    assert!(scope
        .carriers
        .iter()
        .any(|carrier| carrier.principal == runner && carrier.targets.is_none()));
    assert!(scope.child_owners.is_empty());
    let stamp = json!(ScopeStamp::new(
        Principal::Reserved {
            module_id: "prefrontal".into()
        },
        &scope.scope_ref,
        scope.scope_epoch,
        scope.kind
    )
    .with_project_id(scope.project_id)
    .with_workdir(scope.workdir));
    assert!(stamp.get("attributes").is_none(), "{stamp}");
    assert_eq!(stamp["kind"], "head");
    assert_eq!(stamp["workdir"], "/Projects/Example");
    assert_eq!(stamp["project_id"], "proj_example");
    samples.insert("scope-stamp.json", stamp.clone());

    // The runner fetches the plan's items here before it takes the first
    // message. It has no session row and names no agent.
    let runner_bind = |channel: u16, module: &str| {
        crate::RouteBindRequest::new(
            RouteHandle::detached(channel, 1),
            crate::RouteTarget::ToolProvider {
                module_id: prefrontal_core::MODULE_ID.into(),
            },
            BindIdentity::new(&row.harness, &row.session),
        )
        .with_principal(Principal::Reserved {
            module_id: module.into(),
        })
        .with_scope(serde_json::from_value(stamp.clone()).unwrap())
    };
    let runner_route = module.bind_route(runner_bind(1113, &row.runner)).await;
    let other_route = module.bind_route(runner_bind(1114, "astrocyte")).await;
    let text = json!({"system_text":{"preset":"session","params":{}}});
    let mut ask = async |route, name: &str, arguments: &Value| {
        let body = json!({"name":name,"arguments":arguments}).to_string();
        let corr = module.send_request(route, body.into_bytes()).await;
        let reply = module.read_reply(route, corr).await;
        (
            reply.header.ty,
            serde_json::from_slice::<Value>(&reply.body).unwrap(),
        )
    };
    let (kind, described) = ask(runner_route, "role.describe", &json!({})).await;
    assert_eq!(kind, FrameType::Response, "{described}");
    let (kind, answer) = ask(runner_route, "tool.catalog", &text).await;
    assert_eq!(kind, FrameType::Response, "{answer}");
    assert!(answer.to_string().contains("Fixture chat."), "{answer}");
    // The runner gets no tool of core for this chat, and another runner doesn't get the text.
    for (route, name, arguments, code) in [
        (
            runner_route,
            "ask",
            json!({"question":"Example?"}),
            "session_scope_not_owned",
        ),
        (
            other_route,
            "tool.catalog",
            text,
            "carrier_op_not_permitted",
        ),
    ] {
        let (kind, refused) = ask(route, name, &arguments).await;
        assert_eq!(kind, FrameType::Error, "{refused}");
        assert_eq!(refused["code"], code, "{refused}");
    }

    let reconnect = module.send_request(paired, watch_body).await;
    let reconnect_baseline = watch_event(&mut module, reconnect).await;
    assert_eq!(reconnect_baseline, json!({"version":6,"changed":[]}));
    let delete = json!({"request_key":"delete-chat","id":"qs_chat"});
    let deleted = exchange(&mut module, paired, &paired_label, DELETE, delete.clone()).await;
    assert_eq!(
        deleted["reply"]["result"],
        json!({"deleted":true}),
        "{deleted}"
    );
    let deletion = module
        .observed_frames()
        .iter()
        .filter(|frame| frame.header.corr == reconnect && frame.header.ty == FrameType::StreamData)
        .nth(1)
        .map(|frame| serde_json::from_slice::<Value>(&frame.body).unwrap());
    let deletion = match deletion {
        Some(deletion) => deletion,
        None => watch_event(&mut module, reconnect).await,
    };
    assert_eq!(deletion, json!({"version":7,"deleted":["qs_chat"]}));
    module.cancel_request(paired, reconnect).await;
    let _ = module.read_reply(paired, reconnect).await;
    samples.insert("delete.json", deleted.clone());
    samples.insert("watch.json", json!({"request":{"method":WATCH,"params":{}},"notices":[baseline,change],"reconnect":[reconnect_baseline,deletion]}));
    assert_eq!(
        exchange(&mut module, paired, &paired_label, DELETE, delete).await,
        deleted
    );
    let listed = exchange(&mut module, paired, &paired_label, LIST, json!({})).await;
    assert_eq!(
        listed["reply"]["result"]["sessions"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    assert!(state.store.quick_session("qs_chat").unwrap().is_some());
    let rename_during_delete = exchange(
        &mut module,
        paired,
        &paired_label,
        RENAME,
        json!({"id":"qs_chat","title":"A new title","request_key":"rename-chat-while-deleting"}),
    )
    .await;
    assert_eq!(
        rename_during_delete["reply"]["code"],
        "session_delete_waiting"
    );
    fixture.hold_erase.as_ref().unwrap().notify_one();

    let mut attribution = exchange(
        &mut module,
        reader,
        &json!({"principal":"reserved:astrocyte","surface":"management"}),
        "attribution.read",
        json!({"limit":1}),
    )
    .await;
    let fact = &attribution["reply"]["result"]["facts"][0];
    assert_eq!(
        fact["subject"],
        json!({"kind":"session","runner":"broca","harness":"broca","session":"quick-session-chat"}),
        "{attribution}"
    );
    assert_eq!(fact["project_id"], "proj_example");
    assert_eq!(fact["workload"], "session");
    assert_eq!(fact["task"], "prefrontal.session.persona-session-chat");
    assert_eq!(fact["effective_from_ms"], NOW);
    assert_eq!(fact.get("alfonso"), Some(&Value::Null));
    assert!(fact.get("job").is_none());
    let fact_id = fact["fact_id"].as_str().unwrap();
    assert!(fact_id.starts_with("attr:") && fact_id.ends_with(&format!(":{NOW}")));
    // The attribution store mints a different instance prefix on every open.
    attribution["reply"]["result"]["facts"][0]["fact_id"] = json!(format!("attr:fixture:{NOW}"));
    samples.insert("attribution.json", attribution);

    // Record an open that names the project's second approved root
    // explicitly, from the real handler like the other opens.
    let mut folder_params = open(SESSION_CODE);
    folder_params["request_key"] = json!("open-folder");
    folder_params["project_id"] = json!("proj_two_roots");
    folder_params["folder"] = json!("/Projects/Second");
    let folder_opened = exchange(&mut module, paired, &paired_label, OPEN, folder_params).await;
    assert_eq!(
        folder_opened["reply"]["result"]["session"]["folder"],
        json!("/Projects/Second"),
        "{folder_opened}"
    );
    assert_eq!(
        folder_opened["reply"]["result"]["session"]["project_id"],
        json!("proj_two_roots"),
        "{folder_opened}"
    );
    samples.insert("open-folder.json", folder_opened);

    let private = save_private_session_fixture(&state);
    let digest = private["digest"].as_str().unwrap();
    let persona = format!("{}@{digest}", private["name"].as_str().unwrap());
    let mut params = open(&persona);
    params["request_key"] = json!("open-private");
    let opened = exchange(&mut module, desktop, &local_label, OPEN, params).await;
    let row = &opened["reply"]["result"]["session"];
    assert_eq!(row["persona"], persona, "{opened}");
    assert_eq!(row["persona_version"], digest, "{opened}");
    assert_eq!(row["persona_incarnation"], digest, "{opened}");

    let listed = exchange(
        &mut module,
        desktop,
        &local_label,
        LIST,
        json!({"project_id":"proj_example","limit":1}),
    )
    .await;
    assert_eq!(&listed["reply"]["result"]["sessions"][0], row, "{listed}");
    samples.insert("open-private.json", opened);
    samples.insert("list-private.json", listed);

    let mut opened = exchange(
        &mut module,
        paired,
        &paired_label,
        OPEN,
        without_project("open-without-project"),
    )
    .await;
    let value = &opened["reply"]["result"]["session"];
    let id = "qs_open-without-project";
    assert_eq!(value["id"], id, "{opened}");
    assert_eq!(value["own_folder"], true);
    assert!(value.get("project_id").is_none());
    let row = state.store.quick_session(id).unwrap().unwrap();
    assert!(row.own_folder);
    assert_eq!(row.project_id, None);
    let path = Path::new(&row.folder);
    let expected = own_folder::root(&state.store)
        .unwrap()
        .join("quick-sessions")
        .join(id);
    assert_eq!(
        path.canonicalize().unwrap(),
        expected.canonicalize().unwrap()
    );
    assert!(path.read_dir().unwrap().next().is_none());
    #[cfg(unix)]
    for path in [path, path.parent().unwrap()] {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(path.metadata().unwrap().permissions().mode() & 0o777, 0o700);
    }
    let scope = prefrontal_base::scope_owner::quick_sessions::quick_session_scope(&row);
    assert_eq!(scope.project_id, None);
    assert_eq!(scope.workdir.as_deref(), value["folder"].as_str());
    let attribution = exchange(
        &mut module,
        reader,
        &json!({"principal":"reserved:astrocyte","surface":"management"}),
        "attribution.read",
        json!({"limit":100}),
    )
    .await;
    let fact = attribution["reply"]["result"]["facts"]
        .as_array()
        .unwrap()
        .iter()
        .find(|fact| fact["subject"]["session"] == row.session)
        .unwrap();
    assert_eq!(fact.get("project_id"), Some(&Value::Null), "{fact}");
    for (params, present) in [
        (json!({}), true),
        (json!({"project_id":"proj_example"}), false),
    ] {
        let listed = exchange(&mut module, paired, &paired_label, LIST, params).await;
        assert_eq!(
            listed["reply"]["result"]["sessions"]
                .as_array()
                .unwrap()
                .contains(value),
            present
        );
    }
    // Scratch paths vary by machine and by run.
    opened["reply"]["result"]["session"]["folder"] =
        json!("/Example/worktrees/quick-sessions/qs_open-without-project");
    samples.insert("open-without-project.json", opened);

    let picked = root.join("picked-folder-example");
    std::fs::create_dir(&picked).unwrap();
    let mut opened = exchange(
        &mut module,
        paired,
        &paired_label,
        OPEN,
        picked_request("open-picked-folder", &picked),
    )
    .await;
    let value = &mut opened["reply"]["result"]["session"];
    let path = Path::new(value["folder"].as_str().unwrap());
    assert_eq!(path.canonicalize().unwrap(), picked.canonicalize().unwrap());
    assert!(value.get("project_id").is_none());
    assert!(value.get("own_folder").is_none());
    value["folder"] = json!("/Projects/Picked");
    opened["request"]["params"]["folder"] = json!("/Projects/Picked");
    samples.insert("open-picked-folder.json", opened);

    samples.insert(
        "set-model.json",
        model::samples(&mut module, paired, &paired_label, &fixture).await,
    );

    let desktop_folder = exchange(
        &mut module,
        desktop,
        &local_label,
        "quick_session.folder",
        json!({"runner":"broca","harness":"broca","session":row.session}),
    )
    .await;
    assert_eq!(
        desktop_folder["reply"]["code"], "occipital_required",
        "{desktop_folder}"
    );
    samples.insert(
        "folder.json",
        crate::app_operation::quick_session_folder::samples(&state.store, &row.session).await,
    );

    samples.insert(
        "list-last-turn-failed.json",
        turn_failures::sample(&state, &mut module, paired, &paired_label).await,
    );

    *fixture.first_send_error.lock().unwrap() = Some(FirstSendError::SpendingWaitRefused(
        SpendingWait::CheckUnavailable,
    ));
    let request = without_project("refusal-spend_check_unavailable");
    let refused = exchange(&mut module, paired, &paired_label, OPEN, request).await;
    assert_eq!(
        refused["reply"]["code"], "spend_check_unavailable",
        "{refused}"
    );
    refusals.push(refused);

    // Last, because these opens stay pending until the runner tells what became of them.
    let waits = prefrontal_base::llm_runner_consumer::RunnerSendWait::from_pending(&json!({
        "state":"pending", "send_awaits":{"party":"runner", "reason":"spend_check",
            "since_ms":1_797_940_800_000_i64, "deadline_ms":1_797_940_860_000_i64}}))
    .unwrap();
    *fixture.first_send_error.lock().unwrap() = Some(FirstSendError::SpendingWaitPending(
        SpendingWait::CheckUnavailable,
        waits,
    ));
    let request = without_project("refusal-session_open_waits_for_spending_check");
    let waiting = exchange(&mut module, paired, &paired_label, OPEN, request).await;
    assert_eq!(waiting["reply"]["code"], OPEN_UNCONFIRMED, "{waiting}");
    assert_eq!(
        waiting["reply"]["detail"]["send_awaits"]["reason"],
        "spend_check"
    );
    refusals.push(waiting);
    fixture
        .lose_first_reply
        .store(true, std::sync::atomic::Ordering::Relaxed);
    let request = without_project(&format!("refusal-{OPEN_UNCONFIRMED}"));
    let lost = exchange(&mut module, paired, &paired_label, OPEN, request).await;
    assert_eq!(lost["reply"]["code"], OPEN_UNCONFIRMED, "{lost}");
    refusals.push(lost);
    samples.insert("refusals.json", json!(refusals));
    samples.insert(
        "model-moment.json",
        model::moment_samples(&mut module, paired, &paired_label, &fixture).await,
    );
    samples.insert(
        "rename.json",
        rename::samples(
            &mut module,
            paired,
            &paired_label,
            service(&state),
            rename_during_delete,
        )
        .await,
    );
    module.shutdown().await;
    assert_samples("quick-sessions-v1", samples);
}

#[tokio::test]
async fn quick_sessions_persona_vectors_match_serving_handlers() {
    use prefrontal_base::agent_hire::persona::{resolve, Resolved, Selection};
    use prefrontal_core_module::persona_selection_test_support::{catalog_fixture, package_pin};
    use prefrontal_core_store::agent_identity_replica::{Placement, PlacementSnapshot};

    const CUSTOM: &str = "@example/session-custom";
    const CUSTOM_TITLE: &str = "My code helper";
    const FORK: &str = "@example/session-z-code-fork";
    const FORK_TITLE: &str = "Forked code helper";
    const SEARCH_PERSONA: &str = "@example/session-search";
    const LOCAL: &str = "local:persona-quick-helper";
    let (handler, root) = initialized_handler_at();
    let state = handler.state().unwrap();
    state
        .store
        .replace_agent_placement(&PlacementSnapshot {
            watermark: "local-persona-fixture".into(),
            last_success_ms: NOW,
            lag_ms: 0,
            projects: vec![Placement {
                rootless: false,
                project_id: "project-local".into(),
                workspace_id: Some("workspace-local".into()),
                roots: vec![root.to_string_lossy().into_owned()],
            }],
        })
        .unwrap();
    let selection: Selection = serde_json::from_value(json!({"compose": {
        "name":"quick-helper", "title":"Local helper", "summary":"An Alfonso for tests.",
        "extends":"base", "prompt":"Fixture local persona."
    }}))
    .unwrap();
    let fixture = catalog_fixture(&state.manager, &root);
    let pins = catalog_pins(&root);
    fixture.publish(2, &pins).await;
    let Resolved::Local {
        version, package, ..
    } = resolve(
        &state.store,
        &selection,
        None,
        &fixture.consumer.installed_packages(),
    )
    .unwrap()
    else {
        panic!("expected a workspace-local persona");
    };
    assert_eq!(package.name, LOCAL);
    state
        .store
        .import_local_persona_pin_for_test("agent_test_local", &version)
        .unwrap();
    let private = save_private_session_fixture(&state);
    let listed = state
        .manager
        .dispatch_persona_authoring(prefrontal_core_module::persona_authoring::LIST, json!({}))
        .unwrap();
    let private_slot = listed["personas"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["digest"] == private["digest"])
        .unwrap()["slot"]
        .as_str()
        .unwrap();
    service(&state)
        .fixture
        .set(Arc::new(Fixture::default()))
        .ok()
        .unwrap();
    let mut pins = pins;
    let make = |name, version, title, base: Option<&str>, capabilities| {
        package_pin(
            &root,
            json!({
                "schema":"ck-package/v1", "name":name, "version":version, "kind":"persona",
                "title":title,
                "summary":"A person's own quick-session persona.", "license":"MIT", "source":"https://example.test/personas",
                "requires":{"capabilities":[],"packages":base.map(|base| BTreeMap::from([(base,"=1.0.0")])).unwrap_or_default()},
                "body":{"prompt":"PROMPT.md","capabilities":capabilities,"flows":[],"skills":[]},
            }),
            base,
            "Fixture custom.\n",
            true,
        )
    };
    let deferred = json!([{"capability":"code.read/v1","need":"recommended","delivery":"search"}]);
    pins.push(make(
        SEARCH_PERSONA,
        "1.0.0",
        CUSTOM_TITLE,
        Some(SESSION_CHAT),
        deferred.clone(),
    ));
    pins.push(make(CUSTOM, "1.0.0", CUSTOM_TITLE, None, json!([])));
    pins.push(make(
        FORK,
        "1.0.0",
        FORK_TITLE,
        Some(SESSION_CODE),
        json!([]),
    ));
    fixture.publish(3, &pins).await;

    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let phone = module
        .bind_route(bind(1110, "fed-phone:example", "callosum"))
        .await;
    let desktop = module
        .bind_route(bind(1111, "fed-app:example", "callosum"))
        .await;
    let phone_label = json!({"principal":"reserved:callosum","surface":"management","harness":"fed-phone:example"});
    let desktop_label =
        json!({"principal":"reserved:callosum","surface":"management","harness":"fed-app:example"});

    let mut samples = BTreeMap::new();
    let delivery = exchange(
        &mut module,
        desktop,
        &desktop_label,
        OPEN,
        open(SEARCH_PERSONA),
    )
    .await;
    assert_eq!(
        delivery["reply"]["code"], "session_delivery_unsupported",
        "{delivery}"
    );
    assert_eq!(delivery["reply"]["detail"]["capability"], "code.read/v1");
    assert_eq!(
        delivery["reply"]["detail"]["causes"][0]["code"],
        "persona_only_for_fonsos"
    );
    samples.insert("open-delivery-unsupported.json", delivery);
    let defaults = exchange(&mut module, phone, &phone_label, PERSONAS, json!({})).await;
    assert_eq!(defaults["reply"]["result"]["without_project"], true);
    let slots = defaults["reply"]["result"]["slots"]
        .as_array()
        .expect("three default slots");
    assert_eq!(
        slots
            .iter()
            .map(|slot| slot["persona"].as_str().unwrap())
            .collect::<Vec<_>>(),
        [SESSION_CHAT, SESSION_CODE, SESSION_WEB]
    );
    assert!(slots
        .iter()
        .all(|slot| slot["state"] == "ready" && slot["version"] == "1.0.0"));
    assert_eq!(slots[0]["title"], SESSION_CHAT);
    assert!(state.store.quick_session_personas().unwrap().is_none());
    let candidates = defaults["reply"]["result"]["candidates"]
        .as_array()
        .expect("session persona candidates");
    assert_eq!(
        candidates
            .iter()
            .map(|candidate| candidate["persona"].as_str().unwrap())
            .collect::<Vec<_>>(),
        [
            SESSION_CHAT,
            SESSION_CODE,
            SESSION_WEB,
            FORK,
            CUSTOM,
            SEARCH_PERSONA,
            private_slot,
        ]
    );
    assert!(candidates[..5]
        .iter()
        .all(|candidate| candidate["eligible"] == true && candidate.get("reason").is_none()));
    assert_eq!(candidates[5]["eligible"], false);
    assert_eq!(
        candidates[5]["reason"],
        json!({"code":"session_delivery_unsupported","capability":"code.read/v1"})
    );
    assert_eq!(candidates[6]["eligible"], true);
    assert_eq!(candidates[6]["version"], private["digest"]);
    samples.insert("read-default.json", defaults.clone());

    let accepted = exchange(
        &mut module,
        phone,
        &phone_label,
        SET_PERSONAS,
        json!({"personas":[CUSTOM, SESSION_WEB, SESSION_CODE]}),
    )
    .await;
    let stored = exchange(&mut module, desktop, &desktop_label, PERSONAS, json!({})).await;
    assert_eq!(stored["reply"]["result"]["without_project"], true);
    assert_eq!(
        accepted["reply"]["result"],
        json!({"slots":stored["reply"]["result"]["slots"]})
    );
    assert_eq!(stored["reply"]["result"]["slots"][0]["persona"], CUSTOM);
    assert_eq!(stored["reply"]["result"]["slots"][0]["title"], CUSTOM_TITLE);
    samples.insert("set-accepted.json", accepted);
    samples.insert("read-stored.json", stored.clone());

    for (sample, personas, code, detail) in [
        (
            "set-wrong-count.json",
            json!([SESSION_CHAT, SESSION_CODE]),
            "invalid_params",
            Value::Null,
        ),
        (
            "set-not-installed.json",
            json!([CUSTOM, SESSION_WEB, "@example/missing"]),
            "persona_not_installed",
            json!({"slot":2}),
        ),
        (
            "set-not-a-session.json",
            json!([CUSTOM, ALFONSO, SESSION_CODE]),
            "not_a_session_persona",
            json!({"slot":1}),
        ),
        (
            "set-delivery-unsupported.json",
            json!([SEARCH_PERSONA, SESSION_WEB, SESSION_CODE]),
            "session_delivery_unsupported",
            json!({"slot":0,"capability":"code.read/v1"}),
        ),
    ] {
        let reply = exchange(
            &mut module,
            desktop,
            &desktop_label,
            SET_PERSONAS,
            json!({"personas":personas}),
        )
        .await;
        assert_eq!(reply["reply"]["code"], code, "{reply}");
        let mut received = reply["reply"]["detail"].clone();
        if let Some(fields) = received.as_object_mut() {
            if let Some(causes) = fields.remove("causes") {
                let expected = if code == "persona_not_installed" {
                    "persona_not_installed"
                } else {
                    "persona_only_for_fonsos"
                };
                assert_eq!(causes[0]["code"], expected, "{reply}");
            }
        }
        assert_eq!(received, detail, "{reply}");
        samples.insert(sample, reply);
    }
    assert_eq!(
        exchange(&mut module, desktop, &desktop_label, PERSONAS, json!({})).await,
        stored
    );

    pins.retain(|pin| pin["name"] != CUSTOM);
    pins.push(make(CUSTOM, "2.0.0", CUSTOM_TITLE, None, deferred));
    fixture.publish(4, &pins).await;
    let unsupported = exchange(&mut module, desktop, &desktop_label, PERSONAS, json!({})).await;
    assert_eq!(
        unsupported["reply"]["result"]["slots"][0]["state"],
        "unsupported"
    );
    samples.insert("read-unsupported.json", unsupported);

    pins.retain(|pin| pin["name"] != CUSTOM);
    fixture.publish(5, &pins).await;
    let missing = exchange(&mut module, desktop, &desktop_label, PERSONAS, json!({})).await;
    assert_eq!(
        missing["reply"]["result"]["slots"][0],
        json!({
            "persona": CUSTOM, "title": CUSTOM,
            "description":"Not installed on this computer.",
            "state":"not_installed",
        })
    );
    samples.insert("read-not-installed.json", missing);

    let private_set = exchange(
        &mut module,
        desktop,
        &desktop_label,
        SET_PERSONAS,
        json!({"personas":[private_slot, SESSION_WEB, SESSION_CODE]}),
    )
    .await;
    assert_eq!(
        private_set["reply"]["result"]["slots"][0]["persona"],
        private_slot
    );
    assert_eq!(private_set["reply"]["result"]["slots"][0]["state"], "ready");
    samples.insert("set-private.json", private_set);

    let reset = exchange(
        &mut module,
        phone,
        &phone_label,
        SET_PERSONAS,
        json!({"personas":[SESSION_CHAT, SESSION_CODE, SESSION_WEB]}),
    )
    .await;
    assert_eq!(
        reset["reply"]["result"],
        json!({"slots":defaults["reply"]["result"]["slots"]})
    );
    assert_eq!(
        state.store.quick_session_personas().unwrap(),
        Some([SESSION_CHAT, SESSION_CODE, SESSION_WEB].map(str::to_owned))
    );
    module.shutdown().await;
    assert_samples("session-personas-v1", samples);
}

#[tokio::test]
async fn quick_sessions_freeze_and_retain_catalog_prompt_layers_until_deleted() {
    use prefrontal_core_module::persona_selection_test_support::catalog_fixture;

    let (handler, root) = initialized_handler_at();
    let state = handler.state().unwrap();
    let catalog = catalog_fixture(&state.manager, &root);
    let web_prompt =
        "Fixture web.\n{{ model.id }}{% if agent is defined %}/{{ agent.role }}{% endif %}";
    let mut pins = catalog_pins_with_web_prompt(&root, web_prompt);
    catalog.publish(3, &pins).await;
    let fixture = Fixture::default();
    fixture
        .erase_samples
        .lock()
        .unwrap()
        .push_back(EraseSample(ERASED));
    let service = service(&state);
    service
        .set_personas(
            json!({"personas":[SESSION_CODE, SESSION_CHAT, SESSION_CHAT]}),
            Some(&catalog.consumer),
        )
        .unwrap();
    let mut request = open(SESSION_WEB);
    request["host"] = json!({"runner":"broca","harness":"broca"});
    let opened = service
        .open(request, &fixture, Some(&catalog.consumer))
        .await
        .unwrap();
    assert_eq!(opened["session"]["persona_version"], "1.0.0");
    assert_eq!(opened["session"]["persona_incarnation"], "41".repeat(16));
    let row = state.store.quick_session("qs_code_web").unwrap().unwrap();
    let args = json!({"system_text":{"preset":"session","params":{}}});
    let running = text::render(&row, &args, Some(&catalog.consumer)).unwrap();
    let preview = state.manager.dispatch_persona_authoring(
        prefrontal_core_module::persona_authoring::PREVIEW,
        json!({
            "target":"quick_session", "slug":"preview-session-web", "title":"Web", "summary":"Web session",
            "extends":SESSION_CODE, "prompt":web_prompt, "capabilities":[], "skills":[], "flows":[], "options":[],
            "context":{
                "model":{"provider":row.model_provider,"id":row.model_id,"variant":"default"},
                "harness":{"id":"broca","capabilities":{"steer_native":false,"enqueue_native":false}},
                "config":{"tools":{"mode":"work"},"board":{"enabled":false},"athena":{"enabled":false},
                          "status_line":{"gh":false},"substrates":{"default":"broca","workloads":{}}}
            }
        }),
    ).unwrap();
    assert_eq!(preview["instructions"], running["system_text"]["text"]);
    assert!(preview["instructions"]
        .as_str()
        .unwrap()
        .ends_with("example-model"));
    let web = pins
        .iter()
        .position(|pin| pin["name"] == SESSION_WEB)
        .unwrap();
    let old = pins.remove(web);
    catalog.publish(4, &pins).await;
    assert!(catalog
        .consumer
        .installed_packages()
        .persona(SESSION_WEB)
        .is_none());
    catalog.consumer.reclaim_install_material().await;
    let answered = text::render(&row, &args, Some(&catalog.consumer)).unwrap();
    assert!(
        answered
            .to_string()
            .contains("Fixture session root.\\nFixture code.\\nFixture web."),
        "{answered}"
    );
    let archive = old["archive_sha256"].as_str().unwrap();
    assert!(catalog.consumer.cache.read(archive).unwrap().is_some());
    std::fs::remove_file(root.join("store.catalog-blobs").join(archive)).unwrap();
    let refused = text::render(&row, &args, Some(&catalog.consumer)).unwrap_err();
    assert_eq!(refused.code, "session_persona_archive_missing");
    let manifest = old["manifest_sha256"].as_str().unwrap();
    assert!(catalog.consumer.cache.read(manifest).unwrap().is_some());
    service
        .delete(json!({"request_key":"delete-web","id":row.id}), &fixture)
        .await
        .unwrap();
    service.cleanup_delete(&row.id, &fixture).await;
    catalog.consumer.reclaim_install_material().await;
    assert!(catalog.consumer.cache.read(manifest).unwrap().is_none());
}

/// Third-Party Harnesses keeps the files of a Claude Code chat for an hour after
/// its release and answers `pending`. The person's deletion doesn't wait for it.
#[test]
fn a_release_that_the_runner_recorded_is_enough() {
    let answer = |state: &str| Ok(json!({"result":{"state":state}}));
    for state in ["pending", "deleted", "absent"] {
        assert!(live::read_release(answer(state)).is_ok(), "{state}");
    }
    let unread = live::read_release(answer("something-new")).unwrap_err();
    assert_eq!(unread.code, "host_unavailable");
    let refused = ErrorBody::new("scope_owner_mismatch", "not yours");
    let refused = live::read_release(Err(subc_client_rs::CallError::Module(refused)));
    assert_eq!(refused.unwrap_err().code, "scope_owner_mismatch");
}

#[tokio::test(start_paused = true)]
async fn an_app_hears_that_a_deletion_goes_on_without_it() {
    let hangs = tokio::spawn(std::future::pending());
    let waiting = deleted_in_time(hangs).await.unwrap_err();
    assert_eq!(waiting.code, "session_delete_waiting");
    let done = tokio::spawn(async { Ok(json!({"deleted":true})) });
    assert_eq!(
        deleted_in_time(done).await.unwrap(),
        json!({"deleted":true})
    );
}

#[tokio::test]
async fn quick_sessions_delete_replays_magic_context_erase_samples() {
    for (sample, steps) in [
        (
            ERASED,
            &[
                "chats.forget",
                "session.release",
                "chat.erase",
                "scope.release",
                "chats.forget",
            ][..],
        ),
        (
            ABSENT,
            &[
                "chats.forget",
                "session.release",
                "chat.erase",
                "scope.release",
                "chats.forget",
            ][..],
        ),
        (
            CHAT_LIVE,
            &[
                "chats.forget",
                "session.release",
                "chat.erase",
                "chat.erase",
                "scope.release",
                "chats.forget",
            ][..],
        ),
    ] {
        let (handler, root) = initialized_handler_at();
        let state = handler.state().unwrap();
        let catalog = install_session_catalog(&state, &root).await;
        let fixture = Fixture::default();
        fixture
            .erase_samples
            .lock()
            .unwrap()
            .extend([EraseSample(sample), EraseSample(ERASED)]);
        let service = service(&state);
        service
            .open(open(SESSION_CHAT), &fixture, Some(&catalog))
            .await
            .unwrap();
        let request = json!({"request_key":"delete-chat","id":"qs_chat"});
        let reply = service.delete(request.clone(), &fixture).await.unwrap();
        assert_eq!(reply, json!({"deleted":true}));
        assert_eq!(service.delete(request, &fixture).await.unwrap(), reply);
        assert_eq!(
            service.list(json!({}), &fixture).unwrap(),
            json!({"sessions":[]})
        );
        assert_eq!(
            fixture.cleanup.lock().unwrap().as_slice(),
            ["chats.forget", "session.release"]
        );
        assert_eq!(
            state.store.quick_session_delete_step("qs_chat").unwrap(),
            Some(DeleteStep::EraseContext)
        );
        service.cleanup_delete("qs_chat", &fixture).await;
        assert!(state.store.quick_session("qs_chat").unwrap().is_none());
        assert_eq!(state.store.quick_session_version().unwrap(), 2);
        assert_eq!(fixture.cleanup.lock().unwrap().as_slice(), steps);
    }
}

/// One of Chat Views' recordings of `chats.forget`.
fn forgotten_answer(name: &str) -> Value {
    let file = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/occipital-chats-forget-v1")
        .join(format!("{name}.json"));
    serde_json::from_slice(&std::fs::read(file).unwrap()).unwrap()
}

/// Only the chat's messages say which tool calls are its own, so Chat Views has to be done
/// before the runner deletes them.
#[tokio::test(start_paused = true)]
async fn chat_views_forgets_a_quick_session_before_the_runner_deletes_it() {
    let refused = |code: &str| {
        Err(subc_client_rs::CallError::Module(ErrorBody::new(
            code,
            "synthetic",
        )))
    };
    let reading = forgotten_answer("01-still-reading");
    let lost = || {
        Err(subc_client_rs::CallError::OutcomeUnknown(
            "synthetic".into(),
        ))
    };
    for (answers, asked) in [
        (vec![refused(reading["code"].as_str().unwrap()), lost()], 3),
        (vec![Ok(forgotten_answer("03-asked-again"))], 1),
        // Chat Views doesn't run. Five minutes hold 16 attempts.
        ((0..1_000).map(|_| lost()).collect(), 16),
    ] {
        let (handler, root) = initialized_handler_at();
        let state = handler.state().unwrap();
        let catalog = install_session_catalog(&state, &root).await;
        let fixture = Fixture::default();
        fixture.views_answers.lock().unwrap().extend(answers);
        let service = service(&state);
        service
            .open(open(SESSION_CHAT), &fixture, Some(&catalog))
            .await
            .unwrap();
        let request = json!({"request_key":"delete-chat","id":"qs_chat"});
        let reply = service.delete(request, &fixture).await.unwrap();
        assert_eq!(reply, json!({"deleted":true}));
        let mut steps = vec!["chats.forget"; asked];
        steps.push("session.release");
        assert_eq!(*fixture.cleanup.lock().unwrap(), steps);

        let row = state.store.quick_session("qs_chat").unwrap().unwrap();
        let mut request = forgotten_answer("02-deleted.request");
        request["params"]["chats"][0]["session"] = json!(row.session);
        assert_eq!(*fixture.forgotten.lock().unwrap(), request);

        // Chat Views comes back an hour later. It gets what it can still match.
        fixture
            .views_answers
            .lock()
            .unwrap()
            .truncate(if asked == 16 { 8 } else { 0 });
        let again = if asked == 16 { 9 } else { 1 };
        fixture
            .erase_samples
            .lock()
            .unwrap()
            .push_back(EraseSample(ERASED));
        service.cleanup_delete("qs_chat", &fixture).await;
        assert!(state.store.quick_session("qs_chat").unwrap().is_none());
        steps.extend(["chat.erase", "scope.release"]);
        steps.extend(vec!["chats.forget"; again]);
        assert_eq!(*fixture.cleanup.lock().unwrap(), steps);
    }
}

#[test]
fn a_version_of_chat_views_without_the_operation_is_not_asked_to_forget() {
    let views = |operation: &str| {
        let surface = json!({"role":"management_surface","operations":[{"name":operation,"kind":"mutate"}],
            "concurrency":"module_managed","config_schema":{},"identity_scope":[],"observability":[]});
        let surface = serde_json::from_value(surface).unwrap();
        vec![subc_control::CatalogEntry::new(
            "occipital",
            vec![surface],
            vec![],
        )]
    };
    let can_forget = |modules| {
        live::can_forget(&subc_client_rs::CatalogList {
            generation: 1,
            modules,
            subc_ops: vec![],
        })
    };
    assert!(can_forget(views("chats.forget")));
    assert!(!can_forget(views("session.head")));
    // It is starting, or was stopped for a moment.
    assert!(can_forget(vec![]));
}

/// Magic Context refuses to erase a chat that it doesn't know as a quick session.
/// The person has deleted the chat, so the erasure is requested again, also after
/// a restart.
#[tokio::test(start_paused = true)]
async fn a_refused_erasure_is_repeated_for_a_week_and_over_a_restart() {
    const HOUR_MS: i64 = 60 * 60_000;
    let (handler, root) = initialized_handler_at();
    let state = handler.state().unwrap();
    let catalog = install_session_catalog(&state, &root).await;
    let fixture = Fixture::default();
    let passed = || fixture.passed_ms.load(std::sync::atomic::Ordering::Relaxed);
    let time_goes_on = || async {
        loop {
            tokio::time::sleep(Duration::from_secs(30)).await;
            fixture
                .passed_ms
                .fetch_add(30_000, std::sync::atomic::Ordering::Relaxed);
        }
    };
    let erasures = || {
        let steps = fixture.cleanup.lock().unwrap();
        steps.iter().filter(|step| **step == "chat.erase").count()
    };
    let answers = |samples: Vec<EraseSample>| {
        *fixture.erase_samples.lock().unwrap() = samples.into();
    };
    let refuse = |times: usize| {
        (0..times)
            .map(|_| EraseSample(NOT_A_SESSION))
            .collect::<Vec<_>>()
    };

    let before = service(&state);
    before
        .open(open(SESSION_CHAT), &fixture, Some(&catalog))
        .await
        .unwrap();
    let request = json!({"request_key":"delete-chat","id":"qs_chat"});
    before.delete(request, &fixture).await.unwrap();
    answers(refuse(200));
    tokio::select! {
        () = before.cleanup_delete("qs_chat", &fixture) => panic!("the deletion ended"),
        () = time_goes_on() => {}
        () = tokio::time::sleep(Duration::from_secs(150 * 60)) => {}
    }
    assert_eq!(erasures(), 4, "at once, after a minute, then every hour");
    assert_eq!(
        before.list(json!({}), &fixture).unwrap(),
        json!({"sessions":[]})
    );
    assert_eq!(
        state.store.quick_session_delete_step("qs_chat").unwrap(),
        Some(DeleteStep::EraseContext)
    );

    let restarted = Service::new(Arc::clone(&state.store));
    tokio::select! {
        () = restarted.cleanup_delete("qs_chat", &fixture) => {}
        () = time_goes_on() => {}
    }
    assert!(state.store.quick_session("qs_chat").unwrap().is_none());
    let week = 7 * 24 * HOUR_MS;
    assert!(
        (week..week + 2 * HOUR_MS).contains(&passed()),
        "{}",
        passed()
    );

    // An erasure that works after a refusal finishes the deletion.
    restarted
        .open(without_project("second"), &fixture, Some(&catalog))
        .await
        .unwrap();
    let request = json!({"request_key":"delete-second","id":"qs_second"});
    restarted.delete(request, &fixture).await.unwrap();
    answers(vec![EraseSample(NOT_A_SESSION), EraseSample(ERASED)]);
    restarted.cleanup_delete("qs_second", &fixture).await;
    assert!(state.store.quick_session("qs_second").unwrap().is_none());
}

#[tokio::test]
async fn quick_sessions_replays_the_backup_fallback_after_an_uncertain_reply() {
    let (handler, root) = initialized_handler_at();
    let state = handler.state().unwrap();
    let catalog = install_session_catalog(&state, &root).await;
    let fixture = Fixture {
        reject_backup: true,
        lose_first_reply: true.into(),
        ..Default::default()
    };
    let service = service(&state);
    assert!(service
        .open(open(SESSION_CHAT), &fixture, Some(&catalog))
        .await
        .is_err());
    service
        .open(open(SESSION_CHAT), &fixture, Some(&catalog))
        .await
        .unwrap();
    let sent = fixture.sent.lock().unwrap();
    assert_eq!(sent.len(), 3);
    assert_eq!(
        sent[0]["retention_policy"],
        json!({"keep":"forever","archive_after_days":0,"backup":true,"request_dumps":false})
    );
    let mut expected = sent[0].clone();
    expected["retention_policy"]["backup"] = json!(false);
    assert_eq!(sent[1], expected);
    assert_eq!(sent[2], expected);
}

/// Open a quick session with files on a computer with `hook_module`, and read
/// the plan it was sent with.
async fn plan_with(hook_module: Option<HookModule>) -> Result<Value, ErrorBody> {
    let (handler, root) = initialized_handler_at();
    let state = handler.state().unwrap();
    let catalog = install_session_catalog(&state, &root).await;
    let fixture = Fixture {
        hook_module: Mutex::new(hook_module),
        ..Default::default()
    };
    let opened = service(&state)
        .open(open(SESSION_CODE), &fixture, Some(&catalog))
        .await;
    let sent = fixture.sent.lock().unwrap();
    assert_eq!(sent.len(), usize::from(opened.is_ok()));
    opened.map(|_| sent[0]["plan"].clone())
}

#[tokio::test]
async fn quick_sessions_have_the_hooks_of_an_allowed_module_and_of_no_other() {
    let module = |allowed| HookModule {
        state: "running",
        allowed,
        answers: Answers::ItsHooks,
    };
    let plan = plan_with(Some(module(true))).await.unwrap();
    let [item] = plan["step_transform_items"].as_array().unwrap().as_slice() else {
        panic!("only the allowed module works in this chat: {plan}");
    };
    assert_eq!(item["provider"], GUARD);
    assert_eq!(item["preset"], "head");
    let hooks: Vec<_> = item["subscriptions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|kept| kept["hook"].as_str().unwrap())
        .collect();
    assert_eq!(hooks, ["pre_user", "post_tool"]);
    let tools: std::collections::BTreeSet<_> = plan["composition"]["providers"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|provider| provider["tools"].as_array().unwrap())
        .map(|tool| tool["name"].as_str().unwrap())
        .collect();
    assert!(tools.contains("bash"));
    assert_eq!(
        plan["user_grants"],
        json!([
            {"module":GUARD,"hook":"pre_user"},
            {"module":GUARD,"hook":"post_tool","tools":tools},
        ])
    );

    let without_a_yes = plan_with(Some(module(false))).await.unwrap();
    let without_the_module = plan_with(None).await.unwrap();
    assert_eq!(without_a_yes.to_string(), without_the_module.to_string());
}

#[test]
fn quick_sessions_ask_a_module_about_hooks_in_the_version_they_speak() {
    let versions = live::hook_options().role_versions.unwrap();
    assert_eq!(
        json!(versions),
        json!({"step-transform-provider": "v2"}),
        "a module may refuse a route that doesn't name the version"
    );
}

#[tokio::test(start_paused = true)]
async fn a_quick_session_is_refused_without_an_allowed_module_that_chats_wait_for() {
    let silent = |state| {
        Some(HookModule {
            state,
            allowed: true,
            answers: Answers::Nothing,
        })
    };
    let refused = plan_with(silent("running")).await.unwrap_err();
    assert_eq!(refused.code, "persona_capability_unserved");
    assert!(refused.message.contains(GUARD), "{}", refused.message);
    let detail = refused.detail.unwrap();
    assert_eq!(detail["module"], GUARD);
    // The module may answer later, so this isn't a refusal by the module.
    assert_eq!(detail["reason"], "not_answering");
    // It crashed.
    assert!(plan_with(silent("failed")).await.is_err());
    // The person stopped it.
    let plan = plan_with(silent("disabled")).await.unwrap();
    assert_eq!(plan["step_transform_items"], json!([]));
}

#[tokio::test]
async fn a_quick_session_is_refused_for_a_module_it_can_never_have_like_this() {
    for (answers, reason, groups) in [
        (Answers::Unusable, "answer_unusable", Value::Null),
        (
            Answers::NeedsAGroup,
            "runner_lacks_group",
            json!(["example_group"]),
        ),
    ] {
        let module = HookModule {
            state: "running",
            allowed: true,
            answers,
        };
        let refused = plan_with(Some(module)).await.unwrap_err();
        assert_eq!(refused.code, "persona_capability_unserved");
        assert!(refused.message.contains(GUARD), "{}", refused.message);
        let detail = refused.detail.unwrap();
        assert_eq!(detail["reason"], reason);
        assert_eq!(detail["groups"], groups);
        assert!(detail.get("retryable").is_none(), "{detail}");
    }
}

#[tokio::test]
async fn quick_sessions_optional_tools_may_be_absent_but_keep_is_required() {
    let (handler, root) = initialized_handler_at();
    let state = handler.state().unwrap();
    let catalog = install_session_catalog(&state, &root).await;
    let service = service(&state);
    let fixture = Fixture {
        omit_editor: true,
        omit_keep: true,
        ..Default::default()
    };
    assert_eq!(
        service
            .open(open(SESSION_CODE), &fixture, Some(&catalog))
            .await
            .unwrap_err()
            .code,
        "persona_unavailable"
    );
    let fixture = Fixture {
        omit_editor: true,
        ..Default::default()
    };
    service
        .open(open(SESSION_WEB), &fixture, Some(&catalog))
        .await
        .unwrap();
}

#[tokio::test]
async fn spending_wait_refusal_allows_the_app_to_retry_the_same_quick_session_open() {
    for (kind, code) in [
        (SpendingWait::CheckUnavailable, "spend_check_unavailable"),
        (SpendingWait::Unsettled, "spending_unsettled"),
    ] {
        let (handler, root) = initialized_handler_at();
        let state = handler.state().unwrap();
        let catalog = install_session_catalog(&state, &root).await;
        let fixture = Fixture {
            first_send_error: Mutex::new(Some(FirstSendError::SpendingWaitRefused(kind))),
            ..Default::default()
        };
        let service = service(&state);
        let mut request = open(SESSION_CHAT);
        request["request_key"] = json!("open-spend-check");
        let error = service
            .open(request.clone(), &fixture, Some(&catalog))
            .await
            .unwrap_err();
        assert_eq!(error.code, code);
        assert_eq!(error.detail.unwrap()["retryable"], true);
        assert_eq!(
            service.list(json!({}), &fixture).unwrap(),
            json!({"sessions":[]})
        );
        let result = service
            .open(request, &fixture, Some(&catalog))
            .await
            .unwrap();
        assert_eq!(result["session"]["id"], "qs_spend_check_1");
        let sent = fixture.sent.lock().unwrap();
        assert_eq!(sent.len(), 2);
        assert_eq!(sent[0]["prompt"], sent[1]["prompt"]);
    }
}

#[tokio::test]
async fn quick_sessions_open_replays_a_lost_first_send_with_the_same_plan_and_send_id() {
    let (handler, root) = initialized_handler_at();
    let state = handler.state().unwrap();
    let catalog = install_session_catalog(&state, &root).await;
    let fixture = Fixture::default();
    fixture
        .lose_first_reply
        .store(true, std::sync::atomic::Ordering::Relaxed);
    let service = service(&state);
    assert!(service
        .open(open(SESSION_CHAT), &fixture, Some(&catalog))
        .await
        .is_err());
    assert_eq!(
        service.list(json!({}), &fixture).unwrap(),
        json!({"sessions":[]})
    );
    let opened = service
        .open(open(SESSION_CHAT), &fixture, Some(&catalog))
        .await
        .unwrap();
    assert_eq!(
        service.list(json!({}), &fixture).unwrap(),
        json!({"sessions":[opened["session"]]})
    );
    let sent = fixture.sent.lock().unwrap();
    assert_eq!(sent.len(), 2);
    assert_eq!(sent[0], sent[1]);
    assert_eq!(state.store.attribution_read(0, 100).unwrap().facts.len(), 1);
}
