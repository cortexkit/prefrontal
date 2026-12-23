use cortexkit_role_llm_runner::send::AccountRoute;
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;

/// Preserve the decision's routing names before a serializer replaces the
/// model with the runner's native vendor target. The runner's advertised
/// groups decide whether account_route can go on the wire.
pub fn attach_routing_send(payload: &mut Value, decision: &str, provider: &str, model: &str) {
    payload["route_decision_id"] = serde_json::json!(decision);
    payload["account_route"] = serde_json::json!(AccountRoute::new(provider, model));
}
use serde_json::Value;

/// The admission-time advertisements for one runner's account choices.
/// Missing or invalid sources stay absent, so recovery cannot grant ownership.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct AccountOwnership {
    pub runner_module: String,
    pub routed_accounts: Option<Vec<String>>,
    pub follows_account_choice: Option<bool>,
    pub admission_reports: bool,
}

impl AccountOwnership {
    pub fn reports_admissions_for(&self, request: &Value) -> bool {
        self.admission_reports
            && request["auth"].get("account").is_none()
            && request["auth"]["method"].as_str().is_some_and(|method| {
                self.routed_accounts
                    .as_ref()
                    .is_some_and(|methods| methods.iter().any(|listed| listed == method))
            })
    }

    pub fn routes_method(&self, method: &str) -> bool {
        self.routed_accounts
            .as_ref()
            .is_some_and(|methods| methods.iter().any(|listed| listed == method))
            && (method != "apikey" || self.runner_owned())
    }

    pub fn runner_owned(&self) -> bool {
        self.follows_account_choice == Some(true)
            && self
                .routed_accounts
                .as_ref()
                .is_some_and(|methods| methods.iter().any(|method| method == "apikey"))
    }

    pub fn from_sources(
        runner_module: String,
        description: Option<&Value>,
        follows_account_choice: Option<bool>,
    ) -> Self {
        Self::from_sources_logging(runner_module, description, follows_account_choice, |line| {
            eprintln!("{line}");
        })
    }

    fn from_sources_logging(
        runner_module: String,
        description: Option<&Value>,
        follows_account_choice: Option<bool>,
        emit: impl FnOnce(String),
    ) -> Self {
        let routed_accounts = description.and_then(|description| {
            if !description["capabilities"]
                .as_array()?
                .iter()
                .any(|group| group == "routed_accounts")
            {
                return None;
            }
            let methods: Vec<String> =
                serde_json::from_value(description.get("routed_accounts")?.clone()).ok()?;
            cortexkit_role_llm_runner::describe::check_routed_accounts(&methods).ok()?;
            Some(methods)
        });
        let admission_reports = description.is_some_and(|description| {
            description["capabilities"]
                .as_array()
                .is_some_and(|groups| groups.iter().any(|group| group == "admission_reports"))
        });
        let ownership = Self {
            runner_module,
            routed_accounts,
            follows_account_choice,
            admission_reports,
        };
        if ownership
            .routed_accounts
            .as_ref()
            .is_some_and(|methods| methods.iter().any(|method| method == "apikey"))
            && follows_account_choice != Some(true)
        {
            // Consumers can be replaced on reconnect. Keep the declaration
            // history for the process, not for one transport or admitted send.
            static LOGGED: std::sync::OnceLock<
                std::sync::Mutex<std::collections::HashSet<String>>,
            > = std::sync::OnceLock::new();
            let declaration = serde_json::to_string(&(
                &ownership.runner_module,
                description,
                follows_account_choice,
            ))
            .expect("runner declaration is JSON");
            let first = LOGGED
                .get_or_init(Default::default)
                .lock()
                .expect("runner declaration logs poisoned")
                .insert(declaration);
            if first {
                emit(format!("[{PREFRONTAL_MODULE_ID}] WARN: runner {} lists apikey in routed_accounts without follows_account_choice; core retains its key pool", ownership.runner_module));
            }
        }
        ownership
    }

    /// Optional-field projection must use the same ownership as pool admission,
    /// even if the shared describe cache was refreshed while preparing the send.
    pub fn project_description(&self, description: &mut Option<Value>) {
        if self.routed_accounts.is_some() {
            let description = description.get_or_insert_with(|| serde_json::json!({}));
            if !description["capabilities"].is_array() {
                description["capabilities"] = serde_json::json!([]);
            }
            let groups = description["capabilities"].as_array_mut().unwrap();
            if !groups.iter().any(|group| group == "routed_accounts") {
                groups.push(Value::String("routed_accounts".into()));
            }
        }
        if let Some(description) = description.as_mut() {
            description["routed_accounts"] = serde_json::json!(self
                .routed_accounts
                .as_ref()
                .map(|methods| methods
                    .iter()
                    .filter(|method| self.routes_method(method))
                    .collect::<Vec<_>>())
                .unwrap_or_default());
        }
    }
}

/// Declaration members the pinned routing role accepts: every capability group
/// it knows. Routing's catalog `provides` carries only role names, so the live
/// router's groups are not visible there; the declaration is always checked
/// against the pinned role. A member routing accepts, such as a consumer
/// `title`, never breaks this read; genuinely unknown members still refuse the
/// slot.
const ROUTING_DECLARATION_CAPABILITIES: &[&str] = cortexkit_role_routing::capabilities::KNOWN;

/// `follows_account_choice` for `runner_module` from its nonce-verified catalog
/// declaration, checked against the members the pinned routing role accepts.
pub(super) fn declaration_follows_account_choice(
    modules: &[subc_control::CatalogEntry],
    runner_module: &str,
) -> Option<bool> {
    let declarations: Value = modules
        .iter()
        .find(|entry| entry.module_id == runner_module && entry.nonce_verified)
        .and_then(|entry| serde_json::to_value(&entry.role_declarations).ok())?;
    let slot = declarations.get(cortexkit_role_routing::ROLE_DECLARATIONS_KEY)?;
    let capabilities: Vec<String> = ROUTING_DECLARATION_CAPABILITIES
        .iter()
        .map(ToString::to_string)
        .collect();
    cortexkit_role_routing::parse_consumer_declarations_serving(slot, &capabilities)
        .ok()?
        .runner
        .map(|runner| runner.follows_account_choice)
}

/// Build auth settings shared by worker and frozen-send serializers. Capability
/// projection runs before the wire request is journaled, so a replay keeps the
/// same account policy as its first send.
pub(super) fn prepare(
    payload: &Value,
    request: &mut Value,
    pin: Option<crate::routing_wire::RunnerAuthPin>,
) -> Result<(), super::LlmRunnerConsumerError> {
    if let Some(auth) = payload.get("auth").filter(|auth| !auth.is_null()) {
        if !auth.is_object() {
            return Err(super::msg("session.send payload auth must be an object"));
        }
        request["auth"] = auth.clone();
    }
    if let Some(pin) = pin {
        request["auth"] = serde_json::json!(pin);
    }
    if request.get("route_decision_id").is_some() {
        let route = payload.get("account_route").cloned().or_else(|| {
            let model = payload.get("model")?;
            model.get("account_route").cloned().or_else(|| {
                // providerID/modelID are core's selected routing identity. The
                // plain provider/model in runner.model are native vendor names
                // and must never be used to reconstruct the selected account route.
                Some(serde_json::json!(AccountRoute::new(
                    model.get("providerID")?.as_str()?,
                    model.get("modelID")?.as_str()?,
                )))
            })
        });
        if let Some(route) = route {
            let route: AccountRoute = serde_json::from_value(route)
                .map_err(|error| super::msg(format!("invalid routing account_route: {error}")))?;
            route.check().map_err(super::msg)?;
            request["account_route"] = serde_json::json!(route);
        }
    }
    Ok(())
}

/// Account ownership is advertised by the runner, independently for each
/// sign-in method. Older runners keep receiving the account they accept today.
pub(super) fn routes_method(description: Option<&Value>, method: &str) -> bool {
    description.is_some_and(|description| {
        description["capabilities"]
            .as_array()
            .is_some_and(|groups| groups.iter().any(|group| group == "routed_accounts"))
            && description["routed_accounts"]
                .as_array()
                .is_some_and(|methods| methods.iter().any(|listed| listed == method))
    })
}

pub(super) fn project(params: &mut Value, description: Option<&Value>) {
    let runner_owned = params
        .get("auth")
        .and_then(|auth| auth.get("method"))
        .and_then(Value::as_str)
        .is_some_and(|method| routes_method(description, method));
    if runner_owned {
        params["auth"]
            .as_object_mut()
            .expect("auth method has an object")
            .remove("account");
    }
    let route_group = description.is_some_and(|description| {
        description["capabilities"]
            .as_array()
            .is_some_and(|groups| groups.iter().any(|group| group == "account_route"))
    });
    let has_decision = params["route_decision_id"]
        .as_str()
        .is_some_and(|decision| !decision.is_empty());
    if !(runner_owned && route_group && has_decision) {
        if let Some(params) = params.as_object_mut() {
            params.remove("account_route");
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn send_promote_account_ownership_and_send_projection_are_unchanged() {
        crate::llm_runner_consumer::send_promote_describe_tests::unchanged(|description| {
            let mut projected = Vec::new();
            for method in ["apikey", "oauth", "chatgpt", "unknown"] {
                let mut params = serde_json::json!({"auth":{"method":method,"account":"work"},
                    "route_decision_id":"decision","account_route":{"credential_id":"pin"}});
                let routed = super::routes_method(Some(description), method);
                assert!(!routed);
                super::project(&mut params, Some(description));
                projected.push((routed, params));
            }
            let ownership = [None, Some(false), Some(true)].map(|follows| {
                let value = super::AccountOwnership::from_sources(
                    "thalamus".into(),
                    Some(description),
                    follows,
                );
                assert!(value.admission_reports);
                (
                    value.runner_owned(),
                    value.routed_accounts,
                    value.follows_account_choice,
                    value.admission_reports,
                )
            });
            (ownership, projected)
        });
    }

    #[test]
    fn fork_answer_account_ownership_and_send_projection_are_unchanged() {
        crate::llm_runner_consumer::broca_fork_answer_tests::unchanged(|description| {
            let mut projected = Vec::new();
            for method in ["apikey", "oauth", "chatgpt", "unknown"] {
                for decision in ["", "decision"] {
                    let mut params = serde_json::json!({"auth":{"method":method,"account":"work"},
                        "route_decision_id":decision,"account_route":{"credential_id":"pin"}});
                    let routed = super::routes_method(Some(description), method);
                    assert_eq!(routed, method != "unknown");
                    super::project(&mut params, Some(description));
                    projected.push((routed, params));
                }
            }
            let ownership = [None, Some(false), Some(true)].map(|follows| {
                let value = super::AccountOwnership::from_sources(
                    "broca".into(),
                    Some(description),
                    follows,
                );
                assert!(value.admission_reports);
                (
                    value.runner_owned(),
                    value.routed_accounts,
                    value.follows_account_choice,
                    value.admission_reports,
                )
            });
            (ownership, projected)
        });
    }

    use super::*;
    use crate::llm_runner_consumer::LlmRunnerConsumer;
    use serde_json::json;

    fn projected(description: Value) -> Value {
        let mut params = json!({"auth":{"method":"apikey","account":"work"}});
        LlmRunnerConsumer::project_send_capabilities(
            "session",
            &mut params,
            Some(description),
            false,
        )
        .unwrap();
        params
    }

    #[test]
    fn broca_routing_all_sign_in_kinds_names_no_account() {
        let description = json!({"capabilities":["routed_accounts"],"routed_accounts":["oauth","chatgpt","apikey"]});
        for method in ["oauth", "chatgpt", "apikey"] {
            assert!(routes_method(Some(&description), method));
            let mut params = json!({"auth":{"method":method,"account":"work"}});
            project(&mut params, Some(&description));
            assert!(params["auth"].get("account").is_none());
            assert_eq!(params["auth"]["method"], method);
        }
        assert_eq!(projected(description)["auth"], json!({"method":"apikey"}));
    }

    #[test]
    fn missing_apikey_keeps_the_named_account_without_refusal() {
        let description =
            json!({"capabilities":["routed_accounts"],"routed_accounts":["oauth","chatgpt"]});
        assert!(!routes_method(Some(&description), "apikey"));
        assert_eq!(
            projected(description)["auth"],
            json!({"method":"apikey","account":"work"})
        );
    }

    #[test]
    fn runner_without_group_keeps_the_named_account_without_refusal() {
        let description = json!({"capabilities":[],"routed_accounts":["apikey"]});
        assert!(!routes_method(Some(&description), "apikey"));
        assert_eq!(
            projected(description)["auth"],
            json!({"method":"apikey","account":"work"})
        );
        assert!(!routes_method(None, "apikey"));
    }
}

#[cfg(test)]
mod continuation_tests {
    use super::*;
    use crate::llm_runner_consumer::*;
    use crate::routing_cooldown::{
        PoolCallError, RouteCooldownRecorder, RouteCooldownUpdate, RouteSelectInput,
        RouteSelectResult,
    };
    use serde_json::json;
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };

    struct Description(Value);
    impl RawCallTransport for Description {
        fn call<'a>(
            &'a self,
            _target: RouteTarget,
            _identity: BindIdentity,
            body: Vec<u8>,
            _options: CallOptions,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>,
        > {
            let body: Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(body["method"], "role.describe");
            let reply = serde_json::to_vec(&json!({"result":self.0})).unwrap();
            Box::pin(async move { Ok(reply) })
        }
    }
    struct Reads(AtomicUsize);
    impl RouteCooldownRecorder for Reads {
        fn record_cooldown<'a>(
            &'a self,
            _update: RouteCooldownUpdate,
        ) -> crate::peer_presence::BoxFuture<'a, Result<(), String>> {
            panic!("no cooldown")
        }
        fn select_route<'a>(
            &'a self,
            _input: RouteSelectInput,
        ) -> crate::peer_presence::BoxFuture<'a, Result<RouteSelectResult, String>> {
            panic!("resume must not select")
        }
        fn revalidate_worker_account<'a>(
            &'a self,
            _input: RouteSelectInput,
            _pin: &'a str,
            credential: &'a str,
        ) -> crate::peer_presence::BoxFuture<'a, Result<Option<RouteSelectResult>, PoolCallError>>
        {
            assert_eq!(credential, "apikey:vendor:work");
            self.0.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(None) })
        }
    }

    #[tokio::test]
    async fn resumed_accounts_follow_the_runners_own_declaration() {
        for (description, expected_reads) in [
            (
                json!({"capabilities":["routed_accounts"],"routed_accounts":["oauth","chatgpt","apikey"]}),
                0,
            ),
            (
                json!({"capabilities":["routed_accounts"],"routed_accounts":["oauth","chatgpt"]}),
                1,
            ),
            (json!({"capabilities":[]}), 1),
        ] {
            let scratch = prefrontal_core_store::ScratchDir::new("routed-account-resume");
            let store = crate::test_support::runner::store_with_broca_task(&scratch, "session");
            let consumer = Arc::new(
                crate::test_support::runner::consumer_with_raw_call_transport(Arc::new(
                    Description(description.clone()),
                )),
            );
            let reads = Arc::new(Reads(AtomicUsize::new(0)));
            let executor = LlmRunnerEffectExecutor::new(
                consumer,
                store,
                scratch.path().to_path_buf(),
                Default::default(),
            )
            .with_routing_recorder(reads.clone());
            let model = json!({"providerID":"vendor","modelID":"model","runner":{"provider":"vendor","model":"model","auth":{"method":"apikey","account":"work"}}});
            let task = ManagerTaskRecord {
                background_task_id: "task".into(),
                model_json: Some(model.to_string()),
                routing_json: Some(json!({"decisionID":"decision","consumer":"mason"}).to_string()),
                ..Default::default()
            };
            let result = executor
                .revalidate_worker_account(&task, &model, "resume")
                .await;
            match result {
                Ok(refreshed) => assert_eq!(refreshed.model_json, task.model_json),
                Err(_) => panic!("declaration fallback must not refuse a resume"),
            };
            assert_eq!(reads.0.load(Ordering::SeqCst), expected_reads);
            let mut send =
                json!({"auth":{"method":"apikey","account":"work"},"route_decision_id":"decision"});
            project(&mut send, Some(&description));
            assert_eq!(send["auth"].get("account").is_some(), expected_reads == 1);
            assert_eq!(send["route_decision_id"], "decision");
        }
    }

    #[tokio::test]
    async fn frozen_send_wire_preparation_obeys_each_runner_advertisement() {
        for (description, named) in [
            (
                json!({"capabilities":["routed_accounts"],"routed_accounts":["oauth","chatgpt","apikey"]}),
                false,
            ),
            (
                json!({"capabilities":["routed_accounts"],"routed_accounts":["oauth","chatgpt"]}),
                true,
            ),
            (json!({"capabilities":[]}), true),
        ] {
            let consumer = crate::test_support::runner::consumer_with_raw_call_transport(Arc::new(
                Description(description),
            ));
            let scratch = prefrontal_core_store::ScratchDir::new("routed-frozen-wire");
            let request = consumer
                .prepare_raw_send(
                    scratch.path(),
                    "consult-session",
                    json!({
                        "send_id":"frozen-send", "model":{"provider":"vendor","model":"model"},
                        "auth":{"method":"apikey","account":"work"}, "route_decision_id":"decision"
                    }),
                )
                .await
                .expect("unlisted methods retain today's accepted auth");
            assert_eq!(request["auth"].get("account").is_some(), named);
            assert_eq!(request["auth"]["method"], "apikey");
            assert_eq!(request["route_decision_id"], "decision");
        }
    }

    #[tokio::test]
    async fn every_routed_launch_family_gates_named_accounts_by_the_runners_declaration() {
        let scratch = prefrontal_core_store::ScratchDir::new("launch-account-declarations");
        let native = json!({"provider":"anthropic","model":"model","pool":"anthropic-platform",
            "auth":{"method":"apikey","account":"work"}});
        let model = json!({"providerID":"anthropic-platform","modelID":"model","runner":native});
        let task = ManagerTaskRecord {
            background_task_id: "mason-matrix".into(),
            model_json: Some(model.to_string()),
            routing_json: Some(
                json!({"decisionID":"launch-decision","decisionSurface":"v1"}).to_string(),
            ),
            ..Default::default()
        };
        let mason = prepare_task_worker_send(
            &task,
            "mason-matrix",
            "mason-send",
            json!({"prompt":"work"}),
            SendDelivery::Queue,
            &mut LlmRunnerRunState::default(),
        )
        .unwrap();
        let consult: Value = serde_json::from_str(
            &build_send_payload(
                "consult-matrix",
                "consult-send",
                json!({"prompt":"work","model":model,"route_decision_id":"launch-decision"}),
                json!([]),
            )
            .unwrap(),
        )
        .unwrap();
        let lane = inherited_send_request(
            "lane-matrix",
            "lane-send",
            json!({"prompt":"work","model":model,"route_decision_id":"launch-decision"}),
        )
        .unwrap();
        let requests = [
            ("mason", mason),
            ("consult-seat", consult),
            ("sidekick-lane", lane),
        ];
        let mut checked = 0;
        for (description, named) in [
            (json!({"majors":[1],"capabilities":[]}), true),
            (
                json!({"majors":[1],"capabilities":["routed_accounts","account_route"],"routed_accounts":["oauth","chatgpt","apikey"]}),
                false,
            ),
        ] {
            for (family, request) in &requests {
                let consumer = crate::test_support::runner::consumer_with_raw_call_transport(
                    Arc::new(Description(description.clone())),
                );
                let wire = consumer
                    .prepare_raw_send(scratch.path(), family, request.clone())
                    .await
                    .unwrap_or_else(|error| {
                        panic!("{family}: declaration gating must not introduce a refusal: {error}")
                    });
                assert_eq!(wire["auth"].get("account").is_some(), named, "{family}");
                if named {
                    assert_eq!(wire["auth"]["account"], "work", "{family}");
                    assert!(wire.get("account_route").is_none(), "{family}");
                } else {
                    assert_eq!(wire["auth"], json!({"method":"apikey"}), "{family}");
                    assert_eq!(
                        wire["account_route"],
                        json!({"provider":"anthropic-platform","model":"model"}),
                        "{family}"
                    );
                }
                assert_eq!(wire["model"]["provider"], "anthropic", "{family}");
                assert_eq!(wire.get("cache"), request.get("cache"), "{family}");
                let mut negotiated = wire.clone();
                crate::cache_policy::project_send(
                    &mut negotiated,
                    Some(
                        &json!({"majors":[{"version":"llm-runner/v1"}],"capabilities":["cache_policy"]}),
                    ),
                    true,
                    cortexkit_role_llm_runner::cache::Cache::new(),
                );
                let typed: cortexkit_role_llm_runner::send::SendRequest =
                    serde_json::from_value(negotiated).unwrap();
                assert_eq!(
                    typed.route_decision_id.as_deref(),
                    Some("launch-decision"),
                    "{family}"
                );
                checked += 1;
            }
        }
        assert_eq!(checked, 6);
    }
}

#[cfg(test)]
mod ownership_record_tests {
    use crate::llm_runner_consumer::{
        pinned_credential_for_run, runner_owned_run, LlmRunnerRunState, RecordedSend,
    };
    use serde_json::json;

    #[test]
    fn apikey_ownership_requires_both_valid_admission_sources() {
        let description = json!({"capabilities":["routed_accounts","admission_reports"],"routed_accounts":["apikey"]});
        for flag in [None, Some(false), Some(true)] {
            let ownership =
                super::AccountOwnership::from_sources("runner".into(), Some(&description), flag);
            assert_eq!(ownership.runner_owned(), flag == Some(true));
            assert_eq!(ownership.routed_accounts, Some(vec!["apikey".into()]));
            assert_eq!(ownership.follows_account_choice, flag);
            assert!(ownership.admission_reports);
        }
        for description in [
            None,
            Some(json!({"capabilities":[],"routed_accounts":["apikey"]})),
            Some(json!({"capabilities":["routed_accounts"],"routed_accounts":["apikey","apikey"]})),
            Some(json!({"capabilities":["routed_accounts"],"routed_accounts":["APIKEY"]})),
            Some(json!({"capabilities":["routed_accounts"],"routed_accounts":[]})),
            Some(json!({"capabilities":["routed_accounts"],"routed_accounts":["oauth","chatgpt"]})),
        ] {
            assert!(!super::AccountOwnership::from_sources(
                "runner".into(),
                description.as_ref(),
                Some(true)
            )
            .runner_owned());
        }
    }

    #[test]
    fn apikey_warning_logs_once_per_runner_declaration() {
        let original =
            json!({"capabilities":["routed_accounts"],"routed_accounts":["apikey"],"version":"1"});
        let mut changed = original.clone();
        changed["version"] = json!("2");
        let mut lines = Vec::new();
        for (runner, description, flag) in [
            ("declaration-log-test", &original, None),
            ("declaration-log-test", &original, None),
            ("declaration-log-test", &changed, None),
            ("declaration-log-test", &original, None),
            ("declaration-log-test", &original, Some(false)),
            ("declaration-log-other", &original, None),
            ("declaration-log-test", &original, Some(true)),
        ] {
            super::AccountOwnership::from_sources_logging(
                runner.into(),
                Some(description),
                flag,
                |line| lines.push(line),
            );
        }
        assert_eq!(lines.len(), 4, "{lines:?}");
        assert_eq!(lines[0], prefrontal_core::module_name!("[", "] WARN: runner declaration-log-test lists apikey in routed_accounts without follows_account_choice; core retains its key pool"));
    }

    #[test]
    fn runner_owned_send_survives_restart_without_inventing_a_default_credential() {
        let send = RecordedSend {
            send_id: "owned-send".into(),
            request:
                json!({"model":{"provider":"vendor","model":"model"},"auth":{"method":"apikey"}})
                    .into(),
            project_root: None,
            scope: None,
        };
        let mut state = LlmRunnerRunState::default();
        state.last_send = Some(send.clone());
        state.run_sends.insert("run".into(), send);
        state.runner_owned_sends.insert("owned-send".into());
        state.account_ownership.insert(
            "owned-send".into(),
            super::AccountOwnership {
                runner_module: "broca".into(),
                routed_accounts: Some(vec!["apikey".into()]),
                follows_account_choice: Some(true),
                admission_reports: true,
            },
        );
        let encoded = serde_json::to_string(&state).unwrap();
        let mut restored: LlmRunnerRunState = serde_json::from_str(&encoded).unwrap();
        assert!(runner_owned_run(&restored, Some("run")));
        assert!(!runner_owned_run(&restored, Some("unrecorded-run")));
        assert_eq!(pinned_credential_for_run(&restored, Some("run")), None);
        restored.account_ownership.clear();
        assert!(
            !runner_owned_run(&restored, Some("run")),
            "an old apikey marker without the two source readings cannot transfer ownership"
        );
        assert_eq!(
            pinned_credential_for_run(&restored, Some("run")).as_deref(),
            Some("apikey:vendor")
        );
    }
}

#[cfg(test)]
mod account_route_tests {
    use super::*;
    use crate::llm_runner_consumer::*;
    use cortexkit_role_llm_runner::send::{AccountRoute, SendRequest};
    use serde_json::json;

    fn description() -> Value {
        json!({"capabilities":["routed_accounts","account_route"],"routed_accounts":["oauth","chatgpt","apikey"]})
    }
    fn model(provider: &str, model: &str) -> Value {
        json!({"providerID":provider,"modelID":model,"runner":{
            "provider":"pool-vendor","model":model,"pool":provider,
            "auth":{"method":"apikey","account":"held-key"}
        }})
    }
    fn request() -> Value {
        serde_json::from_str(&build_send_payload("session","send",json!({
            "prompt":"work","model":model("pool-provider","model"),"route_decision_id":"decision"
        }),json!([])).unwrap()).unwrap()
    }

    #[test]
    fn typed_account_route_uses_the_selected_alias_not_the_vendor_target() {
        let mut wire = request();
        LlmRunnerConsumer::project_send_capabilities(
            "session",
            &mut wire,
            Some(description()),
            false,
        )
        .unwrap();
        let typed: SendRequest = serde_json::from_value(wire.clone()).unwrap();
        let expected = SendRequest::new("send", "work")
            .with_account_route(AccountRoute::new("pool-provider", "model"));
        assert_eq!(typed.account_route, expected.account_route);
        assert_eq!(typed.route_decision_id.as_deref(), Some("decision"));
        assert!(!typed.runner_params.contains_key("account_route"));
        assert_eq!(wire["model"]["provider"], "pool-vendor");
        assert_eq!(wire["auth"], json!({"method":"apikey"}));
        assert_eq!(
            wire["account_route"],
            json!({"provider":"pool-provider","model":"model"})
        );
    }

    #[test]
    fn account_route_requires_its_group_and_the_sends_listed_sign_in_method() {
        for (desc, named) in [
            (
                json!({"capabilities":["routed_accounts"],"routed_accounts":["apikey"]}),
                false,
            ),
            (
                json!({"capabilities":["routed_accounts","account_route"],"routed_accounts":["oauth","chatgpt"]}),
                true,
            ),
            (
                json!({"capabilities":["account_route"],"routed_accounts":["apikey"]}),
                true,
            ),
            (json!({"capabilities":[]}), true),
        ] {
            let mut wire = request();
            LlmRunnerConsumer::project_send_capabilities("session", &mut wire, Some(desc), false)
                .unwrap();
            assert!(wire.get("account_route").is_none());
            assert_eq!(wire["auth"].get("account").is_some(), named);
            let typed: SendRequest = serde_json::from_value(wire).unwrap();
            assert!(typed.account_route.is_none());
        }
        let mut no_decision = request();
        no_decision
            .as_object_mut()
            .unwrap()
            .remove("route_decision_id");
        project(&mut no_decision, Some(&description()));
        assert!(no_decision.get("account_route").is_none());
    }

    #[test]
    fn account_route_is_fixed_in_the_admitting_request_across_replay_restart_and_joins() {
        let mut task = ManagerTaskRecord {
            background_task_id: "task".into(),
            model_json: Some(model("pool-provider", "model").to_string()),
            routing_json: Some(
                json!({"decisionID":"first-decision","decisionSurface":"v1"}).to_string(),
            ),
            ..Default::default()
        };
        let mut state = LlmRunnerRunState::default();
        let mut first = prepare_task_worker_send(
            &task,
            "session",
            "first",
            json!({"prompt":"work"}),
            SendDelivery::Queue,
            &mut state,
        )
        .unwrap();
        LlmRunnerConsumer::project_send_capabilities(
            "session",
            &mut first,
            Some(description()),
            false,
        )
        .unwrap();
        state.last_send.as_mut().unwrap().request = first.clone().into();
        state
            .run_sends
            .insert("run".into(), state.last_send.as_ref().unwrap().clone());
        state.active_run_id = Some("run".into());
        let mut restored: LlmRunnerRunState =
            serde_json::from_str(&serde_json::to_string(&state).unwrap()).unwrap();
        task.model_json = Some(model("different-pool", "next-model").to_string());
        task.routing_json =
            Some(json!({"decisionID":"next-decision","decisionSurface":"v1"}).to_string());
        let replay = prepare_task_worker_send_or_replay(
            &task,
            None,
            "session",
            "first",
            json!({"prompt":"wrong new body"}),
            SendDelivery::Queue,
            Some(&first),
            &mut restored,
        )
        .unwrap();
        assert_eq!(replay, first);
        assert_eq!(
            replay["account_route"],
            json!({"provider":"pool-provider","model":"model"})
        );
        let join = prepare_task_worker_send(
            &task,
            "session",
            "join",
            json!({"prompt":"also","account_route":{"provider":"wrong","model":"wrong"}}),
            SendDelivery::Steer,
            &mut restored,
        )
        .unwrap();
        assert!(join.get("account_route").is_none());
        assert!(join.get("route_decision_id").is_none());
        let mut next = prepare_task_worker_send(
            &task,
            "session",
            "next",
            json!({"prompt":"next run"}),
            SendDelivery::Queue,
            &mut restored,
        )
        .unwrap();
        LlmRunnerConsumer::project_send_capabilities(
            "session",
            &mut next,
            Some(description()),
            false,
        )
        .unwrap();
        assert_eq!(
            next["account_route"],
            json!({"provider":"different-pool","model":"next-model"})
        );
        assert_eq!(next["route_decision_id"], "next-decision");
    }
}
