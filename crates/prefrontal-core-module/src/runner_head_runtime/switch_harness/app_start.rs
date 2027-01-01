use std::time::Duration;

use prefrontal_base::harness_move::ports::{
    Answer, CallFailure, CallResult, Commit, ComposedPlan, FirstSend, FirstSendReceipt, Refused,
    Start,
};
use prefrontal_base::llm_runner_consumer::is_first_party_anthropic;
use prefrontal_core_store::runner_head_typed::PreparedFirstSend;

use super::*;
use crate::fetch_plan::{admission::compaction_undecided, plan::FetchPlan};
use crate::harness_move_clients::model_runner::start_failure;
use crate::routing_cooldown::RouteCooldownRecorder;

const MODEL_LIST_WAITS: [Duration; 4] = [
    Duration::from_secs(1),
    Duration::from_secs(2),
    Duration::from_secs(4),
    Duration::from_secs(8),
];

fn not_sent(error: impl std::fmt::Debug) -> CallFailure {
    CallFailure::transport("not_sent", format!("{error:?}"), true)
}

#[async_trait]
impl Start for ManagerRuntime {
    /// From the model facts that also size the evidence package of a review. A
    /// model's window holds its input and its longest answer.
    async fn input_limit(&self, _: &str, model: &Value) -> Option<u64> {
        let (provider, model) = (model["provider"].as_str()?, model["model"].as_str()?);
        model_input_limit(self.routing_recorder().as_ref(), provider, model).await
    }

    async fn plans_compaction(&self, staged: &RunnerHeadBinding) -> CallResult<bool> {
        let (plan, modules) = self.compose_staged(staged).await?;
        if let Some(module) =
            compaction_undecided(&plan, &modules, &staged.harness, &staged.runner_module)
        {
            return Err(CallFailure::transport(
                "module_absent",
                format!("{module} isn't answering, so nobody can say whether the new chat gets a compaction provider"),
                true,
            ));
        }
        Ok(!plan.value["compaction_item"].is_null())
    }

    async fn commit_thalamus(&self, switch_id: &str) -> CallResult<Commit> {
        let row = load(&self.store, switch_id).map_err(not_sent)?;
        let destination = row
            .destination
            .filter(|binding| row.origin == "app" && binding.runner_module == RUNNER)
            .ok_or_else(|| not_sent("no staged Thalamus destination"))?;
        match commit(&self.store, self, switch_id, &destination.native_session).await {
            Ok(_) => Ok(Commit::Committed),
            Err(error) => match error.code.as_str() {
                MEMORY_LEFT_BEHIND => Ok(Commit::MemoryLeftBehind),
                "runner_head_switch_store"
                | "runner_head_switch_draining"
                | "runner_head_switch_plan_failed" => Err(not_sent(error.message)),
                "runner_head_switch_host_plan_mismatch" => Err(CallFailure::UnreadableReply),
                _ => Err(start_failure(error)),
            },
        }
    }

    async fn compose_broca(&self, _: &str, staged: &RunnerHeadBinding) -> CallResult<ComposedPlan> {
        let (composed, _) = self.compose_staged(staged).await?;
        // The driver pins this plan in the switch before attempting the send.
        Ok(ComposedPlan {
            plan: composed.value,
            identity: composed.identity,
            route_projection: composed.head_route_projection,
        })
    }

    async fn first_send(
        &self,
        pinned: &RunnerHeadBinding,
        request: &FirstSend,
    ) -> CallResult<Answer<FirstSendReceipt, Refused>> {
        let (port, _) = self
            .staged_runner_port(pinned, true)
            .await
            .map_err(not_sent)?;
        self.hold_staged_chat(pinned, &port).await;
        self.admit_fonso_send(&pinned.agent_id).map_err(not_sent)?;
        send_first(&port, pinned, request).await
    }

    async fn first_send_status(
        &self,
        pinned: &RunnerHeadBinding,
        send_id: &str,
    ) -> CallResult<FirstSendReceipt> {
        let (port, _) = self
            .staged_runner_port(pinned, true)
            .await
            .map_err(not_sent)?;
        read_first_send_status(&port, send_id).await
    }

    async fn register(&self, _: &str, destination: &RunnerHeadBinding) -> CallResult<()> {
        SwitchRunner::register(self, destination)
            .await
            .map_err(start_failure)
    }

    async fn end_binding(&self, switch_id: &str, source: &RunnerHeadBinding) -> CallResult<()> {
        let row = load(&self.store, switch_id).map_err(not_sent)?;
        SwitchRunner::end_binding(self, source, row.source_epoch)
            .await
            .map_err(start_failure)
    }
}

impl ManagerRuntime {
    /// The plan a staged session is started with, and the module catalog it was
    /// composed from.
    async fn compose_staged(
        &self,
        staged: &RunnerHeadBinding,
    ) -> CallResult<(FetchPlan, Vec<Value>)> {
        let (mut port, scope) = self
            .staged_runner_port(staged, true)
            .await
            .map_err(not_sent)?;
        let reply = port.describe().await.map_err(start_failure)?;
        let describe =
            check_runner_head_describe(&staged.runner_module, Ok(reply)).map_err(start_failure)?;
        if !crate::fetch_plan::admission::describe_advertises_plans(&describe) {
            return Err(CallFailure::UnreadableReply);
        }
        let model = runner_head::binding_model(staged).map_err(not_sent)?;
        let probe = self
            .store
            .runner_head_is_probe(&scope.agent_id)
            .map_err(not_sent)?;
        self.compose_runner_head_plan_on_catalog(
            Path::new(&staged.project_root),
            &staged.runner_module,
            &model,
            runner_capabilities(&describe),
            scope,
            true,
            &describe,
            probe,
            ProviderWait::All,
        )
        .await
        .map_err(not_sent)
    }
}

/// A catalog limit lets the source report whether it measured a request that
/// won't fit. Wait briefly for the list if it is still loading.
async fn model_input_limit(
    routing: &dyn RouteCooldownRecorder,
    provider: &str,
    model: &str,
) -> Option<u64> {
    let key = format!("{provider}/{model}");
    if routing.cached_budget_fact(&key).is_none() {
        // Reading a fact loads the list. Its own answer lacks the longest answer.
        let _ = routing.model_fact(provider, model).await;
        for wait in MODEL_LIST_WAITS {
            if routing.cached_budget_fact(&key).is_some() {
                break;
            }
            // Readers don't repeat a failed read for a minute, so ask for it.
            let _ = routing.refresh_catalog_event().await;
            tokio::time::sleep(wait).await;
        }
    }
    let mut fact = routing.cached_budget_fact(&key)?;
    if !fact.known {
        // Paid first-party keys can have a routing name the catalog does not use.
        let provider = match provider {
            "openai-platform" => "openai",
            key if key != "anthropic" && is_first_party_anthropic(key) => "anthropic",
            _ => return None,
        };
        fact = routing.cached_budget_fact(&format!("{provider}/{model}"))?;
        if !fact.known {
            return None;
        }
    }
    input_tokens(fact.context_window?, fact.max_output_tokens)
}

fn input_tokens(window: u64, longest_answer: Option<u64>) -> Option<u64> {
    window
        .checked_sub(longest_answer.unwrap_or(0))
        .filter(|tokens| *tokens > 0)
}

async fn send_first(
    port: &dyn RunnerHeadPort,
    pinned: &RunnerHeadBinding,
    request: &FirstSend,
) -> CallResult<Answer<FirstSendReceipt, Refused>> {
    let params = first_send_params(pinned, request)?;
    let reply = port.call(runner_head::OP_SESSION_SEND, params).await;
    crate::harness_move_clients::model_runner::decode_start_send(reply)
}

async fn read_first_send_status(
    port: &dyn RunnerHeadPort,
    send_id: &str,
) -> CallResult<FirstSendReceipt> {
    let reply = port
        .call(
            cortexkit_role_llm_runner::ops::SESSION_SEND_STATUS,
            json!({"send_id": send_id}),
        )
        .await;
    crate::harness_move_clients::model_runner::decode_start_send_status(reply)
}

fn first_send_params(pinned: &RunnerHeadBinding, request: &FirstSend) -> CallResult<Value> {
    // The live head still points to the old chat until cutover finishes. Use
    // the switch's pinned plan and sealed model, plus its fixed send id and
    // prompt, so a replay still sends the same request to the new chat.
    let params = json!({
        "send_id": request.send_id,
        "prompt": request.prompt,
        "model": pinned.model,
        "plan": pinned.plan,
    });
    let prepared = PreparedFirstSend::new(&pinned.plan_identity, &params).map_err(not_sent)?;
    if prepared.plan().identity().is_empty() || prepared.send_id().is_empty() {
        return Err(not_sent("first send is missing its pinned plan or send id"));
    }
    Ok(params)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::routing_cooldown::{
        RouteCooldownUpdate, RouteModelFact, RouteSelectInput, RouteSelectResult,
    };
    use futures_util::future::BoxFuture;

    #[test]
    fn the_input_limit_leaves_room_for_the_longest_answer() {
        assert_eq!(input_tokens(200_000, Some(64_000)), Some(136_000));
        assert_eq!(input_tokens(200_000, None), Some(200_000));
        assert_eq!(input_tokens(8_000, Some(8_000)), None);
        assert_eq!(input_tokens(8_000, Some(9_000)), None);
    }

    /// The first read of the list fails, and only a refresh gets it.
    #[derive(Default)]
    struct ColdRouting {
        refreshed: std::sync::atomic::AtomicBool,
        known_routes: &'static [&'static str],
    }

    impl RouteCooldownRecorder for ColdRouting {
        fn cached_budget_fact(&self, route: &str) -> Option<RouteModelFact> {
            if !self.refreshed.load(std::sync::atomic::Ordering::SeqCst) {
                return None;
            }
            let known = self.known_routes.contains(&route);
            Some(RouteModelFact {
                known,
                supports_vision: None,
                family: None,
                family_source: None,
                max_output_tokens: known.then_some(128_000),
                context_window: known.then_some(1_000_000),
            })
        }

        fn model_fact<'a>(
            &'a self,
            _: &'a str,
            _: &'a str,
        ) -> BoxFuture<'a, Result<RouteModelFact, String>> {
            Box::pin(async { Err("starting".into()) })
        }

        fn refresh_catalog_event(&self) -> BoxFuture<'_, Result<(), String>> {
            self.refreshed
                .store(true, std::sync::atomic::Ordering::SeqCst);
            Box::pin(async { Ok(()) })
        }

        fn record_cooldown(&self, _: RouteCooldownUpdate) -> BoxFuture<'_, Result<(), String>> {
            unreachable!("a model's size records no cooldown")
        }

        fn select_route(
            &self,
            _: RouteSelectInput,
        ) -> BoxFuture<'_, Result<RouteSelectResult, String>> {
            unreachable!("a model's size selects no route")
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_model_list_that_is_still_loading_does_not_cost_a_summary() {
        let routing = ColdRouting {
            known_routes: &["anthropic/claude-haiku-5-5"],
            ..ColdRouting::default()
        };
        let limit = model_input_limit(&routing, "anthropic", "claude-haiku-5-5").await;
        assert_eq!(limit, Some(872_000));
    }

    #[tokio::test(start_paused = true)]
    async fn a_model_that_the_loaded_list_does_not_name_is_not_waited_for() {
        let routing = ColdRouting {
            refreshed: true.into(),
            known_routes: &[],
        };
        let start = tokio::time::Instant::now();
        let limit = model_input_limit(&routing, "anthropic", "claude-haiku-5-5").await;
        assert_eq!((limit, start.elapsed()), (None, Duration::ZERO));
    }

    #[tokio::test(start_paused = true)]
    async fn only_paid_first_party_keys_borrow_the_catalog_provider_limit() {
        let routing = ColdRouting {
            refreshed: true.into(),
            known_routes: &["anthropic/m", "openai/m"],
        };
        for (provider, expected) in [
            ("anthropic-platform", Some(872_000)),
            ("anthropic-platform-team", Some(872_000)),
            ("openai-platform", Some(872_000)),
            ("anthropic-gw-test", None),
            ("openai-chatgpt", None),
        ] {
            assert_eq!(
                model_input_limit(&routing, provider, "m").await,
                expected,
                "{provider}"
            );
        }
        let direct = ColdRouting {
            refreshed: true.into(),
            known_routes: &["openai-platform/m"],
        };
        assert_eq!(
            model_input_limit(&direct, "openai-platform", "m").await,
            Some(872_000)
        );
    }

    #[derive(Default)]
    struct LostReply(Mutex<Vec<Vec<u8>>>);

    #[async_trait]
    impl RunnerHeadPort for LostReply {
        async fn call(&self, method: &str, params: Value) -> Result<Value, ErrorBody> {
            assert_eq!(method, runner_head::OP_SESSION_SEND);
            let mut captured = self.0.lock().unwrap();
            captured.push(serde_json::to_vec(&params).unwrap());
            if captured.len() == 1 {
                Err(ErrorBody::new("runner_head_outcome_unknown", "lost reply"))
            } else {
                Ok(json!({"state":"active","run_id":"run-first"}))
            }
        }
    }

    #[tokio::test]
    async fn broca_first_send_after_lost_reply_uses_byte_identical_params() {
        let port = LostReply::default();
        let request = FirstSend {
            send_id: "sw:first".into(),
            prompt: "Test first message.",
        };
        let binding = RunnerHeadBinding {
            agent_id: "head".into(),
            runner_module: "broca".into(),
            harness: "broca".into(),
            native_session: "ses_destination".into(),
            project_root: "/project".into(),
            model: json!({"provider":"stub", "model":"m", "variant":"sealed"}),
            plan: json!({"composition_digest":"pinned-plan", "compaction_item":{"preset":"head"}}),
            plan_identity: "pinned-plan".into(),
            host_started_at_ms: None,
            adopted_at_ms: None,
        };
        let durable = serde_json::to_vec(&binding).unwrap();
        assert!(matches!(
            send_first(&port, &binding, &request).await,
            Err(CallFailure::Transport {
                before_dispatch: false,
                ..
            })
        ));
        drop(binding);
        let restored: RunnerHeadBinding = serde_json::from_slice(&durable).unwrap();
        assert!(matches!(
            send_first(&port, &restored, &request).await,
            Ok(Answer::Accepted(_))
        ));
        let sends = port.0.lock().unwrap();
        assert_eq!(sends.len(), 2);
        assert_eq!(sends[0], sends[1]);
        let sent: Value = serde_json::from_slice(&sends[1]).unwrap();
        assert_eq!(
            sent,
            json!({"send_id":"sw:first", "prompt":"Test first message.", "model":restored.model,"plan":restored.plan})
        );
    }
}
