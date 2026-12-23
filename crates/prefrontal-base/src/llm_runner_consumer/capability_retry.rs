use super::*;

/// The request member a runner refused because it doesn't declare the
/// capability that member needs, when `refusal` is such a refusal. A runner
/// that restarted on another build answers this way to a request projected
/// from its previous `role.describe` answer.
pub fn refused_capability_field(refusal: &subc_protocol::ErrorBody) -> Option<&str> {
    if refusal.code != "invalid_params" {
        return None;
    }
    let field = refusal.detail.as_ref()?.get("field")?.as_str()?;
    matches!(
        field,
        "cache"
            | "keep_warm"
            | "account_route"
            | "service_tier"
            | "retention"
            | "retention_policy"
            | "session_class"
            | "structured_output"
            | "delivery"
            | "dedupe_key"
            | "expires_at_ms"
    )
    .then_some(field)
}

impl LlmRunnerConsumer {
    pub(super) async fn refresh_refused_send(
        &self,
        root: &Path,
        session: &str,
        scope: Option<&subc_client_rs::ScopeSelector>,
        request: &Value,
        previous_description: Option<Arc<Value>>,
        refusal: &subc_protocol::ErrorBody,
    ) -> Option<Value> {
        let substrate = self.send_substrate();
        let tool_waits = super::worker_cache::refused_tool_waits(request, refusal);
        if !tool_waits {
            if substrate != prefrontal_core::manager::WorkerSubstrate::Broca {
                return None;
            }
            request.get(refused_capability_field(refusal)?)?;
        }
        let description = self
            .role_description_fresh(self.connection_epoch())
            .await
            .ok()?;
        let no_fallback = if tool_waits {
            super::worker_cache::declares_tool_waits(&description)
        } else {
            previous_description.as_deref() == Some(description.as_ref())
        };
        if no_fallback {
            return None;
        }
        // A refused send was not admitted. Consult the runner's durable baseline
        // before deciding whether this send opens a session or continues one.
        let opens_session = match Box::pin(self.session_baseline_read(root, session, scope))
            .await
            .ok()?
        {
            crate::fetch_plan::admission::BaselineAnswer::NotYet => true,
            crate::fetch_plan::admission::BaselineAnswer::Ready(_) => false,
        };
        let mut retry = request.clone();
        if tool_waits {
            super::worker_cache::apply_fallback(&mut retry, &description, substrate, opens_session);
            return Some(retry);
        }
        self.project_session_send_description(
            root,
            session,
            &mut retry,
            &description,
            opens_session,
            None,
        )
        .await
        .ok()?;
        (retry != *request).then_some(retry)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    struct RestartingBroca {
        calls: Mutex<Vec<(String, Value)>>,
        creating: bool,
        plan: bool,
        changed_description: bool,
        refused_field: &'static str,
        refuse_retry: bool,
        captured: Option<(&'static [u8], Vec<u8>)>,
    }

    impl RestartingBroca {
        fn new(creating: bool) -> Self {
            Self {
                calls: Mutex::default(),
                creating,
                plan: false,
                changed_description: true,
                refused_field: "cache",
                refuse_retry: false,
                captured: None,
            }
        }

        fn requests(&self, method: &str) -> Vec<Value> {
            self.calls
                .lock()
                .unwrap()
                .iter()
                .filter(|(called, _)| called == method)
                .map(|(_, params)| params.clone())
                .collect()
        }
    }

    impl RawCallTransport for RestartingBroca {
        fn call<'a>(
            &'a self,
            _: RouteTarget,
            _: BindIdentity,
            body: Vec<u8>,
            _: CallOptions,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>,
        > {
            Box::pin(async move {
                let request: Value = serde_json::from_slice(&body).unwrap();
                let method = request["method"].as_str().unwrap();
                let params = request["params"].clone();
                self.calls
                    .lock()
                    .unwrap()
                    .push((method.into(), params.clone()));
                if let Some((baseline, describe)) = &self.captured {
                    use crate::broca_plan_notes_samples as notes;
                    match method {
                        "role.describe" if self.requests(method).len() > 1 => {
                            return Ok(notes::envelope(describe));
                        }
                        "session.baseline" => return Ok(notes::envelope(baseline)),
                        _ => {}
                    }
                }
                let result = match method {
                    "role.describe" => json!({
                        "majors": [{"version": "llm-runner/v1"}],
                        "capabilities": if self.changed_description
                            && self.requests(method).len() > 1
                        { vec!["cache_policy"] } else { vec![] },
                    }),
                    "session.baseline" if self.creating => json!({"state": "not_yet"}),
                    "session.baseline" => json!({"state": "ready", "baseline": {}}),
                    "session.send" => {
                        let legacy_cache = params
                            .get("cache")
                            .is_some_and(|cache| !self.creating || cache.get("role").is_some());
                        if legacy_cache || self.refused_field != "cache" || self.refuse_retry {
                            return Err(CallError::Module(
                                serde_json::from_value(json!({
                                    "code": "invalid_params",
                                    "message": "cache or another send member refused",
                                    "detail": {"field": self.refused_field},
                                }))
                                .unwrap(),
                            ));
                        }
                        json!({"state": "active", "run_id": "run-retried"})
                    }
                    other => panic!("unexpected call: {other}"),
                };
                Ok(serde_json::to_vec(&json!({"result": result})).unwrap())
            })
        }
    }

    async fn send_after_restart(
        runner: Arc<RestartingBroca>,
    ) -> Result<LlmRunnerSendResponse, LlmRunnerConsumerError> {
        let consumer =
            crate::test_support::runner::consumer_with_raw_call_transport(runner.clone());
        consumer
            .role_description_result(consumer.connection_epoch())
            .await
            .unwrap();
        let root = Path::new("/capability-retry-project");
        let session = "worker-capability-retry";
        let mut request = json!({
            "send_id": "stable-send-id",
            "message": "continue",
            "model": {"provider":"native-provider", "model":"native-model", "variant":"high",
                "module":"broca", "harness":"broca"},
            "cache": {"role": "primary", "ttl": "5m"},
            "keep_warm": "auto",
        });
        if runner.plan {
            request["plan"] = json!({"items": []});
        }
        consumer
            .apply_session_send_capabilities(root, session, &mut request, runner.creating)
            .await
            .unwrap();
        assert_eq!(request["cache"]["role"], "primary");
        let result = consumer
            .send_recorded(
                root,
                session,
                &RecordedSend {
                    send_id: "stable-send-id".into(),
                    request: request.into(),
                    project_root: Some(root.into()),
                    scope: None,
                },
            )
            .await;
        if let Some((_, describe)) = &runner.captured {
            use crate::broca_plan_notes_samples as notes;
            assert_eq!(
                consumer.cached_role_description().as_deref(),
                Some(&notes::result(describe))
            );
        }
        result
    }

    #[tokio::test]
    async fn broca_plan_notes_worker_capability_retry_continues_the_same_session() {
        use crate::broca_plan_notes_samples as notes;
        let before = serde_json::to_vec(&notes::describe_without_plan_notes()).unwrap();
        for (name, bytes) in notes::BASELINES {
            let control = Arc::new(RestartingBroca {
                captured: Some((bytes, before.clone())),
                ..RestartingBroca::new(false)
            });
            send_after_restart(control.clone()).await.unwrap();
            let runner = Arc::new(RestartingBroca {
                captured: Some((bytes, notes::DESCRIBE.to_vec())),
                ..RestartingBroca::new(false)
            });
            let response = send_after_restart(runner.clone()).await.unwrap();
            assert_eq!(response.run_id(), Some("run-retried"), "{name}");
            assert_eq!(runner.requests("role.describe").len(), 2, "{name}");
            assert_eq!(runner.requests("session.baseline"), [json!({})], "{name}");
            let sends = runner.requests("session.send");
            assert_eq!(sends, control.requests("session.send"), "{name}");
            assert_eq!(sends.len(), 2, "{name}");
            assert_eq!(sends[0]["send_id"], sends[1]["send_id"], "{name}");
            assert!(sends[1].get("cache").is_none(), "{name}");
        }
    }

    #[tokio::test]
    async fn worker_continuation_refreshes_cache_policy_after_refusal() {
        let runner = Arc::new(RestartingBroca::new(false));
        let response = send_after_restart(runner.clone()).await.unwrap();
        assert_eq!(response.run_id(), Some("run-retried"));
        assert_eq!(runner.requests("role.describe").len(), 2);
        let sends = runner.requests("session.send");
        assert_eq!(sends.len(), 2);
        for send in &sends {
            assert_eq!(
                send["model"],
                json!({"provider":"native-provider", "model":"native-model", "variant":"high"})
            );
        }
        assert_eq!(sends[0]["cache"]["ttl"], "5m");
        assert!(sends[1].get("cache").is_none());
        assert!(sends[1].get("keep_warm").is_none());
        assert_eq!(sends[0]["send_id"], sends[1]["send_id"]);
        assert_eq!(sends[0]["message"], sends[1]["message"]);
    }

    #[tokio::test]
    async fn worker_creating_send_refreshes_legacy_cache_policy_after_refusal() {
        for plan in [false, true] {
            let runner = Arc::new(RestartingBroca {
                plan,
                ..RestartingBroca::new(true)
            });
            assert!(send_after_restart(runner.clone()).await.is_ok());
            let sends = runner.requests("session.send");
            assert_eq!(sends.len(), 2);
            let cache = if plan {
                assert!(sends[1].get("cache").is_none());
                &sends[1]["plan"]["cache"]
            } else {
                &sends[1]["cache"]
            };
            assert!(cache.get("role").is_none());
            assert_eq!(cache["ttl"], "short");
            assert_eq!(cache["keep_warm"], "auto");
            assert!(sends[1].get("keep_warm").is_none());
            assert_eq!(sends[0]["send_id"], sends[1]["send_id"]);
        }
    }

    #[tokio::test]
    async fn worker_unrelated_invalid_params_is_not_retried() {
        let runner = Arc::new(RestartingBroca {
            refused_field: "message",
            ..RestartingBroca::new(false)
        });
        assert!(send_after_restart(runner.clone()).await.is_err());
        assert_eq!(runner.requests("session.send").len(), 1);
        assert_eq!(runner.requests("role.describe").len(), 1);
    }

    #[tokio::test]
    async fn worker_unchanged_description_does_not_retry_refusal() {
        let runner = Arc::new(RestartingBroca {
            changed_description: false,
            ..RestartingBroca::new(false)
        });
        assert!(send_after_restart(runner.clone()).await.is_err());
        assert_eq!(runner.requests("session.send").len(), 1);
        assert_eq!(runner.requests("role.describe").len(), 2);
    }

    #[tokio::test]
    async fn worker_capability_refusal_is_retried_only_once() {
        let runner = Arc::new(RestartingBroca {
            refuse_retry: true,
            ..RestartingBroca::new(false)
        });
        assert!(send_after_restart(runner.clone()).await.is_err());
        assert_eq!(runner.requests("session.send").len(), 2);
        assert_eq!(runner.requests("role.describe").len(), 2);
    }
}

/// Whether `reply` lists `capability` on an `llm-runner/v1` major.
///
/// This is the check [`LlmRunnerConsumer::mode3_feature_advertised`] applies
/// after it has read the reply. An absent major or an absent group is not
/// advertised.
pub fn mode3_capability_advertised(reply: &Value, capability: &str) -> bool {
    reply["majors"].as_array().is_some_and(|majors| {
        majors
            .iter()
            .any(|major| major["version"] == "llm-runner/v1")
    }) && reply["capabilities"]
        .as_array()
        .is_some_and(|groups| groups.iter().any(|group| group == capability))
}
