    // Citations while the project registry doesn't answer, included into spec.rs.

    /// The registry of project folders is another module: it restarts on its own.
    struct RestartingRegistry {
        inner: PinnedSiblingProjects,
        up: std::sync::atomic::AtomicBool,
    }

    impl RestartingRegistry {
        fn new(roots: &[(&Path, &str)]) -> Arc<Self> {
            Arc::new(Self {
                inner: PinnedSiblingProjects {
                    roots: roots.iter().map(|(root, name)| (root.canonicalize().unwrap(), name.to_string())).collect(),
                },
                up: std::sync::atomic::AtomicBool::new(false),
            })
        }
        fn answer_again(&self) {
            self.up.store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }

    impl crate::projects_consumer::ProjectsConsumer for RestartingRegistry {
        fn is_connected(&self) -> bool { self.up.load(std::sync::atomic::Ordering::SeqCst) }
        fn resolve<'a>(&'a self, query: &'a str) -> std::pin::Pin<Box<dyn std::future::Future<Output = Option<crate::projects_consumer::ProjectsResolveResult>> + Send + 'a>> {
            self.inner.resolve(query)
        }
        fn enumerate<'a>(&'a self) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<crate::projects_consumer::ProjectsEnumerateResult, crate::projects_consumer::UnavailableCause>> + Send + 'a>> {
            if !self.is_connected() {
                return Box::pin(async { Err(crate::projects_consumer::UnavailableCause::TargetUnavailable) });
            }
            self.inner.enumerate()
        }
        fn resolve_admission<'a>(&'a self, query: &'a str, binding: Option<&'a crate::projects_consumer::ExecutionBinding>) -> std::pin::Pin<Box<dyn std::future::Future<Output = crate::projects_consumer::ProjectAdmission> + Send + 'a>> {
            self.inner.resolve_admission(query, binding)
        }
    }

    fn stored_wait(rt: &ManagerRuntime, id: &str) -> Value {
        rt.store.consult_routing_wait(id).unwrap().map_or(Value::Null, |raw| serde_json::from_str(&raw).unwrap())
    }

    /// Let the stored wait's next check come due, as time would.
    fn make_wait_due(rt: &ManagerRuntime, id: &str) {
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        conn.execute("UPDATE consult SET routing_retry_at=0,routing_wait_json=json_set(routing_wait_json,'$.routingWait.retry_at',0) WHERE consult_id=?1", [id]).unwrap();
    }

    /// Mint waits for a registry that doesn't answer, however long that takes, says so,
    /// and goes on by itself. The citation was right all along.
    #[tokio::test]
    async fn mint_waits_while_the_project_registry_does_not_answer() {
        let rt = runtime();
        let id = "ct_registry_restart_at_mint";
        let repo = rt.core_ctx.project_root.join("registry-caller");
        let sibling = rt.core_ctx.project_root.join("registry-sibling");
        compact_evidence_repo(&repo, "caller\n");
        let pin = compact_evidence_repo(&sibling, "sibling evidence\n");
        let registry = RestartingRegistry::new(&[(&repo, "caller"), (&sibling, "sibling")]);
        rt.core_ctx.projects_consumer.store(registry.clone());
        create_test_campaign(&rt, id, now_ms());
        let plan = json!({"schema":1,"declared_slice_count":1,"shared_serialized_paths":[],"slices":[{
            "id":"feature","acceptance_criteria":["The feature passes."],"dependencies":[],"file_fence":["src/feature.rs"]
        }]});
        let document = json!({"schema":1,"sections":{
            "design":format!("Implement src/feature.rs. Evidence: `registry-sibling@{}:README.md`.", &pin[..12])
        }});
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        conn.execute("UPDATE consult SET consult_kind='spec',phase='mint',round=-1,phase_epoch=4,caller_directory=?2 WHERE consult_id=?1",
            rusqlite::params![id, repo.to_string_lossy()]).unwrap();
        conn.execute("UPDATE campaign SET phase='mint',round_cursor=-1,phase_epoch=4,spec_rounds_used=1,slice_plan_json=?2,spec_document_json=?3,integration_ref='main' WHERE campaign_id=?1",
            rusqlite::params![id, plan.to_string(), document.to_string()]).unwrap();
        drop(conn);
        authorize_test_spec_mint(&rt, id, now_ms());

        rt.campaign.consult_runtime_drive_consult(rt.owned_campaign_ports(), id).await;
        let since = stored_wait(&rt, id)["since"].as_i64().expect("the wait is stored");
        // Far more passes than a failing campaign gets strikes.
        for _ in 0..30 {
            make_wait_due(&rt, id);
            rt.campaign.consult_runtime_drive_consult(rt.owned_campaign_ports(), id).await;
        }
        let waiting = rt.store.get_consult(id).unwrap().unwrap();
        assert_eq!(waiting.phase, LifecyclePhase::Mint, "{:?}", waiting.terminal_reason);
        let wait = stored_wait(&rt, id);
        assert_eq!(wait["since"], since, "one outage is one wait");
        let at = chrono::DateTime::from_timestamp_millis(since).unwrap().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        assert_eq!(
            crate::routing_wait::RoutingWait::review_or_pin_hold_message(Some(&wait.to_string())),
            Some(format!("Waiting for the project registry since {at}: citations of other repositories can't be checked (the project registry is unavailable (TargetUnavailable)). The campaign resumes by itself.")),
            "the line work show prints"
        );

        registry.answer_again();
        make_wait_due(&rt, id);
        rt.campaign.consult_runtime_drive_consult(rt.owned_campaign_ports(), id).await;
        assert!(!rt.store.list_campaign_items(id).unwrap().is_empty(), "{:?}", rt.store.get_consult(id).unwrap().unwrap().terminal_reason);
        assert_eq!(stored_wait(&rt, id), Value::Null, "the wait is over");
    }

    /// A round's finished reply is kept while its citations can't be checked: the model
    /// isn't asked to remove a correct one, and nothing is paid twice.
    #[tokio::test]
    async fn a_finished_round_waits_while_the_project_registry_does_not_answer() {
        let rt = runtime();
        let id = "ct_registry_restart_in_round";
        let now = now_ms();
        let attempt = seed_spec_aggregator_merge(&rt, id, now);
        let own = PathBuf::from(rt.store.get_consult(id).unwrap().unwrap().repository_root());
        std::fs::create_dir_all(&own).unwrap();
        let sibling = rt.core_ctx.project_root.join("round-sibling");
        let pin = compact_evidence_repo(&sibling, "sibling evidence\n");
        let registry = RestartingRegistry::new(&[(&own, "caller"), (&sibling, "sibling")]);
        rt.core_ctx.projects_consumer.store(registry.clone());
        rt.store.authorize_spec_merge_attempt(&attempt.attempt_id, &["base".to_string()], emit_section_tool_budget(1)).unwrap();
        let body = format!("Read `round-sibling@{}:README.md`.", &pin[..12]);
        rt.campaign.emit_spec_section_for_tool_call(rt.campaign_ports(), &attempt.session_id, Some("tool-sibling"), "base", &body).unwrap();
        let reply = json!({
            "schema": SPEC_AGGREGATOR_REPLY_SCHEMA_V1,
            "findings": [],
            "revised_sections": ["base"],
            "unrevised_sections": {},
            "slice_plan": null,
            "convergence_assessment": round_zero_continue_assessment(),
            "summary": "Folded with a citation."
        })
        .to_string();
        let harvest = |at| rt.campaign.harvest_spec_aggregator(rt.campaign_ports(), &attempt, Some(&reply), None, at);

        let before = rt.store.get_llm_attempt(&attempt.attempt_id).unwrap().unwrap();
        for pass in 1..4 {
            assert!(harvest(now + pass), "a kept reply doesn't enter the cancel ladder");
            let kept = rt.store.get_llm_attempt(&attempt.attempt_id).unwrap().unwrap();
            assert_eq!(kept.state, before.state);
            assert_eq!(kept.error_json, before.error_json);
            assert!(kept.next_action_at >= now + 30_000, "{} {now}", kept.next_action_at);
        }
        assert!(rt.store.list_spec_rounds(id).unwrap().is_empty());
        assert!(stored_wait(&rt, id)["message"].as_str().unwrap().starts_with("Waiting for the project registry since "));

        registry.answer_again();
        assert!(harvest(now + 40_000));
        let accepted = rt.store.get_llm_attempt(&attempt.attempt_id).unwrap().unwrap();
        assert_eq!(accepted.state, LlmAttemptState::Replied, "{:?}", accepted.error_json);
        let campaign = rt.store.get_campaign(id).unwrap().unwrap();
        assert!(campaign.spec_document_json.contains("round-sibling@"), "the citation stays in the spec");
    }
