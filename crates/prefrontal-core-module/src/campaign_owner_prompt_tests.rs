mod campaign_owner_prompt {
    use super::*;
    use prefrontal_core::effects::{store::EffectStore, types::RecordIntentInput};
    use prefrontal_core_store::{AskReminderRecheck, ASK_REMINDER_RESOLVED_REASON};
    #[cfg(unix)]
    use std::io::{BufRead, BufReader, Write};
    #[cfg(unix)]
    use std::process::{Child, Command, ExitStatus, Stdio};
    #[cfg(unix)]
    use std::sync::mpsc::{self, RecvTimeoutError};
    #[cfg(unix)]
    use std::time::{Duration, Instant};

    const CAMPAIGN: &str = "ct_owner_prompt";
    const OWNER: &str = "ses_owner_prompt";
    const AT: i64 = 1_700_000_000_000;
    const PROJECT_DIRECTORY: &str = "/repo";

    fn register_owner_head(store: &SharedStore) {
        store.register_inbox_test_head("owner-head", "pi", OWNER).unwrap();
        store.record_runner_head_plan(&prefrontal_core_store::runner_head::RunnerHeadBinding {
            agent_id: "owner-head".into(), runner_module: "thalamus-harness".into(), harness: "pi".into(),
            native_session: OWNER.into(), project_root: PROJECT_DIRECTORY.into(), model: json!({}), plan: json!({}),
            plan_identity: "owner-prompt".into(), host_started_at_ms: None, adopted_at_ms: None,
        }, AT).unwrap();
        assert!(store.mark_runner_head_adopted("owner-head", "owner-prompt", AT).unwrap());
    }

    fn record_seen_notice(store: &SharedStore, id: &str) {
        use prefrontal_core_store::inbox::ReceiptOutcome;
        register_owner_head(store);
        let attempt = send_owner_notice(store, id);
        store.inbox_receipt(&attempt.attempt_id, &ReceiptOutcome::Landed, AT + 1).unwrap();
    }

    fn send_owner_notice(store: &SharedStore, id: &str) -> prefrontal_core_store::inbox::InboxAttempt {
        use prefrontal_core_store::inbox::*;
        use prefrontal_core_module::inbox::{
            family_a::CoreTemplates, render, runner_head::RunnerHeadAdapter, scheduler::InboxAdapter,
        };
        store.inbox_adopt_group_b(AT).unwrap();
        let item = store.inbox_core_item_by_source("ask_wake", "key", id).unwrap().unwrap();
        let residence = store.inbox_target_residence(&item.target).unwrap().unwrap();
        let reply = store.inbox_claim(&InboxClaim {
            target: item.target.clone(), candidate_ids: vec![item.item_id.clone()], trigger: ClaimTrigger::Wake,
            expected_residence_epoch: residence.epoch, observation: ActivityObservation { boot_id: "owner-test".into(), sequence: 1, idle: true, capabilities: json!({}) },
            ride_only_ids: vec![], now_ms: AT,
        }).unwrap();
        let ClaimReply::Claimed(claimed) = reply else {
            let left = store.inbox_core_item_by_source("ask_wake", "key", id).unwrap();
            panic!("the owner's ask notice must be claimable: {reply:?}, offered {item:?}, left {left:?}")
        };
        let templates = CoreTemplates::new(store.clone());
        let mode = render::RenderMode::Idle;
        let prepared = render::PreparedItem::prepare(&item, None, mode, &templates, None).unwrap();
        let bytes = render::assemble_delivery(&[&prepared], mode, &templates, None, None);
        let text = std::str::from_utf8(&bytes).unwrap();
        assert!(text.contains("## Worker questions"), "{text}");
        let ask = store.get(id).unwrap().unwrap();
        assert!(text.contains(&ask.question), "{text}");
        let adapter = RunnerHeadAdapter::new(store.clone(), Arc::new(crate::ask_form_legacy_vector_tests::Runner::default()));
        assert_eq!(store.inbox_commit_bytes(&BytesCommit {
            attempt_id: claimed.attempt.attempt_id.clone(), members: vec![RenderedMember { item_id: item.item_id, kept: true, render_failed: false, counted_only: false }],
            wire_request: adapter.wire_request(&claimed.attempt, &bytes), bytes, bytes_hash: "owner-test".into(),
            named_unconfirmed: vec![], ride_only_ids: vec![], now_ms: AT,
        }).unwrap(), BytesReply::Ready);
        assert!(store.inbox_mark_sending(&claimed.attempt.attempt_id, AT).unwrap());
        claimed.attempt
    }

    async fn prompt_through_work(store: &SharedStore, session: &str) -> String {
        prompt_ask_through_work(store, CAMPAIGN, session).await
    }

    async fn prompt_ask_through_work(store: &SharedStore, target: &str, session: &str) -> String {
        prompt_text_through_work(store, target, session, "keep parked").await
    }

    async fn prompt_text_through_work(store: &SharedStore, target: &str, session: &str, prompt: &str) -> String {
        prompt_text_with_refire(store, target, session, prompt, None).await
    }

    async fn prompt_text_with_refire(store: &SharedStore, target: &str, session: &str, prompt: &str,
        runtime: Option<&Arc<prefrontal_core_module::manager_runtime::ManagerRuntime>>) -> String {
        prompt_text_with_probe(store, target, session, prompt, runtime, None).await
    }

    async fn prompt_text_with_probe(store: &SharedStore, target: &str, session: &str, prompt: &str,
        runtime: Option<&Arc<prefrontal_core_module::manager_runtime::ManagerRuntime>>,
        probe: Option<crate::work_tool_runtime::ask_wake::Probe<'_>>) -> String {
        use prefrontal_core::consult::store::ConsultStore;

        // Exercise the real work tool, including target resolution
        // and ask dispatch, rather than a separate adapter's prompt routing.
        let scratch = prefrontal_test_support::ScratchDir::new("campaign-owner-work-tool");
        let root = scratch.path();
        let manager = runtime.cloned().unwrap_or_else(|| Arc::new(
            prefrontal_core_module::manager_runtime::ManagerRuntime::new_for_tests(
                store.clone(), root.join("subc.json"), root.join("store.sqlite"), root.to_path_buf(),
            ),
        ));
        let state = Arc::new(crate::CoreState {
            tool_control: Default::default(),
            store: store.clone(),
            catalog: None,
            manager: manager.clone(),
            harness_switch_drivers: Default::default(),
            breaker: Default::default(),
            _background_tasks: crate::BackgroundTasks::default(),
            bus_health: Default::default(),
            projects_consumer: manager.shared_projects_consumer(),
            route_contexts: Default::default(),
        });
        let route = crate::RouteContext {
            held_reply_v1: false,
            daemon_stamped_desktop: false,
            tool_result_v1: false,
            call_keepalive_v1: false,
            call_yield_v1: false,
            route_origin_path: store.get_consult(CAMPAIGN).unwrap()
                .map(|consult| PathBuf::from(consult.caller_directory))
                .unwrap_or_else(|| PathBuf::from(PROJECT_DIRECTORY)),
            classified_project_id: Some("fixture-project".into()),
            provisional: false,
            provisional_since: None,
            generation: Some(1),
            active_identity_aware: true,
            harness: "pi".into(),
            session: session.into(),
            surface: crate::RouteSurface::ToolProvider,
            fed_operator: false,
            principal: None,
            carrier: None,
            scope: None,
        };
        crate::work_tool_runtime::execute_with_ask_wake_probe(
            &state, &route, &json!({"action":"prompt", "id":target, "prompt":prompt}),
            "campaign-owner-prompt", (crate::now_ms() as i64).max(AT + 3), probe, None,
        ).await.unwrap().text
    }

    fn seed_worker_work_item(store: &SharedStore, task: &str, asker: &str) {
        register_owner_head(store);
        use prefrontal_core::manager::{store::ManagerTaskStore, task_record::RecordTaskInput};
        use prefrontal_core::work_graph::{types::{CreateWorkItemInput, WorkItemType}, WorkGraphStore};

        let mut input = CreateWorkItemInput::new(WorkItemType::Task, "Worker owner prompt");
        input.created_by = Some(OWNER.into());
        input.origin_directory = Some(PROJECT_DIRECTORY.into());
        let item = store.create_item(&input).unwrap();
        store.record_task(&RecordTaskInput {
            background_task_id: task.into(), parent_session_id: Some(OWNER.into()),
            parent_directory: Some(PROJECT_DIRECTORY.into()), scope_workdir: Some(PROJECT_DIRECTORY.into()),
            task_state: Some("running".into()), status_snapshot: "running".into(),
            ..Default::default()
        }, now_ms()).unwrap();
        store.set_task_session(task, asker, 1, now_ms()).unwrap();
        store.link_execution(&item.id, task).unwrap();
    }

    /// Kills and reaps the child when dropped, so an early return or a panic in
    /// the reply callback never leaves a probe process running after the test.
    #[cfg(unix)]
    struct KillOnDrop(Child);

    #[cfg(unix)]
    impl Drop for KillOnDrop {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    /// Wait for the child to exit, giving up at `deadline`. The caller's
    /// `KillOnDrop` kills it when this gives up.
    #[cfg(unix)]
    fn wait_until(child: &mut Child, deadline: Instant) -> Result<Option<ExitStatus>, String> {
        loop {
            if let Some(status) = child.try_wait().map_err(|error| format!("waiting for the probe: {error}"))? {
                return Ok(Some(status));
            }
            if Instant::now() >= deadline {
                return Ok(None);
            }
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    /// Run a child that writes one JSON object per stdout line and reads one
    /// JSON reply per stdin line, until it writes `{"result": "..."}` and exits
    /// successfully. One deadline, `limit` from just before spawn, bounds every
    /// wait for the child's output and for its exit; past it the child is
    /// killed and reaped and an error is returned. Blocking pipe reads and
    /// writes cannot observe a deadline, so they run on helper threads and this
    /// function waits on channels with timeouts instead. The `reply` callback
    /// runs on this thread and is not interrupted by the deadline.
    #[cfg(unix)]
    fn drive_line_protocol(
        mut command: Command,
        limit: Duration,
        mut reply: impl FnMut(&Value) -> Result<Value, String>,
    ) -> Result<String, String> {
        let deadline = Instant::now() + limit;
        let program = command.get_program().to_string_lossy().into_owned();
        let mut child = KillOnDrop(
            command
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::inherit())
                .spawn()
                .map_err(|error| format!("could not start {program}: {error}"))?,
        );
        let mut input = child.0.stdin.take().expect("stdin is piped");
        let output = child.0.stdout.take().expect("stdout is piped");
        let (lines, received) = mpsc::channel();
        std::thread::spawn(move || {
            for line in BufReader::new(output).lines() {
                if lines.send(line).is_err() {
                    break;
                }
            }
        });
        // Dropping `replies` closes the child's stdin once the writer drains.
        let (replies, to_write) = mpsc::channel::<String>();
        std::thread::spawn(move || {
            for reply in to_write {
                if writeln!(input, "{reply}").and_then(|()| input.flush()).is_err() {
                    break;
                }
            }
        });
        let result = loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            let line = match received.recv_timeout(remaining) {
                Ok(line) => line.map_err(|error| format!("reading {program} output: {error}"))?,
                Err(RecvTimeoutError::Timeout) => {
                    return Err(format!("{program} wrote no result within {limit:?}; killed it"));
                }
                Err(RecvTimeoutError::Disconnected) => {
                    let status = wait_until(&mut child.0, deadline)?;
                    return Err(format!("{program} closed its output without a result (exit: {status:?})"));
                }
            };
            let message: Value = serde_json::from_str(&line)
                .map_err(|error| format!("{program} wrote a non-JSON line {line:?}: {error}"))?;
            if let Some(text) = message["result"].as_str() {
                break text.to_string();
            }
            // A failed send means the writer thread stopped, usually because a
            // write to the child's stdin failed. The child's output and exit
            // status still decide whether the probe succeeded.
            let _ = replies.send(reply(&message)?.to_string());
        };
        drop(replies);
        match wait_until(&mut child.0, deadline)? {
            Some(status) if status.success() => Ok(result),
            Some(status) => Err(format!("{program} returned a result but exited with {status}")),
            None => Err(format!("{program} did not exit within {limit:?} after its result; killed it")),
        }
    }

    /// Read the pid a probe shell wrote, and report whether that process still
    /// exists. `kill -0` also succeeds for an unreaped zombie, so a `false`
    /// here proves the process was both killed and reaped.
    #[cfg(unix)]
    fn probe_pid_alive(pid_file: &Path) -> bool {
        let pid = std::fs::read_to_string(pid_file).expect("probe wrote its pid");
        Command::new("kill")
            .args(["-0", pid.trim()])
            .stderr(Stdio::null())
            .status()
            .expect("kill is available")
            .success()
    }

    // Uses POSIX kill(0) to check that the timed-out probe was killed and reaped.
    #[cfg(unix)]
    #[test]
    fn probe_that_never_writes_a_result_is_killed_at_the_deadline() {
        let pid_file = temp_path("silent-probe.pid");
        let mut command = Command::new("sh");
        command.args(["-c", "echo $$ > \"$1\"; exec sleep 60", "sh"]).arg(&*pid_file);
        let started = Instant::now();
        let error = drive_line_protocol(command, Duration::from_secs(2), |_| panic!("no requests expected"))
            .expect_err("a silent probe must fail");
        assert!(error.contains("wrote no result within"), "{error}");
        assert!(started.elapsed() < Duration::from_secs(30), "the deadline did not bound the read");
        assert!(!probe_pid_alive(&pid_file), "the timed-out probe is still running");
    }

    // Uses POSIX kill(0) to check that the lingering probe was killed and reaped.
    #[cfg(unix)]
    #[test]
    fn probe_that_never_exits_after_its_result_is_killed_at_the_deadline() {
        let pid_file = temp_path("lingering-probe.pid");
        let mut command = Command::new("sh");
        command
            .args(["-c", "echo $$ > \"$1\"; echo '{\"result\":\"done\"}'; exec sleep 60", "sh"])
            .arg(&*pid_file);
        let started = Instant::now();
        let error = drive_line_protocol(command, Duration::from_secs(2), |_| panic!("no requests expected"))
            .expect_err("a probe that never exits must fail");
        assert!(error.contains("did not exit within"), "{error}");
        assert!(started.elapsed() < Duration::from_secs(30), "the deadline did not bound the exit wait");
        assert!(!probe_pid_alive(&pid_file), "the timed-out probe is still running");
    }


    fn record_owner_ask(store: &SharedStore, id: &str, task: &str) {
        register_owner_head(store);
        store.record(&owner_ask_input(store, id, task)).unwrap();
    }

    #[test]
    fn an_answer_after_the_default_counts_while_the_campaign_is_parked_and_is_explained_later() {
        for (proceeded, went_on) in [(false, false), (true, false), (true, true)] {
            let ScratchPath { scratch, path } = temp_path("owner-veto-prompt.sqlite");
            let root = path.parent().unwrap();
            let store = Arc::new(prefrontal_core_store::open_migrated_for_tests(&dev_descriptor("owner-veto-prompt", path.to_string_lossy())).unwrap().with_test_scratch(scratch));
            seed_prompt_spec_campaign(&store, root);
            let conn = rusqlite::Connection::open(&path).unwrap();
            conn.execute("UPDATE consult SET phase='fanout',round=6 WHERE consult_id=?1", [CAMPAIGN]).unwrap();
            conn.execute("UPDATE campaign SET phase='fanout',round_cursor=6,holding_reason='escalation_parked' WHERE campaign_id=?1", [CAMPAIGN]).unwrap();
            drop(conn);
            register_owner_head(&store);
            let id = format!("owner-loop-{CAMPAIGN}-r5");
            let mut input = owner_ask_input(&store, &id, CAMPAIGN);
            input.silence_policy = Some(prefrontal_core::ask::AskSilencePolicy {
                mode: SilencePolicyMode::VetoWindow,
                wait_until: Some(AT + 86_400_000),
                effective_autonomy: 0.0,
            });
            store.record(&input).unwrap();
            if proceeded {
                assert!(AskStore::mark_auto_proceeded(store.as_ref(), &id, now_ms()).unwrap());
            }
            if went_on {
                let successor = "spec-owner-prompt-successor";
                seed_prompt_campaign_as(&store, root, successor);
                rusqlite::Connection::open(&path).unwrap().execute(
                    "UPDATE campaign SET refired_from=?2 WHERE campaign_id=?1", [successor, CAMPAIGN],
                ).unwrap();
            }
            let reply = call_for_test(super::persist_answer, json!({
                "requestID": id, "answer": "fold and mint as-is", "callerSession": OWNER,
            }), &store, None).unwrap();
            assert_eq!(reply["ok"], !went_on, "{reply}");
            let notice = reply[if went_on { "error" } else { "ownerLoopOutcome" }].as_str().unwrap();
            if went_on {
                assert!(notice.contains("park") && notice.contains("refire"), "{notice}");
                let reply = call_for_test(super::prompt_campaign, json!({
                    "taskID": CAMPAIGN, "prompt": "fold and mint as-is", "callerSession": OWNER,
                }), &store, None).unwrap();
                // The campaign's own id leads the head to the one that took over.
                let text = reply["rendered_text"].as_str().unwrap();
                assert!(text.contains("already has live successor spec-owner-prompt-successor"), "{reply}");
            } else {
                assert!(notice.starts_with("Minting the current fold."), "{notice}");
            }
        }
    }

    fn seed_prompt_spec_campaign(store: &SharedStore, root: &Path) {
        seed_prompt_campaign_as(store, root, CAMPAIGN);
    }

    fn seed_prompt_campaign_as(store: &SharedStore, root: &Path, id: &str) {
        store.seed_spec_campaign(&prefrontal_core_store::work_graph_fixtures::spec_test::SpecCampaignFixture {
            campaign_id: id.into(), caller_kind: "primary".into(), caller_session: Some(OWNER.into()),
            caller_directory: root.to_string_lossy().into_owned(), prompt_json: json!({"prompt":"test campaign"}).to_string(),
            resolved_scope_json: "{}".into(), roster_json: "[]".into(), selection_mode: "roster".into(),
            effective_config_json: None, available_models_json: "[\"test-provider/test-model\"]".into(),
            exclude_route_keys_json: "[]".into(), subscription_keys_json: "[]".into(), caller_provider_id: "provider".into(),
            panel_context: None,
            caller_harness: None, caller_identity: Some(prefrontal_core_store::ProjectIdentitySnapshot {
                origin_dir: root.to_string_lossy().into_owned(), project_id: "fixture-project".into(), provisional: false, provisional_since: None,
            }),
        }, AT).unwrap();
    }

    /// A refired campaign is refused outside a Git repository with a commit.
    fn commit_all(root: &Path) {
        assert!(!root.join(".git").exists());
        for args in [
            &["init", "-q", "-b", "main"][..],
            &["add", "."],
            &["-c", "user.name=Test", "-c", "user.email=test@example.com", "commit", "-q", "-m", "first"],
        ] {
            let output = std::process::Command::new("git").arg("-C").arg(root).args(args).output().unwrap();
            assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
        }
    }

    fn parked_mint_rejected_runtime() -> (SharedStore, Arc<prefrontal_core_module::manager_runtime::ManagerRuntime>, String) {
        parked_mint_runtime(false)
    }

    fn parked_mint_runtime(missing_detail: bool) -> (SharedStore, Arc<prefrontal_core_module::manager_runtime::ManagerRuntime>, String) {
        let ScratchPath { scratch, path } = temp_path("parked-mint-refire.sqlite");
        let root = path.parent().unwrap().join("repo");
        std::fs::create_dir_all(root.join("src")).unwrap();
        std::fs::write(root.join("src/only.rs"), "// The file that the rulings name.\n").unwrap();
        commit_all(&root);
        let store = Arc::new(prefrontal_core_store::open_migrated_for_tests(&dev_descriptor("parked-mint-refire", path.to_string_lossy())).unwrap().with_test_scratch(scratch));
        seed_prompt_spec_campaign(&store, &root);
        let draft = root.join("wildcard.md");
        let sections = json!({"intent":"Implement `src/**`.", "constraints":"Keep callers working.", "acceptance_sketch":"Tests pass.", "non_goals":"No unrelated changes.", "open_questions":"- None."});
        let body = sections.as_object().unwrap().iter().map(|(key,value)| format!("## {key}\n{}\n", value.as_str().unwrap())).collect::<Vec<_>>().join("\n");
        std::fs::write(&draft, format!("---\ntitle: Wildcard\nstatus: draft\n---\n{body}")).unwrap();
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.execute("UPDATE campaign SET phase='mint',round_cursor=-1,spec_draft_path=?2,spec_document_json=?3,spec_complexity_estimate='small',spec_rigor_assessed='r1',spec_rigor_user_ceiling='r1' WHERE campaign_id=?1",
            rusqlite::params![CAMPAIGN, draft.to_string_lossy(), json!({"schema":1,"sections":sections}).to_string()]).unwrap();
        conn.execute("UPDATE consult SET consult_kind='spec',phase='mint',round=-1 WHERE consult_id=?1", [CAMPAIGN]).unwrap();
    conn.execute("INSERT INTO llm_attempt (attempt_id,consult_id,consult_kind,phase,round,subject_key,attempt_n,phase_epoch,payload_digest,session_id,send_id,state,next_action_at,created_at,sent_at,registry_context_json) VALUES ('frozen-merge',?1,'spec','merge',0,'spec-aggregator',1,1,'d','frozen-merge','frozen-merge','replied',?2,?2,?2,?3)", rusqlite::params![CAMPAIGN,AT,json!({"routeKey":"test-provider/test-model"}).to_string()]).unwrap();
    conn.execute("INSERT INTO llm_attempt_body VALUES ('frozen-merge',?1)", [json!({"generation":{"max_output_tokens":128000},"model":{"variant":"high"}}).to_string()]).unwrap();
        conn.execute("INSERT INTO classify_attempt (consult_id,plan_json,failure_json,applied_default,attempt_id,created_at,mechanical) VALUES (?1,?2,NULL,0,'mechanical-source-classify',?3,1)",
            rusqlite::params![CAMPAIGN, json!({"schema":1,"route":"spec","class":"SPEC","evidence_mode":"hybrid","execution_mode":"full-session","panel_spec":{"size":2,"iq_floor":88.0,"diversity":"family","class":"SPEC"},"gather":false,"spec":{"draft_path":"wildcard.md","complexity_estimate":"small","rigor_assessed":"r1"}}).to_string(),AT]).unwrap();
        drop(conn);
        let id = if missing_detail {
            prefrontal_core::campaign::SpecRefireParkAsk::FindingDetail.request_id(CAMPAIGN)
        } else {
            format!("slice-plan-rejected-fence_citation_refused-{CAMPAIGN}")
        };
        let mut input = owner_ask_input(&store, &id, CAMPAIGN);
        if missing_detail {
            input.question = "Blocking findings lack detail. Supply missing review content inline for a rounds refire; otherwise keep parked.".into();
            input.options = None;
        } else {
            input.question = "SLICE PLAN REJECTED — fence_citation_refused: src/** is a wildcard. Supply citation ruling and refire, or keep parked.".into();
            input.options = Some(vec![AskOption {label:"supply citation ruling and refire".into(),description:None,tradeoff:None,recommended:Some(true)},
                AskOption {label:"keep parked".into(),description:None,tradeoff:None,recommended:None}]);
        }
        store.record(&input).unwrap();
        record_seen_notice(&store, &id);
        let runtime = Arc::new(prefrontal_core_module::manager_runtime::ManagerRuntime::new_for_tests(store.clone(), root.join("subc.json"), path, root));
        runtime.shared_projects_consumer().store(Arc::new(
            prefrontal_base::task_lifecycle::launch_admission::tests::SingleRootAuthority,
        ));
        (store, runtime, id)
    }

    async fn mint_park_prompt(store: &SharedStore, runtime: &Arc<prefrontal_core_module::manager_runtime::ManagerRuntime>, prompt: &str) -> String {
        prompt_text_with_refire(store, CAMPAIGN, OWNER, prompt, Some(runtime)).await
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn work_prompt_missing_finding_detail_launches_a_rounds_refire() {
        use prefrontal_core::{campaign::CampaignStore, consult::store::ConsultStore};
        let (store, runtime, ask) = parked_mint_runtime(true);
        let reply = mint_park_prompt(&store, &runtime, "R1. Use exactly `src/only.rs` to review the missing finding.").await;
        let successor = store.live_spec_refire_successor(CAMPAIGN).unwrap().expect(&reply);
        let consult = ConsultStore::get_consult(store.as_ref(), &successor).unwrap().unwrap();
        let prompt: Value = serde_json::from_str(&consult.prompt_json).unwrap();
        assert_eq!(prompt["specRefireMode"], "full");
        assert!(store.get(&ask).unwrap().unwrap().answer.is_none());
    }

    #[test]
    fn unlabeled_slice_plan_absent_answer_leaves_the_ask_open_on_both_routes() {
        let store = fresh_store("slice-plan-absent-reask");
        let id = prefrontal_core::campaign::SpecRefireParkAsk::SlicePlanAbsent.request_id(CAMPAIGN);
        register_owner_head(&store);
        let mut input = owner_ask_input(&store, &id, CAMPAIGN);
        input.question = "The machine plan is absent.\n\n1. refire\n2. keep parked".into();
        input.options = Some(serde_json::from_value(json!([{"label": "refire"}, {"label": "keep parked"}])).unwrap());
        store.record(&input).unwrap();
        let read = call_for_test(super::get, json!({"requestID": id, "callerSession": OWNER, "callerIsHead": true}), &store, None).unwrap();
        let seen = read["ownerSeenAtMs"].as_i64().unwrap();
        let answer = "We'll refire after the owner reviews the plan.";
        let prompt = call_for_test(super::prompt_campaign, json!({
            "taskID": CAMPAIGN, "callerSession": OWNER, "prompt": answer, "promptReceivedAtMs": seen + 1,
        }), &store, None).unwrap();
        assert!(prompt.get("specRefire").is_none());
        let text = prompt["rendered_text"].as_str().unwrap();
        assert!(text.contains("refire; keep parked"), "{prompt}");
        let direct = call_for_test(super::persist_answer, json!({
            "requestID": id, "callerSession": OWNER, "answer": answer, "expectedRevision": 1,
        }), &store, None).unwrap();
        assert_eq!(direct["code"], "spec_recovery_answer_invalid");
        assert_eq!(direct["error"], text);
        assert!(store.get(&id).unwrap().unwrap().answer.is_none());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn work_prompt_mint_rejected_rulings_refire_and_name_successor() {
        use prefrontal_core::campaign::CampaignStore;
        let (store, runtime, ask) = parked_mint_rejected_runtime();
        assert!(store.ask_wire_projection(&store.get(&ask).unwrap().unwrap()).unwrap().get("revision").is_none(),
            "a fresh park uses the store's implicit revision one");
        // A citation ruling that quotes the wildcard the park refused is itself a
        // wildcard citation, so the citation-at-fire check refuses it before a
        // successor starts. The ask stays open for a corrected ruling.
        let cited = "R1. The wildcard `src/**` means exactly `src/only.rs`; use that concrete file, then mint.  \n";
        let refused = mint_park_prompt(&store, &runtime, cited).await;
        assert!(refused.starts_with("Error:"), "{refused}");
        assert!(refused.contains("spec_refire_rulings_invalid"), "{refused}");
        assert!(refused.contains("src/**"), "{refused}");
        assert!(store.live_spec_refire_successor(CAMPAIGN).unwrap().is_none());
        assert!(store.get(&ask).unwrap().unwrap().answer.is_none());
        assert!(store.list_spec_decisions(CAMPAIGN).unwrap().is_empty());
        // The same ruling without the wildcard quote is accepted.
        let ruling = "R1. Use exactly `src/only.rs`, then mint.  \n";
        let reply = mint_park_prompt(&store, &runtime, ruling).await;
        let successor = store.live_spec_refire_successor(CAMPAIGN).unwrap().expect("ruling answer must refire, not merely record the answer");
        assert!(reply.contains(&format!("Consult {successor} started")), "{reply}");
        assert!(reply.contains("work(action=\"show\""), "{reply}");
        let consult = prefrontal_core::consult::store::ConsultStore::get_consult(store.as_ref(), &successor).unwrap().unwrap();
        let prompt: Value = serde_json::from_str(&consult.prompt_json).unwrap();
        assert_eq!(prompt["specRefireMode"], "mint_only");
        assert_eq!(prompt["refiredFrom"], CAMPAIGN);
        let decisions = store.list_spec_decisions(CAMPAIGN).unwrap();
        assert!(decisions.iter().any(|decision| decision.payload_text == ruling), "exact ruling bytes must be retained");
        assert!(store.get(&ask).unwrap().unwrap().answer.is_none(), "launch must not consume the ask before promotion");
        let second_ruling = "R2. Use src/other.rs instead.";
        let second = mint_park_prompt(&store, &runtime, second_ruling).await;
        assert!(second.starts_with("Error:"), "{second}");
        assert!(second.contains(&successor), "{second}");
        // Successor promotion can add a supersession decision to the source in
        // the background. Check the refused ruling's bytes, not the total count.
        assert!(store.list_spec_decisions(CAMPAIGN).unwrap().iter().all(|decision| decision.payload_text != second_ruling),
            "a refused ruling must not be recorded");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn work_prompt_mint_rejected_keep_parked_and_bare_refire_option() {
        use prefrontal_core::campaign::{CampaignStore, CampaignPhase};
        let (store, runtime, ask) = parked_mint_rejected_runtime();
        for answer in ["supply citation ruling and refire", "  Supply citation ruling and refire.  "] {
            let reply = mint_park_prompt(&store, &runtime, answer).await;
            assert_eq!(reply, "The corrected rulings are missing, so no answer was recorded. Write them after the option, in the same prompt.");
            assert!(store.get(&ask).unwrap().unwrap().answer.is_none());
            assert!(store.live_spec_refire_successor(CAMPAIGN).unwrap().is_none());
        }
        let reply = mint_park_prompt(&store, &runtime, "keep parked").await;
        assert!(reply.contains(&format!("Answered parked ask {ask}:")), "{reply}");
        assert_eq!(store.get(&ask).unwrap().unwrap().answer.as_deref(), Some("keep parked"));
        assert_eq!(store.get_campaign(CAMPAIGN).unwrap().unwrap().phase, CampaignPhase::Mint);
        assert!(store.live_spec_refire_successor(CAMPAIGN).unwrap().is_none());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn keep_parked_with_punctuation_stays_parked() {
        use prefrontal_core::campaign::{CampaignPhase, CampaignStore};
        for answer in ["Keep parked.", "Keep parked for now", "Keep parked; R1. Use src/only.rs."] {
            let (store, runtime, ask) = parked_mint_rejected_runtime();
            let reply = mint_park_prompt(&store, &runtime, answer).await;
            let successor = store.live_spec_refire_successor(CAMPAIGN).unwrap();
            assert!(successor.is_none(), "{answer:?} started refire successor {successor:?}; reply: {reply}");
            assert!(reply.contains(&format!("Answered parked ask {ask}:")), "{reply}");
            assert_eq!(store.get(&ask).unwrap().unwrap().answer.as_deref(), Some(answer));
            assert_eq!(store.get_campaign(CAMPAIGN).unwrap().unwrap().phase, CampaignPhase::Mint);
        }
    }

    #[tokio::test]
    async fn seating_shortfall_keep_parked_answers_are_recorded_through_both_routes() {
        use prefrontal_core::campaign::{CampaignPhase, CampaignStore, SpecRefireParkAsk};
        use prefrontal_core::consult::store::ConsultStore;

        for answer in ["keep parked", "Keep parked.", "hold", "Hold.", "wait", "Wait!", "Do not run on one seat."] {
            for via_prompt in [true, false] {
                let ScratchPath { scratch, path } = temp_path("seating-shortfall-answer.sqlite");
                let root = path.parent().unwrap().to_path_buf();
                let store = Arc::new(prefrontal_core_store::open_migrated_for_tests(&dev_descriptor("seating-shortfall-answer", path.to_string_lossy())).unwrap().with_test_scratch(scratch));
                seed_prompt_spec_campaign(&store, &root);
                let conn = rusqlite::Connection::open(&path).unwrap();
                conn.execute("UPDATE campaign SET phase='spec_rounds_pending' WHERE campaign_id=?1", [CAMPAIGN]).unwrap();
                conn.execute("UPDATE consult SET consult_kind='spec',phase='spec_rounds_pending' WHERE consult_id=?1", [CAMPAIGN]).unwrap();
                drop(conn);
                let runtime = Arc::new(prefrontal_core_module::manager_runtime::ManagerRuntime::new_for_tests(
                    store.clone(), root.join("subc.json"), path, root,
                ));
                let snapshot = store.get_consult_snapshot(CAMPAIGN).unwrap().unwrap();
                assert!(runtime.campaign().park_spec_seating_shortfall(runtime.campaign_ports(), &snapshot, 4, 1, None, AT).unwrap());
                let id = SpecRefireParkAsk::SeatingShortfall.request_id(CAMPAIGN);
                if via_prompt {
                    record_seen_notice(&store, &id);
                    let reply = prompt_text_with_refire(&store, CAMPAIGN, OWNER, answer, Some(&runtime)).await;
                    assert!(reply.contains(&format!("Answered parked ask {id}:")), "{answer:?}: {reply}");
                } else {
                    register_owner_head(&store);
                    let reply = call_for_test(super::persist_answer, json!({
                        "requestID": id, "answer": answer, "callerSession": OWNER, "expectedRevision": 1,
                    }), &store, None).unwrap();
                    assert_eq!(reply["ok"], true, "{answer:?}: {reply}");
                }
                assert_eq!(store.get(&id).unwrap().unwrap().answer.as_deref(), Some(answer));
                assert_eq!(store.get_campaign(CAMPAIGN).unwrap().unwrap().phase, CampaignPhase::SpecRoundsPending);
                assert!(store.live_spec_refire_successor(CAMPAIGN).unwrap().is_none());
            }
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn work_prompt_mint_rejected_refire_refusal_leaves_ask_open() {
        use prefrontal_core::campaign::CampaignStore;
        let (store, runtime, ask) = parked_mint_rejected_runtime();
        let reply = mint_park_prompt(&store, &runtime,
            "R1. Use src/only.rs.\n\nR1. Use src/other.rs.").await;
        assert!(reply.starts_with("Error:"), "{reply}");
        assert!(reply.contains("uses ruling id R1 more than once"), "{reply}");
        assert!(store.get(&ask).unwrap().unwrap().answer.is_none());
        assert!(store.live_spec_refire_successor(CAMPAIGN).unwrap().is_none());
        assert!(store.list_spec_decisions(CAMPAIGN).unwrap().is_empty());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn work_prompt_mint_rejected_stale_revision_refuses_without_refiring() {
        use prefrontal_core::campaign::CampaignStore;
        let (store, runtime, ask) = parked_mint_rejected_runtime();
        assert!(matches!(store.persist_answer_by(&ask, "keep parked", AT + 1, Some(OWNER)).unwrap(),
            PersistAnswerResult::Ok { .. }));
        let reopened = store.reopen_campaign_ask(&ask, "keep parked", "Corrected citation details", AT + 2)
            .unwrap().expect("the answered park should reopen");
        assert_eq!(reopened.parent_session_id.as_deref(), Some(OWNER));
        assert_eq!(store.ask_wire_projection(&reopened).unwrap()["revision"], 2);
        let error = runtime.campaign().refire_spec_parked_answer(runtime.owned_campaign_ports(), json!({
            "askId": ask, "answer": "R1. Use src/only.rs.", "callerSession": OWNER, "revision": 1,
        })).await.unwrap_err();
        assert!(error.message.contains("Recovery ask changed"), "{}", error.message);
        let current = store.get(&ask).unwrap().unwrap();
        assert!(current.answer.is_none());
        assert!(current.answered_at.is_none());
        assert!(current.canceled_at.is_none());
        assert!(store.live_spec_refire_successor(CAMPAIGN).unwrap().is_none());
        assert!(store.list_spec_decisions(CAMPAIGN).unwrap().is_empty());
    }

    fn owner_ask_input(store: &SharedStore, id: &str, task: &str) -> RecordAskInput {
        use prefrontal_core::consult::{store::ConsultStore, CreateConsultInput};
        if store.get_consult(CAMPAIGN).unwrap().is_none() {
            { let input = &CreateConsultInput {
                consult_id: CAMPAIGN.into(), caller_kind: "primary".into(), caller_session: Some(OWNER.into()),
                caller_directory: "/repo".into(), prompt_json: "{}".into(), panel_context: None,
                resolved_scope_json: "{}".into(), roster_json: "[]".into(), selection_mode: "roster".into(),
                effective_config_json: Some(serde_json::json!({"maxPanelSize":5,"iqFloor":{"audit":70.0,"designReview":70.0,"diagnose":80.0,"evaluate":60.0,"explain":50.0},"proMemberMaxPackageTokens":12000,"gather":{"maxPackageTokens":{"audit":48000,"designReview":40000,"diagnose":32000,"evaluate":24000,"explain":12000},"maxSteps":80}}).to_string()), available_models_json: "[]".into(), exclude_route_keys_json: "[]".into(),
                subscription_keys_json: "[]".into(), caller_provider_id: "provider".into(),
                evidence_head_sha: String::new(), evidence_ref: None, evidence_includes_json: "[]".into(), spec_draft_snapshot: None,
            }; store.create_consult_with_project_identity(input, &prefrontal_core_store::ProjectIdentitySnapshot::new((input.caller_directory.clone()).to_string(), "fixture-project", false, None).unwrap(), AT) }.unwrap();
        }
        let mut input = user_input();
        input.request_id = Some(id.into());
        input.recipient_kind = AskRecipientKind::ParentSession;
        input.asker_session_id = CAMPAIGN.into();
        input.task_id = Some(task.into());
        input.parent_session_id = Some(OWNER.into());
        input.owner_instance_id = Some("broca".into());
        input.question = "Campaign is parked; keep parked or supply corrected content".into();
        if id.starts_with("spec-ruling-application-failed-") {
            input.options = Some(serde_json::from_value(json!([
                {"label": "supply corrected rulings and refire"}, {"label": "keep parked"}
            ])).unwrap());
        }
        input.asked_at = Some(AT);
        input.silence_policy = None;
        input
    }

    #[tokio::test]
    async fn fold_budget_options_reach_the_owner_loop_through_both_answer_routes() {
        use prefrontal_core::consult::store::ConsultStore;
        use prefrontal_core_store::SpecDecisionKind;

        for (answer, via_prompt, expected) in [
            ("1", false, "mint_over_ceiling"),
            ("1. mint over ceiling", false, "mint_over_ceiling"),
            ("2", true, "split_campaign"),
            ("Split the campaign. The second draft owns retries.", true, "split_campaign"),
            ("3", true, "refire_with_consolidating_rulings"),
            ("refire with consolidating rulings", false, "refire_with_consolidating_rulings"),
        ] {
            let ScratchPath { scratch, path } = temp_path("fold-budget-options.sqlite");
            let root = path.parent().unwrap().to_path_buf();
            let store = Arc::new(prefrontal_core_store::open_migrated_for_tests(&dev_descriptor("fold-budget-options", path.to_string_lossy())).unwrap().with_test_scratch(scratch));
            seed_prompt_spec_campaign(&store, &root);
            let conn = rusqlite::Connection::open(&path).unwrap();
            conn.execute(
                "UPDATE campaign SET phase='merge', holding_reason='escalation_parked', spec_document_json=?2 WHERE campaign_id=?1",
                rusqlite::params![CAMPAIGN, json!({"schema":1,"sections":{"constraints":"x".repeat(101_000)}}).to_string()],
            ).unwrap();
            conn.execute("UPDATE consult SET phase='merge', round=1 WHERE consult_id=?1", [CAMPAIGN]).unwrap();
            drop(conn);

            let id = format!("owner-loop-{CAMPAIGN}-r0");
            register_owner_head(&store);
            let mut input = owner_ask_input(&store, &id, CAMPAIGN);
            input.context = Some("Spec fold budget terminal park for round 0".into());
            input.options = Some(["mint over ceiling", "split the campaign", "refire with consolidating rulings"].into_iter().map(|label| AskOption {
                label: label.into(), description: None, tradeoff: None, recommended: None,
            }).collect());
            store.record(&input).unwrap();
            let ask = store.get(&id).unwrap().unwrap();
            assert!(prefrontal_campaign::spec::runtime::spec_recovery_answer(
                &ask, "R1. Replace the retry policy with bounded backoff.",
            ).is_none(), "fold-budget replies go through its option parser, not the recovery refire route");

            if via_prompt {
                let read = call_for_test(super::get, json!({"requestID": id, "callerSession": OWNER, "callerIsHead": true}), &store, None).unwrap();
                let seen = read["ownerSeenAtMs"].as_i64().unwrap();
                let reply = call_for_test(super::prompt_campaign, json!({
                    "taskID": CAMPAIGN, "callerSession": OWNER, "prompt": answer, "promptReceivedAtMs": seen + 1,
                }), &store, None).unwrap();
                assert!(reply["rendered_text"].as_str().is_some_and(|text| text.starts_with("Answered parked ask")), "{answer:?}: {reply}");
            } else {
                let reply = call_for_test(super::persist_answer, json!({
                    "requestID": id, "answer": answer, "callerSession": OWNER, "answeredBy": OWNER, "expectedRevision": 1,
                }), &store, None).unwrap();
                assert_eq!(reply["ok"], true, "{answer:?}: {reply}");
            }
            assert_eq!(store.get(&id).unwrap().unwrap().answer.as_deref(), Some(answer));

            let runtime = prefrontal_core_module::manager_runtime::ManagerRuntime::new_for_tests(
                store.clone(), root.join("subc.json"), path, root,
            );
            let snapshot = store.get_consult_snapshot(CAMPAIGN).unwrap().unwrap();
            runtime.campaign().spec_drive_owner_loop_parked_seam(runtime.campaign_ports(), &snapshot).await.unwrap();
            let decision = store.latest_spec_decision(CAMPAIGN, SpecDecisionKind::OwnerAnswer).unwrap().unwrap();
            let payload: Value = serde_json::from_str(&decision.payload_text).unwrap();
            assert_eq!(payload["decision"], expected, "{answer:?}");
        }
    }

    async fn assert_prompt_answers_and_retires_reminder(kind: &str) {
        let store = fresh_store(kind);
        let id = format!("{kind}-{CAMPAIGN}");
        record_owner_ask(&store, &id, CAMPAIGN);
        store
            .record_intent(
                &RecordIntentInput {
                    effect_id: "owner-reminder".into(),
                    task_id: None,
                    effect_type: "renudge_parent".into(),
                    target_session: Some(OWNER.into()),
                    owner_provider: format!("pi-plugin:{OWNER}"),
                    intent_epoch: 0,
                    transport: Some("pi_plugin".into()),
                    payload_json: json!({"ask_reminder": {"asks": [{"ask_id": id}]}}).to_string(),
                    reconcile_deadline: None,
                },
                AT,
            )
            .unwrap();
        // Establish that this reminder really would be delivered before answering.
        assert!(matches!(
            store
                .recheck_ask_reminder("owner-reminder", AT + 1, false, |_| "pending".into())
                .unwrap(),
            AskReminderRecheck::Pending(_)
        ));
        record_seen_notice(&store, &id);
        let reply = prompt_through_work(&store, OWNER).await;
        assert!(
            reply.contains(&format!("Answered parked ask {id}:")),
            "{reply}"
        );
        let answered = store.get(&id).unwrap().unwrap();
        assert_eq!(answered.answer.as_deref(), Some("keep parked"));
        assert!(answered.answered_at.is_some());
        assert_eq!(answered.answered_by.as_deref(), Some(OWNER));
        assert!(store
            .list_pending_consult_owner_asks(CAMPAIGN)
            .unwrap()
            .is_empty());
        assert_eq!(
            store
                .recheck_ask_reminder("owner-reminder", AT + 2, false, |_| panic!(
                    "answered ask must not remind"
                ))
                .unwrap(),
            AskReminderRecheck::Retired
        );
        assert_eq!(
            store
                .get_intent("owner-reminder")
                .unwrap()
                .unwrap()
                .terminal_reason
                .as_deref(),
            Some(ASK_REMINDER_RESOLVED_REASON)
        );
    }

    #[tokio::test]
    async fn work_prompt_answers_ruling_application_failed_and_stops_reminders() {
        assert_prompt_answers_and_retires_reminder("spec-ruling-application-failed").await;
    }

    #[tokio::test]
    async fn work_prompt_answers_finding_detail_missing_and_stops_reminders() {
        assert_prompt_answers_and_retires_reminder("spec-finding-detail-missing").await;
    }

    #[test]
    fn work_prompt_answers_owner_ask_after_read_before_notice_delivery() {
        let store = fresh_store("campaign-read-ask");
        let id = "spec-finding-detail-missing-ct_owner_prompt";
        record_owner_ask(&store, id, CAMPAIGN);
        let read = call_for_test(super::get, json!({
            "requestID": id, "callerSession": OWNER, "callerIsHead": true,
        }), &store, None).unwrap();
        let seen = read["ownerSeenAtMs"].as_i64().unwrap();
        assert_eq!(read["noticeDeliveredAtMs"], seen);
        let reply = call_for_test(super::prompt_campaign, json!({
            "taskID": CAMPAIGN, "callerSession": OWNER, "prompt": "keep parked",
            "promptReceivedAtMs": seen + 1,
        }), &store, None).unwrap();
        let text = reply["rendered_text"].as_str().unwrap();
        assert!(text.starts_with(&format!("Answered parked ask {id}:")), "{text}");
        assert_eq!(store.get(id).unwrap().unwrap().answer.as_deref(), Some("keep parked"));
    }

    #[tokio::test]
    async fn work_prompt_answers_worker_ask_after_explicit_read_before_notice_receipt() {
        use cortexkit_role_agent_inbox::read::ItemState;

        let store = fresh_store("worker-read-before-receipt");
        register_owner_head(&store);
        let task = "bg_worker_read_before_receipt";
        let id = "ask_worker_read_before_receipt";
        seed_worker_work_item(&store, task, "ses_worker_read_before_receipt");
        let mut input = user_input();
        input.request_id = Some(id.into());
        input.recipient_kind = AskRecipientKind::ParentSession;
        input.asker_session_id = "ses_worker_read_before_receipt".into();
        input.task_id = Some(task.into());
        input.parent_session_id = Some(OWNER.into());
        input.question = "Park or continue?".into();
        input.blocking = Some(true);
        input.asked_at = Some(AT);
        input.silence_policy = None;
        store.record(&input).unwrap();
        let item = store.inbox_core_item_by_source("ask_wake", "key", id).unwrap().unwrap();
        assert_eq!(item.state, ItemState::Pending);
        assert!(item.attempt_id.is_none());
        let unseen = call_for_test(super::get_active_for_task, json!({"taskID": task}), &store, None).unwrap();
        assert!(unseen.get("noticeDeliveredAtMs").is_none());

        let read = call_for_test(super::get, json!({
            "requestID": id, "callerSession": OWNER, "callerIsHead": true,
        }), &store, None).unwrap();
        assert!(read["ownerSeenAtMs"].is_i64());
        assert_eq!(store.inbox_get(&item.item_id).unwrap().unwrap().state, ItemState::Pending);
        let reply = prompt_ask_through_work(&store, id, OWNER).await;
        assert!(reply.starts_with(&format!("Answered parked ask {id}:")), "{reply}");
        let answered = store.get(id).unwrap().unwrap();
        assert_eq!(answered.answer.as_deref(), Some("keep parked"));
        assert_eq!(answered.answered_by.as_deref(), Some(OWNER));
    }

    #[tokio::test]
    async fn work_prompt_does_not_answer_owner_ask_before_notice_delivery() {
        let store = fresh_store("campaign-unseen-ask");
        let id = "spec-ruling-application-failed-ct_owner_prompt";
        record_owner_ask(&store, id, CAMPAIGN);
        let reply = prompt_through_work(&store, OWNER).await;
        assert!(reply.contains(&format!("Not taken as an answer: ask {id}")), "{reply}");
        assert!(store.get(id).unwrap().unwrap().answered_at.is_none());
        assert!(store.list_pending_consult_owner_asks(CAMPAIGN).unwrap().iter().any(|ask| ask.request_id == id));
    }

    #[tokio::test]
    async fn work_prompt_answers_campaign_ask_after_runner_confirms_wake() {
        use crate::work_tool_runtime::ask_wake::{DeliveryReader, Probe, ProbeCall};
        use cortexkit_role_llm_runner::ops::SESSION_SEND_STATUS;
        use prefrontal_core_store::{inbox::AttemptPhase, runner_head::RunnerHeadSubscriptionBinding};

        struct Delivered(String);

        #[async_trait::async_trait]
        impl DeliveryReader for Delivered {
            async fn read(
                &self,
                _: &RunnerHeadSubscriptionBinding,
                method: &str,
                request: Value,
            ) -> Result<Option<Value>, subc_protocol::ErrorBody> {
                assert_eq!(method, SESSION_SEND_STATUS);
                assert_eq!(request, json!({"send_id": self.0}));
                Ok(Some(json!({"state":"active", "delivered":{"as":"step", "ref":"wake-message"}})))
            }
        }

        let store = fresh_store("campaign-ask-receipt-lag");
        let id = "spec-ruling-application-failed-ct_owner_prompt";
        record_owner_ask(&store, id, CAMPAIGN);
        let attempt = send_owner_notice(&store, id);
        let refused = prompt_through_work(&store, OWNER).await;
        assert!(refused.contains("you haven't seen this question yet"), "{refused}");
        assert!(store.get(id).unwrap().unwrap().answer.is_none());
        assert_eq!(store.inbox_attempt(&attempt.attempt_id).unwrap().unwrap().phase, AttemptPhase::Sending);

        let binding = store.runner_head_route("owner-head").unwrap().unwrap();
        assert_eq!(store.inbox_runner_head_ask_sends(&binding, id, 1, AT + 3).unwrap(), [attempt.send_id.clone()]);
        // The runner can deliver the wake and call work before the inbox settles its send.
        let result = prompt_text_with_probe(&store, CAMPAIGN, OWNER, "keep parked", None, Some(Probe {
            binding: &binding,
            reader: &Delivered(attempt.send_id),
            call: ProbeCall::Direct("campaign-owner-prompt"),
            deadline: tokio::time::Instant::now() + crate::work_tool_runtime::ask_wake::PROBE_TIMEOUT,
            still_waiting: &|| true,
        })).await;
        assert!(result.starts_with(&format!("Answered parked ask {id}:")), "{result}");
        let answer = store.get(id).unwrap().unwrap();
        assert_eq!(answer.answer.as_deref(), Some("keep parked"));
        assert_eq!(answer.answered_by.as_deref(), Some(OWNER));
        assert!(store.ask_wire_projection(&answer).unwrap()["ownerSeenAtMs"].is_null());
    }

    #[tokio::test]
    async fn work_prompt_answers_campaign_and_worker_questions_returned_by_inbox_read() {
        use cortexkit_role_agent_inbox::read::ItemState;
        use prefrontal_core_module::inbox::{
            family_a::CoreTemplates,
            tools::{InboxToolRoute, InboxTools},
        };

        let store = fresh_store("inbox-read-counts-as-seen");
        let campaign_ask = "spec-ruling-application-failed-ct_owner_prompt";
        record_owner_ask(&store, campaign_ask, CAMPAIGN);
        let worker = "bg_worker_inbox_read";
        let worker_ask = "ask_worker_inbox_read";
        seed_worker_work_item(&store, worker, "ses_worker_inbox_read");
        let mut input = user_input();
        input.request_id = Some(worker_ask.into());
        input.recipient_kind = AskRecipientKind::ParentSession;
        input.asker_session_id = "ses_worker_inbox_read".into();
        input.task_id = Some(worker.into());
        input.parent_session_id = Some(OWNER.into());
        input.question = "The worker found a conflict. Should it proceed?".into();
        input.blocking = Some(true);
        input.asked_at = Some(AT);
        input.silence_policy = None;
        store.record(&input).unwrap();

        let templates = CoreTemplates::new(store.clone());
        let tools = InboxTools::new(&store, &templates, &["ask_wake"]);
        let route = InboxToolRoute { session: OWNER, worker_route: false };
        for (target, id) in [(CAMPAIGN, campaign_ask), (worker_ask, worker_ask)] {
            let ask = store.get(id).unwrap().unwrap();
            let item = store.inbox_core_item_by_source("ask_wake", "key", id).unwrap().unwrap();
            assert!(item.attempt_id.is_none());
            assert!(store.ask_wire_projection(&ask).unwrap()["noticeDeliveredAtMs"].is_null());
            let reply = tools.call(&route, "inbox", &json!({"action":"read", "item_id":item.item_id}), AT + 1).unwrap();
            let body = reply["body"].as_str().unwrap();
            assert!(body.contains("## Worker questions"), "{body}");
            assert!(body.contains(&ask.question), "{body}");
            let after_read = store.inbox_get(&item.item_id).unwrap().unwrap();
            assert_eq!(after_read.state, ItemState::Retired);
            assert_eq!(after_read.retired_reason.as_deref(), Some("withdrawn"));
            assert_eq!(after_read.read_at_ms, Some(AT + 1));
            let read_ask = store.get(id).unwrap().unwrap();
            assert_eq!(store.ask_wire_projection(&read_ask).unwrap()["noticeDeliveredAtMs"], AT + 1);

            let answer = prompt_ask_through_work(&store, target, OWNER).await;
            assert!(answer.starts_with(&format!("Answered parked ask {id}:")), "{answer}");
            assert_eq!(store.get(id).unwrap().unwrap().answer.as_deref(), Some("keep parked"));
        }
    }

    #[test]
    fn work_prompt_refires_from_a_leading_recovery_option_only_after_observation() {
        let store = fresh_store("campaign-unseen-refire-choice");
        let id = "spec-ruling-application-failed-ct_owner_prompt";
        record_owner_ask(&store, id, CAMPAIGN);
        let label = "Supply corrected rulings and refire";
        let answer = "Supply corrected rulings and refire\n\nCorrected rulings.\n\n1. Keep the public contract.";
        let prompt = |text, received_at| call_for_test(super::prompt_campaign, json!({
            "taskID": CAMPAIGN, "callerSession": OWNER, "prompt": text,
            "promptReceivedAtMs": received_at,
        }), &store, None).unwrap();

        let unseen = prompt(answer, AT + 1);
        assert!(unseen["specRefire"].is_null(), "{unseen}");
        let refusal = unseen["rendered_text"].as_str().unwrap();
        assert!(refusal.contains(&format!("Not taken as an answer: ask {id}")), "{refusal}");
        assert!(store.get(id).unwrap().unwrap().answer.is_none());

        record_seen_notice(&store, id);
        let missing = prompt(label, AT + 2);
        assert!(missing["specRefire"].is_null(), "{missing}");
        assert!(missing["rendered_text"].is_string(), "{missing}");
        assert!(store.get(id).unwrap().unwrap().answer.is_none());

        let seen = prompt(answer, AT + 3);
        assert_eq!(seen["specRefire"]["askId"], id);
        assert_eq!(seen["specRefire"]["answer"], answer);
    }

    #[tokio::test]
    async fn work_prompt_answers_dispatch_drift_option_before_initial_receipt_settles() {
        use prefrontal_core_store::inbox::*;
        use cortexkit_role_agent_inbox::read::ItemState;
        let store=fresh_store("dispatch-drift-initial-notice");
        register_owner_head(&store);
        let id="spec-dispatch-check-wi_slice-0";
        let mut input=owner_ask_input(&store,id,"wi_slice");
        input.question="Slice is held before dispatch: smoke.sh is missing.".into();
        input.options=Some(serde_json::from_value(json!([
            {"label":"Dispatch anyway accepting the named drift","tradeoff":"Launch with the named missing references.","recommended":false},
            {"label":"Cancel the slice","recommended":true}
        ])).unwrap());
        input.default_decision=Some("hold".into());
        store.record(&input).unwrap();
        let item=store.inbox_core_item_by_source("ask_wake","key",id).unwrap().unwrap();
        assert_eq!(item.state, ItemState::Pending);
        let answer = "Dispatch anyway accepting the named drift";
        let unseen = prompt_text_through_work(&store, CAMPAIGN, OWNER, answer).await;
        assert!(unseen.contains(&format!("Not taken as an answer: ask {id}")), "{unseen}");
        assert!(store.get(id).unwrap().unwrap().answer.is_none());
        let residence=store.inbox_target_residence(&item.target).unwrap().unwrap();
        let ClaimReply::Claimed(claim)=store.inbox_claim(&InboxClaim{
            target:item.target.clone(),candidate_ids:vec![item.item_id.clone()],trigger:ClaimTrigger::Wake,
            expected_residence_epoch:residence.epoch,observation:ActivityObservation{boot_id:"fixture".into(),sequence:1,idle:true,capabilities:json!({})},
            ride_only_ids:vec![],now_ms:AT+1,
        }).unwrap() else {panic!("the initial question must be claimable")};
        let text=prefrontal_core_module::inbox::render::render_item(&item,None,prefrontal_core_module::inbox::render::RenderMode::Idle,
            &prefrontal_core_module::inbox::family_a::CoreTemplates::new(store.clone())).unwrap();
        let adapter = prefrontal_core_module::inbox::runner_head::RunnerHeadAdapter::new(store.clone(), Arc::new(crate::ask_form_legacy_vector_tests::Runner::default()));
        use prefrontal_core_module::inbox::scheduler::InboxAdapter;
        assert_eq!(store.inbox_commit_bytes(&BytesCommit{
            attempt_id:claim.attempt.attempt_id.clone(),members:vec![RenderedMember{item_id:item.item_id.clone(),kept:true,render_failed:false,counted_only:false}],
            bytes:text.as_bytes().to_vec(),bytes_hash:"fixture".into(),wire_request:adapter.wire_request(&claim.attempt,text.as_bytes()),
            named_unconfirmed:vec![],ride_only_ids:vec![],now_ms:AT+1,
        }).unwrap(),BytesReply::Ready);
        assert!(store.inbox_mark_sending(&claim.attempt.attempt_id,AT+1).unwrap());
        assert_eq!(store.inbox_get(&item.item_id).unwrap().unwrap().state,ItemState::InFlight);
        assert_eq!(store.inbox_attempt(&claim.attempt.attempt_id).unwrap().unwrap().phase, AttemptPhase::Sending);
        let ask=store.get(id).unwrap().unwrap();
        assert!(store.ask_wire_projection(&ask).unwrap().get("noticeDeliveredAtMs").is_none());
        let reply=prompt_text_through_work(&store,CAMPAIGN,OWNER,answer).await;
        assert!(reply.contains(&format!("Answered parked ask {id}:")),"{reply}");
        store.inbox_receipt(&claim.attempt.attempt_id,&ReceiptOutcome::Landed,AT+3).unwrap();
        let answered=store.get(id).unwrap().unwrap();
        assert_eq!(answered.answer.as_deref(),Some(answer));
        assert_eq!(answered.answered_by.as_deref(),Some(OWNER));
    }

    fn record_two_dispatch_holds(name: &str) -> (SharedStore, [&'static str; 2]) {
        use prefrontal_core::work_graph::{types::{CreateWorkItemInput, WorkItemType}, WorkGraphStore};

        let ScratchPath { scratch, path } = temp_path(&name.replace(':', "-"));
        let store = Arc::new(prefrontal_core_store::open_migrated_for_tests(&dev_descriptor(
            &format!("campaign-owner-dispatch-holds-{name}"), path.to_string_lossy(),
        )).unwrap().with_test_scratch(scratch));
        store.seed_spec_campaign(&prefrontal_core_store::work_graph_fixtures::spec_test::SpecCampaignFixture {
            campaign_id: CAMPAIGN.into(), caller_kind: "primary".into(), caller_session: Some(OWNER.into()),
            caller_directory: PROJECT_DIRECTORY.into(), prompt_json: json!({"prompt":"Held slices"}).to_string(),
            resolved_scope_json: "{}".into(), roster_json: "[]".into(), selection_mode: "roster".into(),
            effective_config_json: None, available_models_json: "[]".into(),
            exclude_route_keys_json: "[]".into(), subscription_keys_json: "[]".into(), caller_provider_id: "provider".into(),
            panel_context: None,
            caller_harness: None, caller_identity: Some(prefrontal_core_store::ProjectIdentitySnapshot {
                origin_dir: PROJECT_DIRECTORY.into(), project_id: "fixture-project".into(), provisional: false, provisional_since: None,
            }),
        }, AT).unwrap();
        let conn = rusqlite::Connection::open(&path).unwrap();
        let epic_id = format!("wi:{CAMPAIGN}:0:epic");
        let mut epic = CreateWorkItemInput::new(WorkItemType::Epic, "Held campaign");
        epic.id = Some(epic_id.clone());
        epic.created_by = Some(OWNER.into());
        epic.origin_directory = Some(PROJECT_DIRECTORY.into());
        store.create_item(&epic).unwrap();
        let ids = ["spec-dispatch-check-wi:ct_owner_prompt:0:slice_a-0", "spec-dispatch-check-wi:ct_owner_prompt:0:slice_b-0"];
        for (index, (id, slice)) in ids.iter().zip(["wi:ct_owner_prompt:0:slice_a", "wi:ct_owner_prompt:0:slice_b"]).enumerate() {
            let mut input = owner_ask_input(&store, id, slice);
            let mut item = CreateWorkItemInput::new(WorkItemType::Task, format!("Held slice {slice}"));
            item.id = Some(slice.into());
            item.parent_id = Some(epic_id.clone());
            item.created_by = Some(OWNER.into());
            item.origin_directory = Some(PROJECT_DIRECTORY.into());
            store.create_item(&item).unwrap();
            // The work tool checks the slice's campaign project before it routes
            // an answer, even when no worker execution has been launched yet.
            conn.execute(
                "UPDATE work_items SET campaign_id=?2,campaign_revision=0,campaign_role=?3 WHERE id=?1",
                rusqlite::params![slice, CAMPAIGN, slice.rsplit(':').next().unwrap()],
            ).unwrap();
            input.question = format!("Slice {slice} is held before dispatch\nMissing reference details");
            input.asked_at = Some(AT + index as i64);
            input.blocking = Some(true);
            store.record(&input).unwrap();
            record_seen_notice(&store, id);
        }
        conn.execute("UPDATE work_items SET campaign_id=?2,campaign_revision=0,campaign_role='epic' WHERE id=?1",
            rusqlite::params![epic_id, CAMPAIGN]).unwrap();
        (store, ids)
    }

    #[tokio::test]
    async fn work_prompt_campaign_multiple_holds_requires_slice() {
        let (store, ids) = record_two_dispatch_holds("campaign-two-holds-unnamed");
        let reply = prompt_through_work(&store, OWNER).await;
        assert!(reply.contains("[campaign_answer_target_required]"), "{reply}");
        assert!(reply.contains("- wi:ct_owner_prompt:0:slice_a: Slice wi:ct_owner_prompt:0:slice_a is held before dispatch"), "{reply}");
        assert!(reply.contains("- wi:ct_owner_prompt:0:slice_b: Slice wi:ct_owner_prompt:0:slice_b is held before dispatch"), "{reply}");
        assert!(!reply.contains("Missing reference details"), "{reply}");
        for id in ids {
            assert!(store.get(id).unwrap().unwrap().answer.is_none(), "{id}");
        }
    }

    /// Two seats can wait for their providers at once, before the campaign has a slice.
    #[tokio::test]
    async fn work_prompt_answers_one_of_two_campaign_questions_by_its_id() {
        let store = fresh_store("campaign-two-provider-waits");
        let folder = prefrontal_test_support::ScratchDir::new("campaign-two-provider-waits");
        // Such a question only counts while its campaign goes on.
        seed_prompt_spec_campaign(&store, folder.path());
        let [first, second] = ["a", "b"].map(|seat| format!("owner-loop-wall-{CAMPAIGN}-seat-{seat}"));
        for (at, id) in [&first, &second].into_iter().enumerate() {
            let mut input = owner_ask_input(&store, id, CAMPAIGN);
            input.question = format!("SPEC! wait\nSeat {at} waits for its provider. Evidence: route x.");
            input.options = Some(serde_json::from_value(json!([
                {"label": "continue with the seats available"}, {"label": "refire with roster X"}
            ])).unwrap());
            // A notice can be claimed once its question has been asked.
            input.asked_at = Some(AT - 1 + at as i64);
            input.scope = Some("spec provider retry_after wall".into());
            register_owner_head(&store);
            store.record(&input).unwrap();
        }
        let answer = "continue with the seats available";
        let unseen = prompt_text_through_work(&store, &first, OWNER, answer).await;
        assert!(unseen.contains(&format!("Not taken as an answer: ask {first}")), "{unseen}");
        assert!(unseen.contains(&format!("id=\"{CAMPAIGN}\"")), "the campaign is what the head can show: {unseen}");
        for id in [&first, &second] {
            record_seen_notice(&store, id);
        }

        let unnamed = prompt_text_through_work(&store, CAMPAIGN, OWNER, answer).await;
        assert_eq!(unnamed, format!("Error: [campaign_answer_target_required] {CAMPAIGN} has 2 open questions. Answer one by its id:\n{second}: SPEC! wait Seat 1 waits for its provider.\n{first}: SPEC! wait Seat 0 waits for its provider."));
        let stranger = prompt_text_through_work(&store, &first, "ses_other", answer).await;
        assert!(stranger.contains("not caller session ses_other"), "{stranger}");
        for id in [&first, &second] {
            assert!(store.get(id).unwrap().unwrap().answer.is_none(), "{id}");
        }

        let reply = prompt_text_through_work(&store, &first, OWNER, answer).await;
        assert!(reply.contains(&format!("Answered parked ask {first}:")), "{reply}");
        assert_eq!(store.get(&first).unwrap().unwrap().answer.as_deref(), Some(answer));
        assert!(store.get(&second).unwrap().unwrap().answer.is_none());
        let again = prompt_text_through_work(&store, &first, OWNER, answer).await;
        assert_eq!(again, format!("Error: [campaign_ask_resolved] Campaign {CAMPAIGN}'s pending ask was resolved before this prompt."));
    }

    #[tokio::test]
    async fn work_prompt_slice_answers_only_its_hold_with_two_open() {
        for slice in ["wi:ct_owner_prompt:0:slice_a", "wi:ct_owner_prompt:0:slice_b"] {
            let (store, ids) = record_two_dispatch_holds(slice);
            let reply = prompt_ask_through_work(&store, slice, OWNER).await;
            assert!(reply.contains(&format!("Answered parked ask spec-dispatch-check-{slice}-0:")), "{reply}");
            for id in ids {
                let ask = store.get(id).unwrap().unwrap();
                if ask.task_id.as_deref() == Some(slice) {
                    assert_eq!(ask.answer.as_deref(), Some("keep parked"));
                    assert_eq!(ask.answered_by.as_deref(), Some(OWNER));
                } else {
                    assert!(ask.answer.is_none(), "{id}");
                }
            }
        }
    }

    #[tokio::test]
    async fn work_prompt_campaign_without_pending_ask_refuses_without_worker_fallback() {
        use prefrontal_core::manager::store::ManagerTaskStore;

        let store = fresh_store("campaign-no-ask");
        let reply = prompt_through_work(&store, OWNER).await;
        assert!(reply.starts_with(&format!("Error: unknown id {CAMPAIGN}")), "{reply}");
        assert!(store.list_pending_consult_owner_asks(CAMPAIGN).unwrap().is_empty());
        assert!(store.list_tasks_by_parent(OWNER).unwrap().is_empty());
    }

    #[tokio::test]
    async fn work_prompt_pending_slice_stores_only_the_campaign_owners_addenda() {
        use prefrontal_core::work_graph::types::{MintGraphInput, MintSliceInput, RigorLevel};
        let store = fresh_store("pending-slice-owner-addenda");
        let _ = owner_ask_input(&store, "unused", CAMPAIGN);
        store.mint_graph(&MintGraphInput {
            campaign_id: CAMPAIGN.into(), revision: 1, rigor: RigorLevel::R1,
            epic_title: "Pending slice".into(), spec_document_ref: "test://slice".into(),
            slices: vec![MintSliceInput { title: "Minted title".into(), acceptance_criteria: vec!["Minted criterion".into()], dependencies: vec![], file_fence: vec![], description: None }],
        }).unwrap();
        let slice = format!("wi:{CAMPAIGN}:1:s1");
        let refused = prompt_text_through_work(&store, &slice, "ses_other", "Untrusted change").await;
        assert!(refused.contains("[no_execution]"), "{refused}");
        assert!(store.slice_owner_addenda(&slice).unwrap().is_empty());
        for text in ["No per-fix mutation checks", "Keep filtered tests"] {
            let reply = prompt_text_through_work(&store, &slice, OWNER, text).await;
            assert!(reply.contains("Owner addendum stored"), "{reply}");
            assert!(reply.contains("brief at dispatch"), "{reply}");
        }
        assert_eq!(store.slice_owner_addenda(&slice).unwrap().iter().map(|row| row.text.as_str()).collect::<Vec<_>>(), ["No per-fix mutation checks", "Keep filtered tests"]);
    }

    #[test]
    fn work_prompt_pending_slice_demand_amendment_is_owner_only_and_validated() {
        use prefrontal_core::work_graph::types::{MintGraphInput, MintSliceInput, RigorLevel};
        let store = fresh_store("pending-slice-owner-demand");
        let _ = owner_ask_input(&store, "unused", CAMPAIGN);
        store.mint_graph(&MintGraphInput {
            campaign_id: CAMPAIGN.into(), revision: 1, rigor: RigorLevel::R1,
            epic_title: "Pending demand".into(), spec_document_ref: "test://slice".into(),
            slices: vec![MintSliceInput { title: "Pending".into(), acceptance_criteria: vec!["Scoped tests".into()], dependencies: vec![], file_fence: vec![], description: None }],
        }).unwrap();
        let slice = format!("wi:{CAMPAIGN}:1:s1");
        let amend = |caller: &str, iq: Value| call_for_test(super::prompt_campaign, json!({"taskID":slice,"callerSession":caller,"iq":iq}), &store, None);
        assert!(amend("ses_other", json!(88)).unwrap()["rendered_text"].as_str().unwrap().contains("campaign_owner_required"));
        assert!(amend(OWNER, json!(101)).is_err());
        assert!(amend(OWNER, json!(88.5)).is_err());
        assert!(store.slice_owner_demand(&slice).unwrap().is_none());
        assert!(amend(OWNER, json!(88)).unwrap()["rendered_text"].as_str().unwrap().contains("Owner demand override stored"));
        assert_eq!(store.slice_owner_demand(&slice).unwrap().unwrap().iq, Some(88));
        let both = call_for_test(super::prompt_campaign, json!({"taskID":slice,"callerSession":OWNER,"iq":93,"prompt":"Read the results first."}), &store, None).unwrap();
        let both = both["rendered_text"].as_str().unwrap();
        assert!(both.contains("(iq 93)") && both.contains("The text is stored too"), "{both}");
        assert_eq!(store.slice_owner_addenda(&slice).unwrap().len(), 1);
        let invalid_pin = call_for_test(super::prompt_campaign, json!({"taskID":slice,"callerSession":OWNER,"model":"not a pin"}), &store, None).unwrap_err();
        assert_eq!(invalid_pin.code, "invalid_model_pin");
    }

    #[tokio::test]
    async fn work_prompt_campaign_ask_preserves_recipient_authority() {
        let store = fresh_store("campaign-ask-authority");
        record_owner_ask(
            &store,
            "spec-ruling-application-failed-ct_owner_prompt",
            CAMPAIGN,
        );
        assert!(prompt_through_work(&store, "ses_other").await.contains("not caller session ses_other"));
        assert!(store
            .get("spec-ruling-application-failed-ct_owner_prompt")
            .unwrap()
            .unwrap()
            .answer
            .is_none());
    }

    const MODULE_SRC: &str = "crates/prefrontal-core-module/src";
    const STORE_SRC: &str = "crates/prefrontal-core-store/src";

    // Associate every owner-ask producer with a concrete request shape. The
    // source inventory below makes a newly added producer require a lookup case,
    // instead of letting this list quietly become a subset of the real asks.
    // Keys are `<workspace-relative file>::<function>`.
    const PRODUCERS: &[(&str, &str)] = &[
        ("crates/prefrontal-campaign/src/spec/runtime/dispatch.rs::spec_dispatch_check_ask_input", "spec-dispatch-check-wi_slice-0"),
        ("crates/prefrontal-campaign/src/spec/runtime/ruling_application.rs::park_spec_ruling_application_inner", "spec-ruling-application-failed-ct_owner_prompt"),
        ("crates/prefrontal-campaign/src/spec/runtime/aggregator_admission.rs::park_spec_aggregator_credit", "spec-aggregator-credit-ct_owner_prompt"),
        ("crates/prefrontal-campaign/src/spec/runtime/merge.rs::park_spec_merge_exhausted", "spec-merge-exhausted-ct_owner_prompt"),
        ("crates/prefrontal-campaign/src/spec/runtime/owner_loop.rs::build_owner_loop_escalation_ask", "owner-loop-ct_owner_prompt-r0"),
        ("crates/prefrontal-campaign/src/spec/runtime/owner_loop.rs::create_fold_over_budget_ask", "owner-loop-ct_owner_prompt-r1"),
        (
            "crates/prefrontal-campaign/src/spec/runtime/mint.rs::park_spec_slice_plan_rejected_after_reask",
            "slice-plan-rejected-fence_citation_refused-ct_owner_prompt",
        ),
        ("crates/prefrontal-campaign/src/spec/runtime/mint.rs::park_spec_slice_plan_absent", "slice-plan-absent-ct_owner_prompt"),
        ("crates/prefrontal-campaign/src/spec/runtime/mint.rs::park_spec_missing_details", "spec-finding-detail-missing-ct_owner_prompt"),
        ("crates/prefrontal-campaign/src/spec/runtime/mint.rs::park_spec_stale_integration_ref", "spec-integration-ref-ct_owner_prompt"),
        ("crates/prefrontal-campaign/src/consult/runtime/drive.rs::park_spec_decode_refusal", "owner-loop-wall-attempt-decode"),
        ("crates/prefrontal-campaign/src/consult/runtime/drive.rs::park_spec_seating_shortfall", "owner-loop-wall-ct_owner_prompt-seating"),
        ("crates/prefrontal-campaign/src/consult/runtime/drive.rs::park_spec_provider_retry_after", "owner-loop-wall-attempt"),
        // Inserted with SQL inside the campaign store's clarify transaction.
        // Gather-none-succeeded and mint-pending convergence decisions both use
        // build_owner_loop_escalation_ask above.
        ("crates/prefrontal-core-store/src/campaign.rs::record_clarification_ask", "clarify-ct_owner_prompt-n1"),
    ];

    // Every other production function that constructs a `RecordAskInput` or
    // inserts into `ask_requests`, with the reason it is not a campaign owner
    // ask. Discovery must account for each writer as one or the other, so an
    // owner-ask producer added anywhere in the scanned crates cannot go
    // unnoticed. Keys are `<workspace-relative file>::<function>`.
    const OTHER_ASK_WRITERS: &[(&str, &str)] = &[
        ("dispatch/ask.rs::update_user_ask", "ask.update_user_ask: rewrites an open user ask in place"),
        ("main.rs::handle_ask_tool_call_with_fallback_id", "a worker's ask tool call, asked by the worker's session"),
        ("runner_head_tool_runtime/hire_tool.rs::execute", "a hire or retire decision addressed to the person, not a campaign owner ask"),
        ("session_notice.rs::dispatch_session_notice_inner", "a head or user ask parked for a worker session notice"),
        ("crates/prefrontal-base/src/worker_liveness/service_watch.rs::drive_contract_stall_action", "a stalled worker's ask, asked by the worker's session"),
        (
            "crates/prefrontal-core-store/src/ask.rs::record_ask_conn_with_prepared_wake",
            "the shared insert behind every RecordAskInput; its callers are the producers",
        ),
        ("crates/prefrontal-core-store/src/ask.rs::record_campaign_approval", "campaign plan approval, addressed to the user"),
        (
            "crates/prefrontal-core-store/src/runner_head/follow_newest/choice.rs::ask_follow_newest_choice",
            "which of a Fonso's two chats goes on after a restore, addressed to the person",
        ),
        (
            "crates/prefrontal-core-store/src/work_graph_fixtures.rs::seed_grouped_campaign",
            "a test fixture that seeds a campaign with a round-owned ask; never runs in production",
        ),
        ("crates/prefrontal-core-store/src/agent_details_fixtures.rs::seed", "test-support fixture of closed user asks for the operator app read"),
        ("crates/prefrontal-core-store/src/agent_details_fixtures.rs::seed_running", "test-support fixture of a worker's open ask to its parent for the operator app read"),
        ("crates/prefrontal-core-store/src/agent_details_fixtures.rs::seed_run_state", "test-support fixture of a worker waiting on its ask, for the operator app's run-state read"),
        ("crates/prefrontal-core-store/src/agent_move/delegated_work/fixtures.rs::seed_open_work", "test-support fixture of a worker's question to its parent for agent.open_work"),
        ("crates/prefrontal-core-store/src/work_graph_fixtures.rs::seed_campaign", "test-support fixture of answered campaign asks for the operator app's work.graph read"),
        ("crates/prefrontal-core-store/src/work_graph_fixtures.rs::seed_capped_campaign", "test-support fixture of a round-capped campaign's answered asks for the work.graph read"),
        ("crates/prefrontal-core-store/src/rooms_board_read_tests/ask_eta.rs::record_open_ask", "a unit test's open user ask that a board item waits on"),
        ("crates/prefrontal-core-store/src/work_status.rs::work_status_test_seed_states", "test-support fixture of a worker's open ask for the work.status read"),
        ("crates/prefrontal-core-store/src/policy_domain/parked_fixture.rs::park_policy_ask", "test-support fixture of a policy gate decision, addressed to the user"),
    ];

    /// Expand a key that starts with a short crate-local path into its
    /// workspace-relative form; keys under the core module's `src` may omit it.
    fn qualified(key: &str) -> String {
        if key.starts_with("crates/") {
            key.to_string()
        } else {
            format!("{MODULE_SRC}/{key}")
        }
    }

    /// Whether an outer attribute's bracketed tokens mark the item it decorates
    /// as test-only: `#[test]`, `#[tokio::test(...)]`, `#[cfg(test)]` or
    /// `#[cfg(all(test, ...))]`. `cfg(not(test))` and `cfg(any(test, ...))`
    /// items also build outside tests, so they count as production.
    fn attribute_is_test_only(attribute: proc_macro2::TokenStream) -> bool {
        let tokens = attribute.into_iter().collect::<Vec<_>>();
        let mut path = Vec::new();
        let mut rest = tokens.iter();
        for token in rest.by_ref() {
            match token {
                proc_macro2::TokenTree::Ident(name) => path.push(name.to_string()),
                proc_macro2::TokenTree::Punct(punct) if punct.as_char() == ':' => {}
                other => {
                    if path == ["cfg"] {
                        if let proc_macro2::TokenTree::Group(predicate) = other {
                            return cfg_requires_test(predicate.stream());
                        }
                    }
                    break;
                }
            }
        }
        path.last().is_some_and(|last| last == "test")
    }

    fn cfg_requires_test(predicate: proc_macro2::TokenStream) -> bool {
        let tokens = predicate.into_iter().collect::<Vec<_>>();
        match tokens.as_slice() {
            [proc_macro2::TokenTree::Ident(name)] => name == "test",
            [proc_macro2::TokenTree::Ident(name), proc_macro2::TokenTree::Group(args)] if name == "all" => {
                args.stream().into_iter().any(|token| matches!(token, proc_macro2::TokenTree::Ident(name) if name == "test"))
            }
            _ => false,
        }
    }

    /// Whether a function body writes an ask: it names `RecordAskInput`
    /// (constructing or decoding one) or carries SQL that inserts into the
    /// `ask_requests` table. Macro arguments are searched too, so SQL built
    /// with `format!` is found. A caller that obtains a `RecordAskInput` only
    /// through type inference is not seen here, but every such input still
    /// reaches the store's shared insert, which this does find.
    fn writes_asks(tokens: proc_macro2::TokenStream) -> bool {
        tokens.into_iter().any(|token| match token {
            proc_macro2::TokenTree::Ident(name) => name == "RecordAskInput",
            proc_macro2::TokenTree::Literal(literal) => inserts_into_ask_requests(&literal.to_string()),
            proc_macro2::TokenTree::Group(group) => writes_asks(group.stream()),
            proc_macro2::TokenTree::Punct(_) => false,
        })
    }

    fn inserts_into_ask_requests(literal: &str) -> bool {
        let sql = literal.to_lowercase().split_whitespace().collect::<Vec<_>>().join(" ");
        sql.match_indices("into ask_requests").any(|(at, needle)| {
            sql.contains("insert")
                && !sql[at + needle.len()..].starts_with(|next: char| next.is_alphanumeric() || next == '_')
        })
    }

    /// Collect `<file>::<function>` for every function in `tokens` whose body
    /// writes an ask, skipping items under a test-only attribute. Tokens are
    /// scanned rather than parsed because runtime methods live inside
    /// `macro_rules!` bodies, which a syntax tree leaves unexpanded. A matching
    /// function's body is not searched for nested functions; the outer
    /// function is the producer.
    fn ask_writers(file: &str, tokens: proc_macro2::TokenStream, found: &mut Vec<String>) {
        let mut tokens = tokens.into_iter().peekable();
        let mut test_only = false;
        while let Some(token) = tokens.next() {
            match token {
                proc_macro2::TokenTree::Punct(punct) if punct.as_char() == '#' => {
                    if let Some(proc_macro2::TokenTree::Punct(bang)) = tokens.peek() {
                        if bang.as_char() == '!' {
                            tokens.next();
                        }
                    }
                    if let Some(proc_macro2::TokenTree::Group(attribute)) = tokens.peek() {
                        if attribute.delimiter() == proc_macro2::Delimiter::Bracket {
                            test_only |= attribute_is_test_only(attribute.stream());
                            tokens.next();
                        }
                    }
                }
                // Skip the whole test-only item: up to its body, or to the `;`
                // that ends a bodiless item such as `mod tests;`.
                _ if test_only => {
                    let mut token = Some(token);
                    while let Some(current) = token {
                        match current {
                            proc_macro2::TokenTree::Group(body) if body.delimiter() == proc_macro2::Delimiter::Brace => break,
                            proc_macro2::TokenTree::Punct(punct) if punct.as_char() == ';' => break,
                            _ => token = tokens.next(),
                        }
                    }
                    test_only = false;
                }
                proc_macro2::TokenTree::Ident(keyword) if keyword == "fn" => {
                    let Some(proc_macro2::TokenTree::Ident(name)) = tokens.next() else {
                        continue;
                    };
                    for token in tokens.by_ref() {
                        match token {
                            proc_macro2::TokenTree::Group(body) if body.delimiter() == proc_macro2::Delimiter::Brace => {
                                if writes_asks(body.stream()) {
                                    found.push(format!("{file}::{name}"));
                                }
                                break;
                            }
                            proc_macro2::TokenTree::Punct(punct) if punct.as_char() == ';' => break,
                            _ => {}
                        }
                    }
                }
                proc_macro2::TokenTree::Group(group) => ask_writers(file, group.stream(), found),
                _ => {}
            }
        }
    }

    /// Every production function in the workspace's `crates/*/src` trees that
    /// writes an ask, as sorted `<file>::<function>` keys. Files that hold only
    /// tests by naming convention (`tests.rs`, `*_tests.rs`, or anything under a
    /// `tests`, `runtime_tests` or `test_runtime` directory) are skipped; a test file that breaks the convention
    /// surfaces as an unclassified writer rather than hiding one.
    fn discover_ask_writers(workspace: &Path) -> Vec<String> {
        fn walk(dir: &Path, files: &mut Vec<std::path::PathBuf>) {
            for entry in std::fs::read_dir(dir).unwrap_or_else(|error| panic!("reading {}: {error}", dir.display())) {
                let path = entry.unwrap().path();
                let name = path.file_name().unwrap().to_string_lossy().into_owned();
                if path.is_dir() {
                    if !matches!(name.as_str(), "tests" | "runtime_tests" | "test_runtime") {
                        walk(&path, files);
                    }
                } else if name.ends_with(".rs") && name != "tests.rs" && !name.ends_with("_tests.rs") {
                    files.push(path);
                }
            }
        }
        let mut files = Vec::new();
        for krate in std::fs::read_dir(workspace.join("crates")).unwrap() {
            let src = krate.unwrap().path().join("src");
            if src.is_dir() {
                walk(&src, &mut files);
            }
        }
        let mut found = Vec::new();
        for path in files {
            let source = std::fs::read_to_string(&path).unwrap_or_else(|error| panic!("reading {}: {error}", path.display()));
            if !source.contains("RecordAskInput") && !source.to_lowercase().contains("ask_requests") {
                continue;
            }
            let file = path.strip_prefix(workspace).unwrap().to_string_lossy().replace('\\', "/");
            let tokens = source.parse().unwrap_or_else(|error| panic!("lexing {file}: {error:?}"));
            ask_writers(&file, tokens, &mut found);
        }
        found.sort();
        found
    }

    /// Writers that discovery found but neither list names, and list entries
    /// that discovery did not find. Both must be empty.
    fn unaccounted_ask_writers(found: &[String]) -> (Vec<String>, Vec<String>) {
        let mut classified = PRODUCERS
            .iter()
            .chain(OTHER_ASK_WRITERS)
            .map(|(key, _)| qualified(key))
            .collect::<Vec<_>>();
        classified.sort();
        let unclassified = found.iter().filter(|key| !classified.contains(key)).cloned().collect();
        let stale = classified.iter().filter(|key| !found.contains(key)).cloned().collect();
        (unclassified, stale)
    }

    #[test]
    fn ask_writer_discovery_finds_production_writers_and_skips_tests() {
        let source = r##"
            macro_rules! runtime_methods { () => {
                fn files_owner_ask(&self) { self.store.record(&RecordAskInput { question }); }
            } }
            impl Store {
                /// Doc comments become attributes and must not hide the next item.
                fn inserts(&self) { conn.execute("INSERT OR IGNORE INTO ask_requests (request_id) VALUES (?1)", []); }
                fn formats(&self) { conn.execute(&format!("INSERT INTO
                    ask_requests ({columns}) VALUES (?1)"), []); }
                fn reads(&self) { conn.query("SELECT * FROM ask_requests", []); }
                fn copies(&self) { conn.execute("INSERT INTO ask_requests_archive SELECT 1", []); }
            }
            #[cfg(test)] mod tests { fn helper() { RecordAskInput {}; } }
            #[cfg(all(test, unix))] fn unix_helper() { RecordAskInput {}; }
            #[tokio::test(flavor = "multi_thread")] async fn case() { RecordAskInput {}; }
            #[cfg(not(test))] fn live_only() { RecordAskInput {}; }
            fn after_tests() { let _: RecordAskInput = decode(params); }
        "##;
        let mut found = Vec::new();
        ask_writers("x.rs", source.parse().unwrap(), &mut found);
        assert_eq!(
            found,
            ["x.rs::files_owner_ask", "x.rs::inserts", "x.rs::formats", "x.rs::live_only", "x.rs::after_tests"]
        );
    }

    #[test]
    fn ask_writer_inventory_reports_unclassified_and_stale_entries() {
        let mut found = PRODUCERS.iter().chain(OTHER_ASK_WRITERS).map(|(key, _)| qualified(key)).collect::<Vec<_>>();
        let dropped = found.remove(0);
        found.push(format!("{STORE_SRC}/new_domain.rs::park_new_campaign_wall"));
        assert_eq!(
            unaccounted_ask_writers(&found),
            (vec![format!("{STORE_SRC}/new_domain.rs::park_new_campaign_wall")], vec![dropped])
        );
    }

    #[test]
    fn every_campaign_owner_ask_producer_has_a_lookup_case() {
        let workspace = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        let workspace = workspace.canonicalize().unwrap();
        let found = discover_ask_writers(&workspace);
        let (unclassified, stale) = unaccounted_ask_writers(&found);
        assert!(
            unclassified.is_empty() && stale.is_empty(),
            "classify every ask writer as an owner-ask producer with a lookup case (PRODUCERS) \
             or as another kind of ask (OTHER_ASK_WRITERS).\nunclassified: {unclassified:#?}\nstale: {stale:#?}"
        );
        for kind in prefrontal_core::campaign::SpecRefireParkAsk::ALL {
            assert!(
                PRODUCERS
                    .iter()
                    .any(|(_, id)| id.starts_with(kind.prefix())),
                "missing lookup case for {kind:?}"
            );
        }

        let path = prefrontal_test_support::scratch_root().join(format!(
            "all-owner-ask-kinds-{}-{}.db",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos(),
        ));
        let store = std::sync::Arc::new(
            prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
                "all-owner-ask-kinds",
                path.to_string_lossy(),
            ))
            .unwrap(),
        );
        register_owner_head(&store);
        rusqlite::Connection::open(&path).unwrap().execute(
            "INSERT INTO consult (consult_id, consult_kind, caller_kind, caller_session, caller_provider_id, caller_directory, prompt_json, resolved_scope_json, phase, created_at, updated_at, caller_origin_dir, caller_project_id, caller_project_id_provisional, caller_project_id_provisional_since, effective_config_json)
             VALUES (?1, 'spec', 'primary', ?2, 'opencode-head', '/repo', '{}', '{}', 'synthesize', ?3, ?3, '/repo', 'fixture-project', 0, NULL, json_object('maxPanelSize',5,'iqFloor',json_object('audit',70.0,'designReview',70.0,'diagnose',80.0,'evaluate',60.0,'explain',50.0),'gather',json_object('maxPackageTokens',json_object('audit',48000,'designReview',40000,'diagnose',32000,'evaluate',24000,'explain',12000),'maxSteps',80)))",
            rusqlite::params![CAMPAIGN, OWNER, AT],
        ).unwrap();
        for (_, id) in PRODUCERS {
            let task = if id.starts_with("spec-dispatch-check-") {
                "wi_slice"
            } else {
                CAMPAIGN
            };
            record_owner_ask(&store, id, task);
        }
        let listed = store.list_pending_consult_owner_asks(CAMPAIGN).unwrap();
        for ask in &listed {
            let wake = store
                .inbox_core_item_by_source("ask_wake","key",&ask.request_id)
                .unwrap()
                .expect("every campaign producer files its initial wake");
            assert!(matches!(wake.target,prefrontal_core_store::inbox::InboxTarget::Head(_)));
            let residence=store.inbox_target_residence(&wake.target).unwrap().unwrap();
            assert_eq!(residence.address["session"],OWNER);
            assert_eq!(residence.harness,prefrontal_core_store::inbox::RUNNER_HEAD_ADAPTER);
            assert_eq!(wake.state,cortexkit_role_agent_inbox::read::ItemState::Pending);
            assert!(wake.attempt_id.is_none(),"filing does not pretend presentation");
        }
        let actual = listed
            .iter()
            .map(|ask| ask.request_id.as_str())
            .collect::<std::collections::BTreeSet<_>>();
        let expected = PRODUCERS
            .iter()
            .map(|(_, id)| *id)
            .collect::<std::collections::BTreeSet<_>>();
        assert_eq!(actual, expected);
    }
}
