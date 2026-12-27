use super::*;
use crate::live_upgrade::tests::{
    config_view, expect_failure, handler as test_handler, peer, reply,
};
use crate::PREFRONTAL_MODULE_ID;
use serde_json::{json, Value};
use std::path::PathBuf;
use std::time::Duration;
use subc_client_rs::config::{ConfigAvailability, ConfigState};
use subc_client_rs::{ModuleHandler, ModuleServeFuture};
use subc_protocol::scope::{ScopeEnded, ScopeRecordResult};
use subc_protocol::{ErrorBody, FrameType};
use subc_transport::read_frame;
use tokio::net::TcpStream;
use tokio::time::timeout;

const WINDOW: Duration = Duration::from_secs(10);
const MACHINE: &str = "0123456789abcdef0123456789abcdef";

struct Rig {
    handler: CoreHandler,
    root: PathBuf,
    ack: Value,
    owner: Arc<Owner>,
    old_wire: Option<TcpStream>,
    old_version: u8,
    old_serving: Option<ModuleServeFuture>,
}

impl Rig {
    async fn new(boot_project_bit: bool, boot_projects_enabled: bool) -> Self {
        Self::with_apply(boot_project_bit, boot_projects_enabled, true).await
    }

    async fn with_apply(
        boot_project_bit: bool,
        boot_projects_enabled: bool,
        boot_apply: bool,
    ) -> Self {
        let (handler, root) = crate::bind_identity_tests::initialized_handler_at();
        let mut capabilities = FIXED_CAPABILITIES.to_vec();
        if boot_project_bit {
            capabilities.push(PROJECT_SETTINGS);
        }
        let ack = json!({
            "subc_ops": if boot_apply { vec![SCOPE_SYNC_OP, SCOPE_APPLY_OP] } else { vec![SCOPE_SYNC_OP] },
            "subc_capabilities": capabilities,
            "machine_id": MACHINE,
            "storage": crate::dev_descriptor(PREFRONTAL_MODULE_ID, root.join("store.sqlite").to_string_lossy()),
            "resume_token": "keep-this-only-in-the-sdk",
        });
        // Drive the reconnect hooks directly without letting this fixture's
        // non-resuming wire end the lifecycle under test.
        let old = test_handler(root.join("unused-old.json"));
        let (old_wire, old_version, handle, old_serving) =
            peer(&old, &root.join("old.json"), ack.clone()).await;
        handler.record_startup_ack(old.inner.startup_ack.get().unwrap());
        let core = handler.state().unwrap();
        if boot_projects_enabled {
            core.manager
                .core_config_files()
                .enable_projects(handle.clone(), core.projects_consumer.clone());
        }
        let owner = Arc::new(Owner::new(
            core.store.clone(),
            handle.clone(),
            PREFRONTAL_MODULE_ID,
        ));
        handler.register_upgrade_scope_owner(&owner, &handle);
        Self {
            handler,
            root,
            ack,
            owner,
            old_wire: Some(old_wire),
            old_version,
            old_serving: Some(old_serving),
        }
    }

    fn lifecycle(&self) -> &Lifecycle {
        &self.handler.inner.live_upgrade
    }

    async fn replacement(
        &self,
        ack: Value,
    ) -> (
        TcpStream,
        ModuleHandle,
        ModuleHelloAckBody,
        ModuleServeFuture,
    ) {
        let replacement = test_handler(self.root.join("unused-new.json"));
        let (wire, _, handle, serving) =
            peer(&replacement, &self.root.join("replacement.json"), ack).await;
        (
            wire,
            handle,
            replacement.inner.startup_ack.get().unwrap().clone(),
            serving,
        )
    }

    fn notice(&self) {
        self.handler.on_upgrade_notice(Instant::now() + WINDOW);
        assert!(self.lifecycle().decision().is_none());
    }

    fn stage_hook(&self, scopes: Vec<ScopeRecord>) -> ResumeScopeSync {
        self.notice();
        let mut state = self.lifecycle().lock();
        assert!(self.lifecycle().cut(&mut state, 0));
        let frame = ResumeScopeSync {
            generation: self.owner.next_generation(1),
            scopes,
        };
        state.gap.as_mut().unwrap().phase = Phase::HookSent(frame.clone());
        frame
    }
}

#[tokio::test]
async fn replacement_dependants_start_once_after_both_facts_and_ignore_old_close() {
    use futures_util::FutureExt;

    let rig = Rig::new(false, false).await;
    let old_handle = rig.lifecycle().lock().handle.clone().unwrap();
    let core = rig.handler.state().unwrap();
    rig.handler
        .start_initial_sync(rig.owner.clone(), &old_handle);
    rig.handler.start_scope_dependents(&core, &old_handle);
    let (old_generation, old_jobs, old_closed) = rig.lifecycle().running_jobs().unwrap();
    assert_eq!(old_generation, 0);
    assert!(old_jobs > 0);

    let (_wire, handle, _, _serving) = rig.replacement(rig.ack.clone()).await;
    let frame = rig.stage_hook(vec![]);
    rig.lifecycle().drain_work(0).await;
    rig.lifecycle().lock().replacement = Some(crate::live_upgrade::reopen::Replacement::capture(
        1, &handle,
    ));
    old_closed.await;
    assert_eq!(
        rig.lifecycle().running_jobs().unwrap().1,
        0,
        "old jobs were joined before adoption"
    );
    rig.lifecycle().accept_hook(Some(Ok(applied(&frame))));
    assert_eq!(
        rig.lifecycle().running_jobs().unwrap().0,
        0,
        "acceptance alone must not start dependants"
    );

    rig.lifecycle()
        .apply_settings(config_view(), |_, _| Ok(Ok(())))
        .unwrap()
        .unwrap()
        .unwrap();
    let (generation, jobs, new_closed) = rig.lifecycle().running_jobs().unwrap();
    assert_eq!((generation, jobs), (1, old_jobs));
    rig.lifecycle().retire_work(0);
    assert!(
        new_closed.clone().now_or_never().is_none(),
        "the late old close must not retire replacement jobs"
    );
    rig.lifecycle()
        .apply_settings(config_view(), |_, _| Ok(Ok(())))
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(rig.lifecycle().running_jobs().unwrap().1, jobs);
}

#[tokio::test]
async fn replacement_ack_mismatches_leave_the_wire_flags_and_settings_untouched() {
    let mut failures = vec![
        Failure::StorageChanged,
        Failure::MachineChanged,
        Failure::StorageUnresolvable,
        Failure::MissingScopeSync,
        Failure::ScopeApplyChanged,
        Failure::CapabilityChanged(PROJECT_SETTINGS),
    ];
    failures.extend(
        FIXED_CAPABILITIES
            .iter()
            .map(|&cap| Failure::CapabilityChanged(cap)),
    );
    // Project-settings without the ACK bit was enabled by the describe fallback.
    failures.push(Failure::CapabilityChanged(PROJECT_SETTINGS));
    let describe_only_index = failures.len() - 1;
    for (index, expected) in failures.into_iter().enumerate() {
        let rig = Rig::new(index != describe_only_index, true).await;
        let mut ack = rig.ack.clone();
        match expected {
            Failure::StorageChanged => {
                ack["storage"] = json!(crate::dev_descriptor(PREFRONTAL_MODULE_ID, "other.sqlite"))
            }
            Failure::MachineChanged => {
                ack["machine_id"] = json!("0123456789abcdef0123456789abcdee")
            }
            Failure::StorageUnresolvable => ack["storage"] = json!({"invalid": "descriptor"}),
            Failure::CapabilityChanged(cap) => ack["subc_capabilities"]
                .as_array_mut()
                .unwrap()
                .retain(|value| value != cap),
            Failure::MissingScopeSync => ack["subc_ops"] = json!([SCOPE_APPLY_OP]),
            Failure::ScopeApplyChanged => ack["subc_ops"] = json!([SCOPE_SYNC_OP]),
            _ => unreachable!(),
        }
        let (mut wire, handle, replacement_ack, _serving) = rig.replacement(ack).await;
        let core = rig.handler.state().unwrap();
        let settings = core.manager.core_config_files();
        let mut project = config_view();
        project.project_id = Some("project".into());
        settings.publish(project.clone());
        let retained = settings.project_view("project").unwrap();
        rig.notice();
        assert!(
            timeout(WINDOW, rig.handler.check_resume(&handle))
                .await
                .expect("validation must not wait on a daemon RPC")
                .is_err(),
            "{expected:?}"
        );
        expect_failure(rig.lifecycle(), expected);
        rig.handler.on_hello_ack(&replacement_ack).await;
        rig.handler.on_reconnected(&handle, None).await;
        expect_failure(rig.lifecycle(), expected);
        assert!(rig.handler.inner.activity_supported.load(Ordering::Acquire));
        assert!(rig
            .handler
            .inner
            .scope_apply_supported
            .load(Ordering::Acquire));
        assert!(rig
            .handler
            .inner
            .startup_ack
            .get()
            .unwrap()
            .resume_token
            .is_none());
        assert!(rig.handler.config_apply(config_view()).await.is_err());
        assert!(rig.handler.config_apply(project).await.is_err());
        assert!(settings.user_view().is_none());
        assert!(Arc::ptr_eq(
            &retained,
            &settings.project_view("project").unwrap()
        ));
        assert!(
            timeout(Duration::from_millis(10), read_frame(&mut wire))
                .await
                .is_err(),
            "validation wrote a frame"
        );
    }
}

#[tokio::test]
async fn replacement_scope_apply_is_optional_but_may_not_be_added() {
    for replacement_apply in [false, true] {
        let rig = Rig::with_apply(false, false, false).await;
        let mut ack = rig.ack.clone();
        if replacement_apply {
            ack["subc_ops"] = json!([SCOPE_SYNC_OP, SCOPE_APPLY_OP]);
        }
        let (_wire, handle, _, _serving) = rig.replacement(ack).await;
        rig.notice();
        let result = rig.handler.check_resume(&handle).await;
        if replacement_apply {
            assert!(result.is_err());
            expect_failure(rig.lifecycle(), Failure::ScopeApplyChanged);
        } else {
            result.unwrap();
            assert!(rig.lifecycle().decision().is_none());
        }
    }
}

fn applied(frame: &ResumeScopeSync) -> AcceptedSync {
    AcceptedSync {
        generation: frame.generation,
        results: frame
            .scopes
            .iter()
            .map(|scope| ScopeRecordResult {
                scope_ref: scope.scope_ref.clone(),
                scope_epoch: scope.scope_epoch,
                outcome: ScopeRecordOutcome::Created,
                code: None,
                message: None,
                version: Some(1),
                parent_state: None,
            })
            .collect(),
        ended: vec![],
    }
}

#[tokio::test]
async fn any_first_sync_failure_keeps_the_pre_hook_image_and_never_makes_ready() {
    for row in 0..9 {
        let rig = Rig::new(false, false).await;
        let frame = rig.stage_hook(vec![ScopeRecord::new("saved", 7, ScopeKind::Head)]);
        let mut accepted = applied(&frame);
        let (outcome, expected) = match row {
            0 => (None, Failure::NoHookReply),
            1 => (
                Some(Err(ScopeCallError::NotSupported { op: SCOPE_SYNC_OP })),
                Failure::HookCallFailed,
            ),
            2 | 3 | 4 => (
                Some(Err(ScopeCallError::Refused {
                    code: match row {
                        2 => subc_protocol::error_codes::SCOPE_SYNC_NOT_AUTHORITY,
                        3 => subc_protocol::error_codes::SCOPE_SYNC_STALE,
                        _ => "unknown",
                    }
                    .into(),
                    message: "a refused hook request".into(),
                    detail: None,
                })),
                Failure::HookCallFailed,
            ),
            5 => {
                accepted.results[0].outcome = ScopeRecordOutcome::Refused;
                (Some(Ok(accepted)), Failure::HookNotAccepted)
            }
            6 => {
                accepted.generation += 1;
                (Some(Ok(accepted)), Failure::HookNotAccepted)
            }
            7 => {
                accepted.results[0].scope_epoch += 1;
                (Some(Ok(accepted)), Failure::HookNotAccepted)
            }
            8 => {
                accepted.results.clear();
                (Some(Ok(accepted)), Failure::HookNotAccepted)
            }
            _ => unreachable!(),
        };
        assert!(rig.handler.config_apply(config_view()).await.is_ok());
        assert!(
            rig.lifecycle()
                .lock()
                .gap
                .as_ref()
                .unwrap()
                .user_settings_applied
        );
        rig.lifecycle().accept_hook(outcome);
        expect_failure(rig.lifecycle(), expected);
        assert!(rig.owner.synced_view().borrow().scopes.is_empty());
        assert!(rig.owner.resume_scope_records().is_none());
        assert!(rig.lifecycle().lock().gap.is_some());
    }
}

#[tokio::test]
async fn hook_times_out_or_rejects_an_ended_scope_even_with_an_applied_result() {
    for ended in [false, true] {
        let rig = Rig::new(false, false).await;
        let frame = rig.stage_hook(vec![ScopeRecord::new("saved", 7, ScopeKind::Head)]);
        let mut accepted = applied(&frame);
        let outcome = if ended {
            accepted.ended.push(ScopeEnded {
                scope_ref: "saved".into(),
                scope_epoch: 6,
            });
            Ok(accepted)
        } else {
            Err(ScopeCallError::Timeout)
        };
        rig.lifecycle().accept_hook(Some(outcome));
        expect_failure(
            rig.lifecycle(),
            if ended {
                Failure::HookNotAccepted
            } else {
                Failure::HookCallFailed
            },
        );
        assert!(rig.owner.synced_view().borrow().scopes.is_empty());
    }
}

fn invalid_user_settings() -> subc_protocol::config::ConfigView {
    let mut view = config_view();
    view.effective = json!({"plans": {"apply_at_next_view": 42}});
    view
}

#[tokio::test]
async fn only_the_first_validated_user_application_counts_in_either_order() {
    for settings_first in [true, false] {
        let rig = Rig::new(false, false).await;
        let handlers = &rig.handler;
        let core = handlers.state().unwrap();
        let settings = core.manager.core_config_files();
        handlers.config_apply(config_view()).await.unwrap();
        let initial = settings.user_view().unwrap();
        rig.notice();
        let mut old = config_view();
        old.effective = json!({"plans": {"apply_at_next_view": false}});
        handlers.config_apply(old.clone()).await.unwrap();
        assert!(Arc::ptr_eq(&initial, &settings.user_view().unwrap()));
        let frame = {
            let mut state = rig.lifecycle().lock();
            assert!(rig.lifecycle().cut(&mut state, 0));
            assert!(!state.gap.as_ref().unwrap().user_settings_applied);
            // Exercise the accepted-empty image as well as an image with a scope.
            let scopes = if settings_first {
                vec![]
            } else {
                vec![ScopeRecord::new("accepted", 3, ScopeKind::Head)]
            };
            let frame = ResumeScopeSync {
                generation: rig.owner.next_generation(1),
                scopes,
            };
            state.gap.as_mut().unwrap().phase = Phase::HookSent(frame.clone());
            frame
        };
        let retained = if settings_first {
            handlers.config_apply(config_view()).await.unwrap();
            assert!(Arc::ptr_eq(&initial, &settings.user_view().unwrap()));
            assert!(
                rig.lifecycle()
                    .lock()
                    .gap
                    .as_ref()
                    .unwrap()
                    .user_settings_applied
            );
            // A genuinely changed delivery still applies while the hook's
            // reply is outstanding. It cannot satisfy the missing sync fact.
            handlers.config_apply(old.clone()).await.unwrap();
            let changed = settings.user_view().unwrap();
            assert_eq!(changed.effective, old.effective);
            assert!(rig.lifecycle().lock().gap.is_some());
            rig.lifecycle().accept_hook(Some(Ok(applied(&frame))));
            changed
        } else {
            rig.lifecycle().accept_hook(Some(Ok(applied(&frame))));
            assert!(
                !rig.lifecycle()
                    .lock()
                    .gap
                    .as_ref()
                    .unwrap()
                    .user_settings_applied
            );
            let mut project = config_view();
            project.project_id = Some("not-enabled".into());
            assert!(handlers.config_apply(project).await.is_err());
            assert!(rig.lifecycle().decision().is_none());
            assert!(rig.lifecycle().lock().gap.is_some());
            handlers.config_apply(config_view()).await.unwrap();
            initial
        };
        assert!(rig.lifecycle().lock().gap.is_none());
        assert!(rig.lifecycle().decision().is_none());
        assert!(
            Arc::ptr_eq(&retained, &settings.user_view().unwrap()),
            "unchanged delivery or hook acceptance reran manager effects"
        );
        assert_eq!(rig.owner.resume_scope_records().unwrap(), frame.scopes);
        assert!(handlers
            .config_apply(invalid_user_settings())
            .await
            .is_err());
        assert!(rig.lifecycle().decision().is_none());
        handlers
            .on_config_state(refusal(0, ConfigAvailability::LastView(config_view())))
            .await;
        assert!(rig.lifecycle().decision().is_none());
    }
}

fn refusal(row: usize, view: ConfigAvailability) -> ConfigState {
    match row {
        0 => ConfigState::ConfigGated {
            view,
            refusal: ErrorBody::new("config_gated", "gated"),
        },
        1 => ConfigState::NotDeliveryTarget {
            view,
            refusal: ErrorBody::new("not_delivery_target", "not a target"),
        },
        2 => ConfigState::AnchorPending {
            view,
            refusal: ErrorBody::new("anchor_pending", "pending"),
        },
        _ => unreachable!(),
    }
}

#[tokio::test]
async fn settings_apply_error_and_identified_user_refusals_are_terminal_only_in_the_gap() {
    for already_applied in [false, true] {
        let rig = Rig::new(false, false).await;
        rig.stage_hook(vec![]);
        if already_applied {
            rig.handler.config_apply(config_view()).await.unwrap();
        }
        assert!(rig
            .handler
            .config_apply(invalid_user_settings())
            .await
            .is_err());
        expect_failure(rig.lifecycle(), Failure::SettingsApplyFailed);
        assert_eq!(
            rig.handler
                .state()
                .unwrap()
                .manager
                .core_config_files()
                .user_view()
                .is_some(),
            already_applied
        );
    }

    for (row, code) in ["config_gated", "not_delivery_target", "anchor_pending"]
        .into_iter()
        .enumerate()
    {
        let rig = Rig::new(false, false).await;
        let frame = rig.stage_hook(vec![]);
        let mut project = config_view();
        project.project_id = Some("project".into());
        rig.handler
            .on_project_config_state(
                "project".into(),
                refusal(row, ConfigAvailability::LastView(project)),
            )
            .await;
        rig.handler
            .on_project_config_state(
                "project".into(),
                refusal(row, ConfigAvailability::NoApprovedConfig),
            )
            .await;
        assert!(
            rig.lifecycle().decision().is_none(),
            "project status must not trigger restart, with or without a retained view"
        );
        rig.lifecycle().accept_hook(Some(Ok(applied(&frame))));
        assert!(
            rig.lifecycle().lock().gap.is_some(),
            "status alone must not satisfy readiness"
        );
        rig.handler
            .on_config_state(refusal(row, ConfigAvailability::NoApprovedConfig))
            .await;
        expect_failure(rig.lifecycle(), Failure::SettingsRefused(code));
    }
}

#[tokio::test]
async fn a_project_refusal_without_user_settings_does_not_extend_the_deadline() {
    let rig = Rig::new(false, false).await;
    tokio::time::pause();
    let frame = rig.stage_hook(vec![]);
    rig.lifecycle().accept_hook(Some(Ok(applied(&frame))));
    rig.handler
        .on_project_config_state(
            "project".into(),
            refusal(0, ConfigAvailability::NoApprovedConfig),
        )
        .await;
    assert!(rig.lifecycle().decision().is_none());
    let recovery = LockRecovery::default();
    let exit = rig.lifecycle().wait_for_exit(&recovery);
    tokio::pin!(exit);
    assert!(futures_util::poll!(&mut exit).is_pending());
    tokio::time::advance(WINDOW).await;
    assert_eq!(exit.await, Decision::Failure(Failure::Deadline));
}

#[tokio::test]
async fn old_close_and_hook_fallback_cut_once_and_do_not_retire_admitted_work_early() {
    use prefrontal_core_module::scope_owner::SyncOutcome;

    for close_first in [true, false] {
        let mut rig = Rig::new(false, false).await;
        let serving = tokio::spawn(rig.old_serving.take().unwrap());
        let mut old_wire = rig.old_wire.take().unwrap();
        let owner = rig.owner.clone();
        let initial_generation = timeout(WINDOW, async {
            let (outcome, generation) = tokio::join!(owner.sync_once(crate::now_ms() as i64), async {
                loop {
                    let request = read_frame(&mut old_wire).await.unwrap().unwrap();
                    let body: Value = serde_json::from_slice(&request.body).unwrap();
                    match body["op"].as_str() {
                        Some("config.declare") => reply(&mut old_wire, rig.old_version, request.header.corr, FrameType::Error, json!({"code":"unsupported_op", "message":"settings driven by the test"})).await,
                        Some("scope.sync") => {
                            rig.notice();
                            assert!(matches!(rig.lifecycle().lock().gap.as_ref().unwrap().phase, Phase::Announced));
                            assert!(!rig.lifecycle().cut(&mut rig.lifecycle().lock(), 1), "a replacement close must not cut the preceding wire");
                            // The SDK has already admitted this sync. Its old-wire
                            // reply may still contribute to the hook image.
                            let generation = body["generation"].as_u64().unwrap();
                            reply(&mut old_wire, rig.old_version, request.header.corr, FrameType::Response, json!({"op":"scope.sync", "generation":generation, "results":[], "ended":[]})).await;
                            break generation;
                        }
                        other => panic!("unexpected old wire operation: {other:?}"),
                    }
                }
            });
            assert!(matches!(outcome, SyncOutcome::Sent { .. }), "an admitted sync was retired by the notice rather than the cut: {outcome:?}");
            generation
        }).await.unwrap();
        assert_eq!(rig.owner.resume_scope_records(), Some(vec![]));
        let (mut new_wire, replacement, _, _replacement_serving) =
            rig.replacement(rig.ack.clone()).await;
        let mut old_wire = Some(old_wire);
        if close_first {
            drop(old_wire.take());
            timeout(WINDOW, async {
                while !matches!(
                    rig.lifecycle().lock().gap.as_ref().unwrap().phase,
                    Phase::Cut
                ) {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("the generation-bound closed watcher did not cut");
        }
        rig.handler.check_resume(&replacement).await.unwrap();
        let frame = timeout(WINDOW, rig.handler.resume_scope_sync(&replacement))
            .await
            .unwrap()
            .expect("both cut orders allow one first frame");
        assert!(frame.scopes.is_empty());
        assert!(frame.generation > initial_generation);
        let floor = rig
            .handler
            .state()
            .unwrap()
            .store
            .scope_generation_floor(PREFRONTAL_MODULE_ID)
            .unwrap()
            .unwrap();
        assert!(floor >= frame.generation);
        drop(old_wire.take());
        timeout(WINDOW, serving).await.unwrap().unwrap().unwrap();
        assert!(
            !rig.lifecycle().cut(&mut rig.lifecycle().lock(), 0),
            "the old wire cut a second time"
        );
        assert!(matches!(
            rig.lifecycle().lock().gap.as_ref().unwrap().phase,
            Phase::HookSent(_)
        ));
        assert!(
            timeout(Duration::from_millis(10), read_frame(&mut new_wire))
                .await
                .is_err(),
            "the hook must only return its first frame, not make an RPC"
        );
        rig.lifecycle().accept_hook(Some(Ok(applied(&frame))));
        assert!(matches!(
            rig.lifecycle().lock().gap.as_ref().unwrap().phase,
            Phase::ScopeAccepted
        ));
    }
}

#[test]
fn local_end_filter_keeps_the_accepted_workdir_and_epoch_and_does_not_derive_new_refs() {
    use prefrontal_core_module::scope_owner::tests::Fixture;
    use prefrontal_core_store::run_scope::{NewOwnedRunScope, RunScopeOwner};
    use subc_protocol::scope::{ScopeAttributes, ScopeParent};

    let fixture = Fixture::new("hook-filter");
    let store = fixture.store();
    fixture.add_head("accepted", "broca", "one");
    fixture.add_head("ended", "broca", "two");
    fixture.add_head("not-yet-published", "broca", "three");
    store.reconcile_session_scopes(100, 100).unwrap();
    let head = store.session_scope_for_agent("accepted").unwrap().unwrap();
    let ended = store.session_scope_for_agent("ended").unwrap().unwrap();
    let db = rusqlite::Connection::open(fixture.path()).unwrap();
    db.execute(
        "UPDATE session_scope SET scope_epoch=scope_epoch+1 WHERE scope_ref=?1",
        [&head.scope_ref],
    )
    .unwrap();
    db.execute(
        "UPDATE session_scope SET removed_at=100 WHERE scope_ref=?1",
        [&ended.scope_ref],
    )
    .unwrap();

    let mut accepted = ScopeRecord::new(head.scope_ref.clone(), head.scope_epoch, ScopeKind::Head);
    accepted.workdir = Some("/published-workdir".into());
    let run = store
        .insert_owned_run_scope(&NewOwnedRunScope {
            run_id: "ended-run".into(),
            outer_call_key: None,
            owner: RunScopeOwner::Head("accepted".into()),
            invoking_ref: head.scope_ref.clone(),
            invoking_epoch: head.scope_epoch,
            expires_at_ms: 500,
            catalog_json: "[]".into(),
        })
        .unwrap();
    store.start_run_scope("ended-run").unwrap();
    store.end_run_scope("ended-run").unwrap();
    let run = ScopeRecord::new(
        run.row.scope_ref,
        run.row.scope_epoch.try_into().unwrap(),
        ScopeKind::Ephemeral,
    );
    let flow_read = ScopeRecord::new("flow-read/kept", 9, ScopeKind::Ephemeral)
        .with_parent(Some(ScopeParent::new(
            subc_protocol::Principal::Reserved {
                module_id: PREFRONTAL_MODULE_ID.into(),
            },
            head.scope_ref.clone(),
            head.scope_epoch,
        )))
        .with_expires_at_ms(Some(900))
        .with_attributes(ScopeAttributes::new().with_flow_id(Some("flow".into())));
    let coordinator = PublicationCoordinator::default();
    coordinator
        .flow_reads
        .lock()
        .unwrap()
        .insert(flow_read.scope_ref.clone(), flow_read.clone());
    let mut image = vec![
        accepted.clone(),
        ScopeRecord::new(ended.scope_ref, ended.scope_epoch, ScopeKind::Head),
        run,
        flow_read.clone(),
    ];
    filter_locally_ended(store, &coordinator, PREFRONTAL_MODULE_ID, &mut image, 100).unwrap();
    assert_eq!(image, [accepted, flow_read]);
    assert!(
        !store
            .owned_run_scope("ended-run")
            .unwrap()
            .unwrap()
            .end_settled,
        "only hook acceptance settles omitted ends"
    );
}
