use super::*;
use crate::{
    bind_identity_tests::initialized_handler_at, desktop_operator_vectors::exchange, RouteSurface,
};
use prefrontal_core_store::inbox::{DndLayerKey, MoveHoldOwner};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
};
use subc_client_rs::{test_support::ModuleHarness, RouteBindRequest, RouteHandle};
use subc_protocol::{scope::ScopeKind, scope::ScopeStamp, BindIdentity, RouteTarget};

fn reserved(module_id: &str) -> Principal {
    Principal::Reserved {
        module_id: module_id.into(),
    }
}

fn move_hold_key(agent: &str) -> DndLayerKey {
    DndLayerKey::MoveHold(agent.to_owned())
}

fn claims(store: &AlfonsoCoreStore, agent: &str) -> Vec<MoveHoldOwner> {
    store
        .inbox_dnd_layers_for(agent)
        .unwrap()
        .into_iter()
        .flat_map(|layer| layer.held_by)
        .map(|claim| claim.claim)
        .collect()
}

fn params(session: &str, written_at_ms: i64) -> Value {
    json!({"runner":"broca","harness":"broca","session":session,"written_at_ms":written_at_ms})
}

async fn bind_caller(
    module: &mut ModuleHarness,
    channel: u16,
    principal: Option<Principal>,
    session: &str,
    scoped: bool,
) -> RouteHandle {
    let mut request = RouteBindRequest::new(
        RouteHandle::detached(channel, 1),
        RouteTarget::ManagementSurface {
            module_id: prefrontal_core::MODULE_ID.into(),
        },
        BindIdentity::new("occipital", session),
    );
    if let Some(principal) = principal {
        request = request.with_principal(principal);
    }
    if scoped {
        request = request.with_scope(ScopeStamp::new(
            reserved("occipital"),
            "0123456789abcdef0123456789abcdef".to_owned(),
            1,
            ScopeKind::Worker,
        ));
    }
    module.bind_route(request).await
}

fn route_context(
    carrier: Option<Principal>,
    session: &str,
    scope: Option<ScopeStamp>,
) -> RouteContext {
    RouteContext {
        held_reply_v1: false,
        daemon_stamped_desktop: false,
        tool_result_v1: false,
        call_keepalive_v1: false,
        call_yield_v1: false,
        route_origin_path: "/work".into(),
        classified_project_id: None,
        provisional: false,
        provisional_since: None,
        generation: None,
        active_identity_aware: false,
        harness: "occipital".into(),
        session: session.into(),
        surface: RouteSurface::Management,
        fed_operator: false,
        principal: None,
        carrier,
        scope,
    }
}

fn outcome_code(outcome: &HandlerOutcome) -> &str {
    match outcome {
        HandlerOutcome::Error { code, .. } | HandlerOutcome::ErrorWithDetail { code, .. } => code,
        other => panic!("expected an error outcome, got {}", outcome_code(other)),
    }
}

#[tokio::test]
async fn agent_person_wrote_wakes_only_sleep_and_leaves_other_claims() {
    let (handler, _root) = initialized_handler_at();
    let state = handler.state().unwrap();
    let store = &state.store;
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let occ = bind_caller(&mut module, 1300, Some(reserved("occipital")), "", false).await;
    let label = json!({"principal":"reserved:occipital","surface":"management"});

    let now = crate::now_ms() as i64;
    store
        .register_inbox_test_head("agent_pw_sleep_and_restart", "broca", "ses_pw_both")
        .unwrap();
    store
        .inbox_dnd_set_for(
            &move_hold_key("agent_pw_sleep_and_restart"),
            None,
            now - 10_000,
            MoveHoldOwner::Person,
        )
        .unwrap()
        .unwrap();
    store
        .inbox_dnd_set_for(
            &move_hold_key("agent_pw_sleep_and_restart"),
            Some(now + 60_000),
            now - 2_000,
            MoveHoldOwner::Restart,
        )
        .unwrap()
        .unwrap();

    let wake = exchange(
        &mut module,
        occ,
        &label,
        METHOD,
        params("ses_pw_both", now - 5_000),
    )
    .await;
    assert_eq!(wake["frame"], "response", "{wake}");
    assert_eq!(wake["reply"]["result"], json!({"woke":true,"held":true}));
    assert_eq!(
        claims(store, "agent_pw_sleep_and_restart"),
        [MoveHoldOwner::Restart],
        "the restart claim must survive ending the person's Sleep"
    );

    let repeat = exchange(
        &mut module,
        occ,
        &label,
        METHOD,
        params("ses_pw_both", now - 5_000),
    )
    .await;
    assert_eq!(repeat["reply"]["result"], json!({"woke":false,"held":true}));

    // A future `written_at_ms` counts as now: a Sleep set just before now ends.
    store
        .register_inbox_test_head("agent_pw_future", "broca", "ses_pw_future")
        .unwrap();
    store
        .inbox_dnd_set_for(
            &move_hold_key("agent_pw_future"),
            None,
            now - 1_000,
            MoveHoldOwner::Person,
        )
        .unwrap()
        .unwrap();
    let future = exchange(
        &mut module,
        occ,
        &label,
        METHOD,
        params("ses_pw_future", now + 600_000),
    )
    .await;
    assert_eq!(future["reply"]["result"], json!({"woke":true,"held":false}));

    module.shutdown().await;
}

#[tokio::test]
async fn agent_person_wrote_refuses_other_routes_and_bad_params_without_touching_sleep() {
    let (handler, _root) = initialized_handler_at();
    let state = handler.state().unwrap();
    let store = &state.store;
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;

    let now = crate::now_ms() as i64;
    store
        .register_inbox_test_head("agent_pw_guard", "broca", "ses_pw_guard")
        .unwrap();
    store
        .inbox_dnd_set_for(
            &move_hold_key("agent_pw_guard"),
            None,
            now - 10_000,
            MoveHoldOwner::Person,
        )
        .unwrap()
        .unwrap();

    let would_wake = params("ses_pw_guard", now);
    for (channel, principal, session, scoped) in [
        (1301, Some(reserved("occipital")), "bind-session", false),
        (1302, Some(reserved("occipital")), "", true),
        (1303, Some(reserved("other-module")), "", false),
        (1304, None, "", false),
    ] {
        let handle = bind_caller(&mut module, channel, principal, session, scoped).await;
        let answer = exchange(&mut module, handle, &json!({}), METHOD, would_wake.clone()).await;
        assert_eq!(answer["frame"], "error", "{answer}");
        assert_eq!(answer["reply"]["code"], "occipital_required", "{answer}");
    }
    assert_eq!(claims(store, "agent_pw_guard"), [MoveHoldOwner::Person]);

    // In-process route shapes that aren't a plain `reserved:occipital` bind.
    let scoped_stamp = ScopeStamp::new(
        reserved("occipital"),
        "0123456789abcdef0123456789abcdef".to_owned(),
        1,
        ScopeKind::Worker,
    );
    for route in [
        None,
        Some(route_context(Some(reserved("occipital")), "session", None)),
        Some(route_context(
            Some(reserved("occipital")),
            "",
            Some(scoped_stamp),
        )),
        Some(route_context(Some(Principal::Direct), "", None)),
        Some(route_context(None, "", None)),
    ] {
        let outcome = serve(&state, route.as_ref(), would_wake.clone()).await;
        assert_eq!(outcome_code(&outcome), "occipital_required");
    }
    // A module that merely shares the name as text is not `reserved:occipital`.
    let unverified = route_context(None, "", None);
    assert_eq!(
        run(
            store,
            Some(&unverified),
            would_wake.clone(),
            crate::now_ms() as i64
        )
        .unwrap_err()
        .code,
        "occipital_required"
    );
    assert_eq!(claims(store, "agent_pw_guard"), [MoveHoldOwner::Person]);

    let occ = bind_caller(&mut module, 1305, Some(reserved("occipital")), "", false).await;
    for bad in [
        json!({}),
        json!({"runner":"broca","harness":"broca","session":"ses_pw_guard"}),
        json!({"runner":"broca","harness":"broca","session":"ses_pw_guard","written_at_ms":1,"extra":true}),
        json!({"runner":"broca","harness":"broca","session":"ses_pw_guard","written_at_ms":"now"}),
    ] {
        let answer = exchange(&mut module, occ, &json!({}), METHOD, bad).await;
        assert_eq!(answer["frame"], "error", "{answer}");
        assert_eq!(answer["reply"]["code"], "invalid_params", "{answer}");
    }
    assert_eq!(claims(store, "agent_pw_guard"), [MoveHoldOwner::Person]);

    module.shutdown().await;
}

#[tokio::test]
async fn agent_person_wrote_store_failure_is_an_error_not_a_negative_reply() {
    let (handler, _root) = initialized_handler_at();
    let state = handler.state().unwrap();
    state
        .store
        .with_board_write_for_test(|c| c.execute_batch("DROP TABLE inbox_move_hold_claim"))
        .unwrap();
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let occ = bind_caller(&mut module, 1306, Some(reserved("occipital")), "", false).await;
    let answer = exchange(
        &mut module,
        occ,
        &json!({"principal":"reserved:occipital","surface":"management"}),
        METHOD,
        params("ses_pw_any", 1_000),
    )
    .await;
    assert_eq!(answer["frame"], "error", "{answer}");
    assert_eq!(answer["reply"]["code"], "store_unavailable", "{answer}");
    assert!(answer["reply"]["message"]
        .as_str()
        .is_some_and(|message| message.contains("TODO(ALF)")));
    module.shutdown().await;
}

fn vectors_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/person-wrote-v1")
}

fn assert_samples(samples: BTreeMap<&'static str, Value>) {
    let dir = vectors_dir();
    let update = std::env::var_os("UPDATE_PERSON_WROTE_VECTORS").is_some();
    if update {
        std::fs::create_dir_all(&dir).unwrap();
    }
    let mut sums = String::new();
    for (name, value) in samples {
        let formatted = format!("{}\n", serde_json::to_string_pretty(&value).unwrap());
        if update {
            std::fs::write(dir.join(name), &formatted).unwrap();
        } else {
            assert_eq!(
                std::fs::read_to_string(dir.join(name)).unwrap(),
                formatted,
                "{name}"
            );
        }
        use std::fmt::Write;
        writeln!(
            &mut sums,
            "{:x}  {name}",
            Sha256::digest(formatted.as_bytes())
        )
        .unwrap();
    }
    if update {
        std::fs::write(dir.join("SHA256SUMS"), sums).unwrap();
    } else {
        assert_eq!(
            std::fs::read_to_string(dir.join("SHA256SUMS")).unwrap(),
            sums
        );
    }
}

#[tokio::test]
async fn agent_person_wrote_samples_match_serving_handler() {
    let (handler, _root) = initialized_handler_at();
    let state = handler.state().unwrap();
    let store = &state.store;
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let occ = bind_caller(&mut module, 1310, Some(reserved("occipital")), "", false).await;
    let occ_label = json!({"principal":"reserved:occipital","surface":"management"});

    // Fixed past timestamps and indefinite deadlines keep the recorded request
    // params and store answers independent of the machine's wall clock.
    const BASE: i64 = 1_700_000_000_000;
    let sleep = |agent: &str, session: &str, set_at: i64| {
        store
            .register_inbox_test_head(agent, "broca", session)
            .unwrap();
        store
            .inbox_dnd_set_for(&move_hold_key(agent), None, set_at, MoveHoldOwner::Person)
            .unwrap()
            .unwrap();
    };

    let mut samples = BTreeMap::new();

    sleep("agent_example_woke", "ses_example_woke", BASE);
    let woke = exchange(
        &mut module,
        occ,
        &occ_label,
        METHOD,
        params("ses_example_woke", BASE + 1_000),
    )
    .await;
    assert_eq!(woke["frame"], "response", "{woke}");
    assert_eq!(woke["reply"]["result"], json!({"woke":true,"held":false}));
    assert!(claims(store, "agent_example_woke").is_empty());
    samples.insert("woke.json", woke);

    sleep("agent_example_later", "ses_example_later", BASE + 5_000);
    let later = exchange(
        &mut module,
        occ,
        &occ_label,
        METHOD,
        params("ses_example_later", BASE),
    )
    .await;
    assert_eq!(later["reply"]["result"], json!({"woke":false,"held":false}));
    assert_eq!(
        claims(store, "agent_example_later"),
        [MoveHoldOwner::Person]
    );
    samples.insert("sleep-began-later.json", later);

    store
        .register_inbox_test_head(
            "agent_example_not_asleep",
            "broca",
            "ses_example_not_asleep",
        )
        .unwrap();
    store
        .inbox_dnd_set_for(
            &DndLayerKey::UserAgent("agent_example_not_asleep".into()),
            None,
            BASE,
            MoveHoldOwner::Person,
        )
        .unwrap()
        .unwrap();
    let not_asleep = exchange(
        &mut module,
        occ,
        &occ_label,
        METHOD,
        params("ses_example_not_asleep", BASE + 1_000),
    )
    .await;
    assert_eq!(
        not_asleep["reply"]["result"],
        json!({"woke":false,"held":false})
    );
    // Ordinary Do not disturb is untouched.
    assert!(claims(store, "agent_example_not_asleep").is_empty());
    let dnd_layers = store
        .inbox_dnd_layers_for("agent_example_not_asleep")
        .unwrap();
    assert_eq!(dnd_layers.len(), 1);
    assert_eq!(
        dnd_layers[0].key,
        DndLayerKey::UserAgent("agent_example_not_asleep".into())
    );
    assert_eq!(dnd_layers[0].until_ms, None);
    samples.insert("not-asleep.json", not_asleep);

    store
        .register_inbox_test_head("agent_example_move", "broca", "ses_example_move")
        .unwrap();
    store
        .inbox_dnd_set_for(
            &move_hold_key("agent_example_move"),
            None,
            BASE,
            MoveHoldOwner::Move,
        )
        .unwrap()
        .unwrap();
    let by_move = exchange(
        &mut module,
        occ,
        &occ_label,
        METHOD,
        params("ses_example_move", BASE + 1_000),
    )
    .await;
    assert_eq!(
        by_move["reply"]["result"],
        json!({"woke":false,"held":true})
    );
    assert_eq!(claims(store, "agent_example_move"), [MoveHoldOwner::Move]);
    samples.insert("held-by-a-move.json", by_move);

    store
        .with_board_write_for_test(|c| {
            c.execute(
                "INSERT INTO quick_session_names(id,session) VALUES('qs_example','ses_example_quick')",
                [],
            )?;
            c.execute(
                "INSERT INTO quick_sessions (
                    id,session,project_id,folder,persona,persona_version,persona_incarnation,
                    persona_revision_json,persona_templates_json,title,model_provider,model_id,model_variant,
                    model_service_tier,runner,harness,scope,created_at_ms,open_request_key,opened,scope_live
                ) VALUES (
                    'qs_example','ses_example_quick','proj_example','/folder','persona','1','inc','{}','{}','title',
                    'example','model',NULL,NULL,'broca','broca','scope-quick-example',1,'open-quick-example',1,1
                )",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    let quick = exchange(
        &mut module,
        occ,
        &occ_label,
        METHOD,
        params("ses_example_quick", BASE + 1_000),
    )
    .await;
    assert_eq!(quick["reply"]["result"], json!({"woke":false,"held":false}));
    samples.insert("quick-session.json", quick);

    let unknown = exchange(
        &mut module,
        occ,
        &occ_label,
        METHOD,
        params("ses_example_unknown", BASE + 1_000),
    )
    .await;
    assert_eq!(
        unknown["reply"]["result"],
        json!({"woke":false,"held":false})
    );
    samples.insert("unknown-chat.json", unknown);

    sleep(
        "agent_example_other_sender",
        "ses_example_other_sender",
        BASE,
    );
    let other = bind_caller(&mut module, 1311, Some(reserved("other-module")), "", false).await;
    let refused = exchange(
        &mut module,
        other,
        &json!({"principal":"reserved:other-module","surface":"management"}),
        METHOD,
        params("ses_example_other_sender", BASE + 1_000),
    )
    .await;
    assert_eq!(refused["frame"], "error", "{refused}");
    assert_eq!(refused["reply"]["code"], "occipital_required", "{refused}");
    assert_eq!(
        claims(store, "agent_example_other_sender"),
        [MoveHoldOwner::Person]
    );
    samples.insert("other-sender.json", refused);

    module.shutdown().await;
    assert_samples(samples);
}
