use crate::carrier_ops::check;
use crate::carrier_ops::check_runner_head_plan;
use crate::carrier_ops::is_session_authority_operation;
use crate::carrier_ops::is_session_state_operation;
use crate::carrier_ops::is_worker_launch_operation;
use crate::carrier_ops::NOT_PERMITTED;
use serde_json::json;
use serde_json::Value;
use subc_protocol::scope::ScopeStamp;
use subc_protocol::scope::{ScopeAttributes, ScopeKind};
use subc_protocol::Principal;

fn reserved(module: &str) -> Principal {
    Principal::Reserved {
        module_id: module.into(),
    }
}

fn stamp() -> ScopeStamp {
    ScopeStamp::new(
        reserved(prefrontal_core::MODULE_ID),
        "0123456789abcdef0123456789abcdef",
        1,
        ScopeKind::Head,
    )
    .with_attributes(
        ScopeAttributes::new()
            .with_agent_id(Some("agent_head".into()))
            .with_delegates(true),
    )
    .with_owner_authorized(true)
}

#[test]
fn a_runner_head_admits_its_runner_for_the_plan_fetch_and_the_plans_core_tools_only() {
    let composition = json!({"providers": [
        {"provider": "aft", "tools": [{"name": "bash"}]},
        {"provider": crate::fetch_plan::plan::CORE_PROVIDER, "tools": [{"name": "work"}, {"name": "board"}]},
    ]});
    let runner = reserved("thalamus-harness");
    for operation in ["role.describe", "tool.catalog", "work", "board"] {
        check_runner_head_plan(Some(&runner), "thalamus-harness", &composition, operation)
            .unwrap_or_else(|error| panic!("{operation}: {}", error.message));
    }
    // A tool another provider serves, and a core op the plan doesn't list.
    for operation in ["bash", "manager.launch", "agent.dispose"] {
        let error =
            check_runner_head_plan(Some(&runner), "thalamus-harness", &composition, operation)
                .unwrap_err();
        assert_eq!(error.code, NOT_PERMITTED, "{operation}");
    }
    // Any module but the bound runner, even for the plan's own tools.
    for other in [reserved("broca"), reserved("basal"), Principal::Direct] {
        assert!(
            check_runner_head_plan(Some(&other), "thalamus-harness", &composition, "work").is_err()
        );
    }
    assert!(check_runner_head_plan(None, "thalamus-harness", &composition, "work").is_err());
}

fn assert_row(principal: &Principal, operation: &str, text: bool, admitted: bool) {
    let params = if text {
        json!({"system_text": {"preset": "head", "params": {"agent_id": "agent_head"}}})
    } else {
        json!({})
    };
    let outcome = check(
        Some(principal),
        Some(&stamp()),
        &[reserved("broca"), reserved("thalamus")],
        operation,
        &params,
    );
    assert_eq!(
        outcome.is_ok(),
        admitted,
        "{principal:?} → {operation} (text={text}): {outcome:?}"
    );
    if let Err(error) = outcome {
        assert_eq!(error.code, NOT_PERMITTED);
        assert!(error.message.contains(operation));
    }
}

#[test]
fn scoped_worker_helpers_are_admitted_for_broca_only() {
    for operation in ["sidekick", "knowhow"] {
        assert_row(&reserved("broca"), operation, false, true);
        for carrier in [
            Principal::Direct,
            reserved("aft"),
            reserved("subc-mcp"),
            reserved("thalamus"),
        ] {
            assert_row(&carrier, operation, false, false);
        }
    }
}

#[test]
fn thalamus_opencode_worker_gets_exactly_the_broca_worker_helper_ops() {
    let worker = ScopeStamp::new(
        reserved(prefrontal_core::MODULE_ID),
        "0123456789abcdef0123456789abcdef",
        1,
        ScopeKind::Worker,
    );
    for operation in [
        "role.describe",
        "tool.catalog",
        "ask",
        "sidekick",
        "knowhow",
        "edit",
        "bash",
        "record_evidence",
        "emit_section",
        "git_history",
        "changed_text",
        "research",
        "read_json",
        "provider.browser_call",
        "browser_use",
        "provider.computer_call",
        "computer_use",
        "web_search",
        "work.status",
        "manager.launch",
        "agent.create",
    ] {
        let broca = check(
            Some(&reserved("broca")),
            Some(&worker),
            &[],
            operation,
            &json!({}),
        );
        let thalamus = check(
            Some(&reserved("thalamus-harness")),
            Some(&worker),
            &[],
            operation,
            &json!({}),
        );
        assert_eq!(
            thalamus.is_ok(),
            broca.is_ok(),
            "{operation}: {thalamus:?} vs {broca:?}"
        );
    }
    for operation in ["sidekick", "knowhow", "edit", "bash"] {
        assert!(check(
            Some(&reserved("thalamus-harness")),
            Some(&worker),
            &[],
            operation,
            &json!({})
        )
        .is_ok());
        assert!(check(
            Some(&reserved("thalamus-harness")),
            None,
            &[],
            "bash",
            &json!({})
        )
        .is_err());
        assert_row(&reserved("thalamus-harness"), operation, false, false);
    }
}

#[test]
fn core_carries_a_heads_sidekick_call_only_under_a_head_scope() {
    assert_row(
        &reserved(prefrontal_core::MODULE_ID),
        "sidekick",
        false,
        true,
    );
    let worker = ScopeStamp::new(
        reserved(prefrontal_core::MODULE_ID),
        "0123456789abcdef0123456789abcdef",
        1,
        ScopeKind::Worker,
    );
    assert!(check(
        Some(&reserved(prefrontal_core::MODULE_ID)),
        Some(&worker),
        &[],
        "sidekick",
        &json!({}),
    )
    .is_err());
    assert_row(
        &reserved(prefrontal_core::MODULE_ID),
        "knowhow",
        false,
        false,
    );
}

#[test]
fn worker_launches_are_session_authority_for_heads_and_their_workers() {
    // A worker running under a registered head keeps the nested launches it
    // had: its scope names that head, so the gate admits it like a head.
    let mut worker = stamp();
    worker.kind = ScopeKind::Worker;
    let operation = "manager.launch";
    assert!(is_worker_launch_operation(operation));
    assert!(is_session_authority_operation(operation));
    for scope in [stamp(), worker.clone()] {
        let result = check(
            Some(&Principal::Direct),
            Some(&scope),
            &[Principal::Direct],
            operation,
            &json!({}),
        );
        assert!(result.is_ok(), "{operation} {:?}: {result:?}", scope.kind);
    }
    // Reading an earlier launch's receipt starts no worker.
    assert!(!is_worker_launch_operation("manager.adopt_operator_launch"));
    // The retired council launch op no longer starts workers.
    assert!(!is_worker_launch_operation("council.launch_members"));
}

#[test]
fn ask_reads_are_session_authority_for_heads_and_workers() {
    for operation in ["ask.get", "ask.list_pending_for_user"] {
        assert!(is_session_authority_operation(operation));
        let mut worker = stamp();
        worker.kind = ScopeKind::Worker;
        let renderers = [Principal::Direct, reserved("broca")];
        for carrier in [
            Principal::Direct,
            reserved("broca"),
            reserved(prefrontal_core::MODULE_ID),
        ] {
            assert!(check(
                Some(&carrier),
                Some(&stamp()),
                &renderers,
                operation,
                &json!({})
            )
            .is_ok());
            assert!(check(
                Some(&carrier),
                Some(&worker),
                &renderers,
                operation,
                &json!({})
            )
            .is_ok());
        }
    }
}

#[test]
fn scoped_host_management_operations_reach_their_data_authorization_gates() {
    // OpenCode and Pi route these management calls under the head's scope.
    // Keep the expected operation names separate from the grant predicates.
    for operation in [
        "agent.create",
        "agent.update_tag",
        "agent.set_labels",
        "agent.set_avatar",
        "agent.set_github_identity",
        "agent.adopt_cutover",
        "agent.flip_residence",
        "ask.record",
        "ask.append_context",
        "ask.update_user_ask",
        "ask.resolve_user_ask",
        "ask.persist_answer",
        "ask.list_pending_for_user",
        "board.register_primary",
        "board.render",
        "board.question_leak",
        "rooms.create",
        "rooms.invite",
        "rooms.rsvp",
        "rooms.enter",
        "rooms.join",
        "rooms.leave",
        "rooms.post",
        "rooms.signal",
        "rooms.poll_open",
        "rooms.poll_vote",
        "rooms.poll_close",
        "rooms.grant_stage",
        "rooms.release_stage",
        "rooms.agenda_advance",
        "rooms.adjourn",
        "rooms.ack",
        "rooms.read",
        "rooms.list",
        "rooms.board",
        "rooms.tool",
        "rooms.wait_step",
        "manager.launch",
    ] {
        let result = check(
            Some(&Principal::Direct),
            Some(&stamp()),
            &[Principal::Direct],
            operation,
            &json!({}),
        );
        assert!(result.is_ok(), "{operation}: {result:?}");
    }
    for operation in [
        "agent.rename",
        "agent.dispose",
        "agent.merge",
        "agent.import",
        "board.read",
        "board.waits_on_me",
        "session.model_changed",
        "ask",
        "sidekick",
        "knowhow",
        "bash",
    ] {
        assert_eq!(
            check(
                Some(&Principal::Direct),
                Some(&stamp()),
                &[],
                operation,
                &json!({})
            )
            .unwrap_err()
            .code,
            NOT_PERMITTED,
            "{operation}"
        );
    }
}

// Independent expected values, with one test per row so a widened grant
// names exactly the carrier/operation pair that regressed.
macro_rules! rows {
    ($module:ident, $principal:expr, $text:literal, $verify:literal, $worker_ops:literal) => {
        mod $module {
            use crate::runtime_tests::others::carrier_ops::assert_row;
            macro_rules! row {
                ($name:ident, $op:literal, $is_text:literal, $allowed:literal) => {
                    #[test]
                    fn $name() {
                        assert_row(&$principal, $op, $is_text, $allowed);
                    }
                };
            }
            row!(verify_approval, "verify_approval", false, $verify);
            row!(ask_tool, "ask", false, $worker_ops);
            row!(edit_tool, "edit", false, $worker_ops);
            row!(bash_tool, "bash", false, $worker_ops);
            row!(record_evidence_tool, "record_evidence", false, $worker_ops);
            row!(emit_section_tool, "emit_section", false, $worker_ops);
            row!(git_history_tool, "git_history", false, $worker_ops);
            row!(changed_text_tool, "changed_text", false, $worker_ops);
            row!(research_tool, "research", false, $worker_ops);
            row!(read_json_tool, "read_json", false, $worker_ops);
            row!(provider_browser_call, "provider.browser_call", false, false);
            row!(
                provider_computer_call,
                "provider.computer_call",
                false,
                false
            );
            row!(
                provider_web_search_call,
                "provider.web_search_call",
                false,
                false
            );
            row!(browser_use, "browser_use", false, false);
            row!(computer_use, "computer_use", false, false);
            row!(web_search, "web_search", false, false);
            row!(code_search, "code_search", false, false);
            row!(tool_catalog_system_text, "tool.catalog", true, $text);
            row!(session_model_changed, "session.model_changed", false, $text);
            row!(board_state, "board.state", false, $text);
            row!(board_versions, "board.versions", false, $text);
            row!(rooms_list, "rooms.list", false, $text);
            row!(work_deps_refused, "work.deps", false, false);
            row!(
                ask_list_head_authority,
                "ask.list_pending_for_user",
                false,
                $text
            );
            row!(unknown_op_refused, "unknown.op", false, false);
        }
    };
}

rows!(
    aft,
    crate::runtime_tests::others::carrier_ops::reserved("aft"),
    false,
    true,
    false
);
rows!(
    plexus,
    crate::runtime_tests::others::carrier_ops::reserved("plexus"),
    false,
    false,
    false
);
rows!(
    broca,
    crate::runtime_tests::others::carrier_ops::reserved("broca"),
    true,
    false,
    true
);
rows!(
    subc_mcp,
    crate::runtime_tests::others::carrier_ops::reserved("subc-mcp"),
    false,
    false,
    false
);
rows!(
    direct,
    subc_protocol::Principal::Direct,
    false,
    false,
    false
);
rows!(
    thalamus,
    crate::runtime_tests::others::carrier_ops::reserved("thalamus"),
    true,
    false,
    false
);
rows!(
    owner,
    crate::runtime_tests::others::carrier_ops::reserved(prefrontal_core::MODULE_ID),
    true,
    false,
    false
);
rows!(
    other_carrier,
    crate::runtime_tests::others::carrier_ops::reserved("other-provider"),
    false,
    false,
    false
);

#[test]
fn discovery_is_only_for_tool_carriers_and_cannot_smuggle_text() {
    for module in [
        "broca",
        "subc-mcp",
        "aft",
        "plexus",
        "thalamus",
        "other-provider",
    ] {
        let tool_carrier = matches!(module, "broca" | "subc-mcp");
        assert_row(&reserved(module), "role.describe", false, tool_carrier);
        assert_row(&reserved(module), "tool.catalog", false, tool_carrier);
    }
    assert_row(&Principal::Direct, "role.describe", false, true);
    assert_row(&Principal::Direct, "tool.catalog", false, true);
}

#[test]
fn core_lists_its_own_tools_under_the_scopes_it_carries() {
    // Head tool discovery and codemode program catalogs ask core's own
    // provider under the head's or the program's scope.
    let core = reserved(prefrontal_core::MODULE_ID);
    for kind in [ScopeKind::Head, ScopeKind::Ephemeral, ScopeKind::Worker] {
        let mut scope = stamp();
        scope.kind = kind;
        assert!(
            check(Some(&core), Some(&scope), &[], "tool.catalog", &json!({})).is_ok(),
            "{kind:?}"
        );
        // The grant is the tool listing only, not other operations.
        for operation in ["role.describe", "work"] {
            assert!(
                check(Some(&core), Some(&scope), &[], operation, &json!({})).is_err(),
                "{kind:?} {operation}"
            );
        }
    }
    let composition = json!({"providers": []});
    check_runner_head_plan(
        Some(&core),
        "thalamus-harness",
        &composition,
        "tool.catalog",
    )
    .expect("core lists its own tools under a runner head's scope");
    assert!(check_runner_head_plan(Some(&core), "thalamus-harness", &composition, "work").is_err());
}

#[test]
fn rendering_is_per_scope_not_just_a_module_name() {
    for operation in ["tool.catalog", "session.model_changed"] {
        let params = json!({"system_text": {"preset": "head"}});
        assert_eq!(
            check(
                Some(&reserved("broca")),
                Some(&stamp()),
                &[],
                operation,
                &params
            )
            .unwrap_err()
            .code,
            NOT_PERMITTED
        );
    }
}

#[test]
fn scoped_missing_principal_cannot_claim_a_carrier_in_params() {
    let params = json!({"principal": "reserved:broca", "carrier": "reserved:broca"});
    assert_eq!(
        check(None, Some(&stamp()), &[], "provider.browser_call", &params)
            .unwrap_err()
            .code,
        NOT_PERMITTED
    );
}

#[test]
fn unscoped_plugin_board_work_and_asks_are_admitted() {
    for op in ["board.state", "work.deps", "ask.list_pending_for_user"] {
        assert!(check(
            Some(&Principal::Direct),
            None,
            &[],
            op,
            &json!({"callerSession": "ses_plugin"})
        )
        .is_ok());
    }
}

#[test]
fn core_bash_requires_reserved_broca_even_without_a_scope() {
    let spoofed =
        json!({"principal": "reserved:broca", "carrier": "reserved:broca", "harness": "broca"});
    for principal in [
        None,
        Some(Principal::Direct),
        Some(Principal::Unverified),
        Some(reserved("aft")),
        Some(reserved(prefrontal_core::MODULE_ID)),
        Some(reserved("subc-mcp")),
    ] {
        assert_eq!(
            check(principal.as_ref(), None, &[], "bash", &spoofed)
                .unwrap_err()
                .code,
            NOT_PERMITTED
        );
    }
    check(Some(&reserved("broca")), None, &[], "bash", &spoofed).unwrap();
}

#[test]
fn basal_management_grants_do_not_become_general_carrier_grants() {
    for operation in [
        "sink.digest",
        "sink.status",
        "sink.board",
        "sink.room.post",
        "sink.wait_resolve",
        "board.read",
        "board.waits_on_me",
        "work.unsettled",
        "agent.facts",
    ] {
        assert_row(&reserved("basal"), operation, false, true);
        for carrier in [
            reserved("broca"),
            reserved("aft"),
            reserved("plexus"),
            reserved("subc-mcp"),
            Principal::Direct,
        ] {
            assert_row(&carrier, operation, false, false);
        }
    }
    assert_row(&reserved("basal"), "flow.unreviewed", false, false);
    assert_row(&reserved("basal"), "sink.unreviewed", false, false);
    assert!(!is_session_state_operation("board.read"));
    assert!(!is_session_state_operation("board.waits_on_me"));
    assert!(is_session_state_operation("board.state"));
}

const SEAT_PLAN_ONLY: [&str; 2] = ["record_claim", "record_finding"];

#[test]
fn every_served_tool_has_scoped_carrier_policy() {
    use crate::forwarding_provider::{answer_catalog, ServedTools, PRESET_HEAD, PRESET_READER};
    use cortexkit_role_tool_provider::catalog::CatalogAnswer;
    use std::collections::BTreeSet;

    // Deliberately empty today: every served tool has a carrier. A future
    // intentional refusal must name the exact tool and explain why here;
    // unclassified additions must never silently become unusable scoped.
    const REFUSED_BY_DESIGN: &[(&str, &str)] = &[];

    let cerebellum: Value = serde_json::from_str(include_str!(
        "../../../../../test-vectors/core-forwarding-catalog-v1/cerebellum-catalog-entry.json"
    ))
    .unwrap();
    let served = ServedTools::from_catalog_modules(&[cerebellum]);
    let mut names: BTreeSet<String> = crate::manager_runtime::tool_provider::tool_provider_tools()
        .into_iter()
        .map(|tool| tool.name)
        .collect();
    // The preset-less default is what heads discover; it serves `review`.
    for request in [
        json!({"preset": PRESET_HEAD}),
        json!({"preset": PRESET_READER}),
        json!({}),
    ] {
        let answer: CatalogAnswer =
            serde_json::from_value(answer_catalog(&request, &served).unwrap()).unwrap();
        names.extend(answer.tools.into_iter().map(|tool| tool.name));
    }
    assert!(
        !names.is_empty(),
        "the production tool catalog must be exercised"
    );
    for outside_general_catalogs in ["browser_use", "computer_use", "code_search", "web_search"] {
        assert!(
            !names.contains(outside_general_catalogs),
            "core still advertises {outside_general_catalogs} in a general preset"
        );
    }
    for required in ["ask", "git_history"].into_iter().chain(SEAT_PLAN_ONLY) {
        assert!(
            names.contains(required),
            "the production catalog fixture omitted {required}"
        );
    }
    let principals = [
        reserved(prefrontal_core::MODULE_ID),
        reserved("broca"),
        reserved("subc-mcp"),
        Principal::Direct,
        reserved("aft"),
        reserved("plexus"),
        reserved("basal"),
        reserved("thalamus"),
        reserved("thalamus-harness"),
    ];
    let head_stamp = stamp();
    let mut worker_stamp = head_stamp.clone();
    worker_stamp.kind = ScopeKind::Worker;
    let mut run_stamp = stamp();
    run_stamp.kind = ScopeKind::Ephemeral;
    for name in &names {
        let admitted = principals.iter().any(|principal| {
            [&head_stamp, &worker_stamp, &run_stamp]
                .into_iter()
                .any(|stamp| check(Some(principal), Some(stamp), &[], name, &json!({})).is_ok())
        });
        // For review members with a repository session, the saved tool plan
        // authorizes recording; the general carrier table must deny it.
        if SEAT_PLAN_ONLY.contains(&name.as_str()) {
            assert!(!admitted, "{name} must not bypass the seat's plan");
            continue;
        }
        let refusal = REFUSED_BY_DESIGN
            .iter()
            .find(|(refused, _)| *refused == name);
        assert!(
            admitted || refusal.is_some(),
            "served tool {name:?} has no scoped carrier grant or explicit refused-by-design entry"
        );
        if let Some((_, reason)) = refusal {
            assert!(!reason.trim().is_empty(), "{name} needs a refusal reason");
            assert!(!admitted, "{name} is both admitted and refused-by-design");
        }
    }
    for (name, _) in REFUSED_BY_DESIGN {
        assert!(
            names.contains(*name),
            "stale refused-by-design entry {name}"
        );
    }
}

#[test]
fn scoped_seat_recording_requires_the_frozen_plan_and_runner() {
    use crate::carrier_ops::check_session_plan;

    for offered in SEAT_PLAN_ONLY {
        let plan = json!({"providers": [{
            "provider": prefrontal_core::MODULE_ID,
            "tools": [{"name": offered}]
        }]});
        for (carrier, is_runner) in [
            (Some(reserved("broca")), true),
            (Some(reserved("thalamus-harness")), true),
            (Some(reserved(prefrontal_core::MODULE_ID)), false),
            (Some(Principal::Direct), false),
            (None, false),
        ] {
            for name in SEAT_PLAN_ONLY {
                let result = check_session_plan(carrier.as_ref(), &plan, name);
                assert_eq!(
                    result.is_ok(),
                    is_runner && name == offered,
                    "{carrier:?} calling {name} with {offered} in the plan: {result:?}"
                );
                if let Err(error) = result {
                    assert_eq!(error.code, NOT_PERMITTED);
                }
            }
        }
    }
}

#[test]
fn inbox_provider_calls_require_the_heads_own_scope_not_a_worker_scope() {
    let head = stamp();
    let mut worker = head.clone();
    worker.kind = ScopeKind::Worker;
    for name in crate::inbox::tools::TOOL_NAMES {
        check(
            Some(&reserved(prefrontal_core::MODULE_ID)),
            Some(&head),
            &[],
            name,
            &json!({}),
        )
        .unwrap();
        assert!(
            check(
                Some(&reserved(prefrontal_core::MODULE_ID)),
                Some(&worker),
                &[],
                name,
                &json!({})
            )
            .is_err(),
            "{name}"
        );
    }
}

#[test]
fn basal_head_tools_require_a_program_scope() {
    let mut run = stamp();
    run.kind = subc_protocol::scope::ScopeKind::Ephemeral;
    for name in crate::codemode_head::TOOLS
        .iter()
        .copied()
        .chain(crate::codemode_head::SHARED_TOOLS.iter().copied())
    {
        assert!(
            check(Some(&reserved("basal")), Some(&run), &[], name, &json!({})).is_ok(),
            "{name}"
        );
        assert!(
            check(
                Some(&reserved("basal")),
                Some(&stamp()),
                &[],
                name,
                &json!({})
            )
            .is_err(),
            "{name}"
        );
        assert!(
            check(Some(&Principal::Direct), Some(&run), &[], name, &json!({})).is_err(),
            "{name}"
        );
    }
    assert!(check(Some(&reserved("basal")), Some(&run), &[], "say", &json!({})).is_err());
}
