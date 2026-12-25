use super::pin_test_support::gather_source;
use super::role_pin_map::{publish_spec_campaign_role_pins, CampaignPinResume};
use prefrontal_base::persona::ops::{
    campaign_role_material, capture_campaign_role_material, dispatch_with_project_and_facts,
};
use prefrontal_base::persona::role::embedded_base::TestRoleRevisions;
use prefrontal_base::persona::test_support::{role_request, Env};
use prefrontal_base::persona::wire::{AuthenticatedActor, OP_MATERIAL};
use prefrontal_base::persona::{self, role};
use prefrontal_core::{campaign::CampaignStore, manager::store::ManagerTaskStore};
use serde_json::{json, Value};

fn dispatch(e: &Env, op: &str, request: Value, actor: &str) -> Value {
    dispatch_with_project_and_facts(
        op,
        request,
        Some(AuthenticatedActor {
            session_id: actor.into(),
            person: actor == "operator",
        }),
        &e.store,
        Some(&e.project),
        Some(&persona::ToolCatalog::default()),
        None,
        Some(&CampaignPinResume),
    )
}

fn campaign(e: &Env, id: &str, caller: &str) {
    rusqlite::Connection::open(e.root.join("store.db"))
        .unwrap()
        .execute(
            "INSERT INTO consult (consult_id, consult_kind, consult_role, caller_kind, caller_session, caller_directory, prompt_json, resolved_scope_json, roster_json, selection_mode, available_models_json, exclude_route_keys_json, subscription_keys_json, phase, phase_epoch, round, created_at, updated_at, caller_origin_dir, caller_project_id, caller_project_id_provisional, caller_project_id_provisional_since, effective_config_json)
             VALUES (?1, 'verdict', 'standalone', 'primary', ?2, '/project', '{}', '{}', '[]', 'roster', '[]', '[]', '[]', 'classify', 0, -1, 1, 1, '/project', 'fixture-project', 0, NULL, '{}')",
            rusqlite::params![id, caller],
        )
        .unwrap();
}

fn assert_taskless_unregistered(e: &Env, session: &str) {
    assert!(e.store.get_task_by_session(session).unwrap().is_none());
    assert_eq!(
        persona::authz::classify_subject(
            &AuthenticatedActor {
                session_id: session.into(),
                person: false,
            },
            &e.store,
        )
        .unwrap(),
        persona::authz::PersonaSubject::HarnessRuntime {
            hosted_agent_id: None
        }
    );
}

#[test]
fn external_taskless_unregistered_caller_cannot_first_pin_campaign_role() {
    let e = Env::new("external-first-pin");
    campaign(&e, "external-first", "unknown-session");
    assert_taskless_unregistered(&e, "unknown-session");
    let refused = dispatch(
        &e,
        OP_MATERIAL,
        role_request("spec.gather", "campaign:external-first"),
        "unknown-session",
    );
    assert_eq!(
        refused["error"]["code"],
        persona::wire::codes::PERSONA_ROLE_PIN_FORBIDDEN
    );
    assert!(refused["error"]["message"]
        .as_str()
        .unwrap()
        .contains("unregistered caller without a task"));
    assert!(refused.get("bytes_utf8").is_none());
    assert!(e
        .store
        .get_campaign_role_pin("external-first", "spec.gather")
        .unwrap()
        .is_none());
}

#[test]
fn external_taskless_unregistered_caller_cannot_resume_or_claim_internal_authority() {
    let e = Env::new("external-resume");
    campaign(&e, "external-resume", "unknown-session");
    assert_taskless_unregistered(&e, "unknown-session");
    let actor = AuthenticatedActor {
        session_id: "unknown-session".into(),
        person: false,
    };
    let mut request = role_request("spec.gather", "campaign:external-resume");
    campaign_role_material(
        &actor,
        &request,
        &e.store,
        &e.project,
        &persona::ToolCatalog::default(),
        "external-resume",
        None,
        Some(&CampaignPinResume),
    )
    .unwrap();
    let original = e
        .store
        .get_campaign_role_pin("external-resume", "spec.gather")
        .unwrap()
        .unwrap();
    let refused = dispatch(&e, OP_MATERIAL, request.clone(), "unknown-session");
    assert_eq!(
        refused["error"]["code"],
        persona::wire::codes::PERSONA_ROLE_PIN_FORBIDDEN
    );
    assert!(refused.get("bytes_utf8").is_none());
    request["campaign_pin_authority"] = json!("InternalCapture");
    request["capture"] = json!({"campaign_id": "external-resume"});
    let forged = dispatch(&e, OP_MATERIAL, request, "unknown-session");
    assert_eq!(
        forged["error"]["code"],
        persona::wire::codes::INVALID_REQUEST
    );
    assert!(forged.get("bytes_utf8").is_none());
    assert_eq!(
        e.store
            .get_campaign_role_pin("external-resume", "spec.gather")
            .unwrap()
            .unwrap(),
        original
    );
}

#[test]
fn core_internal_campaign_capture_still_pins_for_taskless_unregistered_actor() {
    let e = Env::new("internal-capture");
    let revisions = TestRoleRevisions::default();
    revisions.set("spec.gather", &gather_source("INTERNAL", "any", "any"));
    assert_taskless_unregistered(&e, "core-capture-session");
    let captured = capture_campaign_role_material(
        &AuthenticatedActor {
            session_id: "core-capture-session".into(),
            person: false,
        },
        &role_request("spec.gather", "campaign:internal-capture"),
        &e.store,
        &e.project,
        &persona::ToolCatalog::default(),
        "internal-capture",
    )
    .unwrap();
    assert!(e
        .store
        .get_campaign_role_pin("internal-capture", "spec.gather")
        .unwrap()
        .is_none());
    publish_spec_campaign_role_pins(&e.store, &[captured]).unwrap();
    assert!(e
        .store
        .get_campaign_role_pin("internal-capture", "spec.gather")
        .unwrap()
        .unwrap()
        .bytes_utf8
        .starts_with("INTERNAL"));
}

#[test]
fn core_internal_campaign_authority_cannot_pin_a_different_campaign() {
    let e = Env::new("internal-scope");
    let error = campaign_role_material(
        &AuthenticatedActor {
            session_id: "core-session".into(),
            person: false,
        },
        &role_request("spec.gather", "campaign:foreign-campaign"),
        &e.store,
        &e.project,
        &persona::ToolCatalog::default(),
        "own-campaign",
        None,
        Some(&CampaignPinResume),
    )
    .unwrap_err();
    assert_eq!(error.code, persona::wire::codes::PERSONA_ROLE_PIN_FORBIDDEN);
    assert!(e
        .store
        .get_campaign_role_pin("foreign-campaign", "spec.gather")
        .unwrap()
        .is_none());
}

#[test]
fn registered_campaign_caller_keeps_first_pin_and_resume_admission_checks() {
    let e = Env::new("external-lineage");
    e.agent("owner", "fixture-project");
    let revisions = TestRoleRevisions::default();
    revisions.set(
        "spec.gather",
        &gather_source("ORIGINAL", "gpt-5", "opencode"),
    );
    campaign(&e, "owned-campaign", "owner-session");
    let request = role_request("spec.gather", "campaign:owned-campaign");
    let first = dispatch(&e, OP_MATERIAL, request.clone(), "owner-session");
    assert!(
        first["bytes_utf8"]
            .as_str()
            .unwrap()
            .starts_with("ORIGINAL"),
        "{first}"
    );
    assert!(role::get_served_dispatch_material("campaign:owned-campaign", "spec.gather").is_none());
    let original = e
        .store
        .get_campaign_role_pin("owned-campaign", "spec.gather")
        .unwrap()
        .unwrap();
    let mut conflicting = original.clone();
    conflicting.bytes_utf8 = "REPLACEMENT".into();
    e.store.persist_campaign_role_pin(&conflicting).unwrap();
    revisions.set("spec.gather", &gather_source("REPLACEMENT", "any", "any"));
    let mut incompatible = request.clone();
    incompatible["context"]["model"] = json!({"provider":"anthropic","id":"claude-sonnet-4-5","family":"claude-non-opus","variant":"default"});
    let refused = dispatch(&e, OP_MATERIAL, incompatible, "owner-session");
    assert_eq!(
        refused["error"]["code"],
        persona::wire::codes::PERSONA_ROLE_PIN_INACTIVE
    );
    assert!(refused.get("bytes_utf8").is_none());
    let replay = dispatch(&e, OP_MATERIAL, request.clone(), "owner-session");
    assert_eq!(replay["bytes_utf8"], first["bytes_utf8"]);
    assert!(role::get_served_dispatch_material("campaign:owned-campaign", "spec.gather").is_none());
    assert_eq!(
        e.store
            .get_campaign_role_pin("owned-campaign", "spec.gather")
            .unwrap()
            .unwrap(),
        original
    );
    let foreign = dispatch(&e, OP_MATERIAL, request, "operator");
    assert_eq!(
        foreign["error"]["code"],
        persona::wire::codes::PERSONA_ROLE_PIN_FORBIDDEN
    );
}

#[test]
fn task_dispatch_descendant_can_resume_campaign_role_with_proven_lineage() {
    use prefrontal_core::manager::task_record::RecordTaskInput;
    let e = Env::new("task-lineage");
    let request = role_request("spec.gather", "campaign:dispatched-campaign");
    let first = campaign_role_material(
        &AuthenticatedActor {
            session_id: "core-session".into(),
            person: false,
        },
        &request,
        &e.store,
        &e.project,
        &persona::ToolCatalog::default(),
        "dispatched-campaign",
        None,
        Some(&CampaignPinResume),
    )
    .unwrap();
    for (task, session, parent) in [
        ("dispatch-task", "dispatch-session", "core-session"),
        ("child-task", "child-session", "dispatch-session"),
        ("unrelated-task", "unrelated-session", "core-session"),
    ] {
        let row = e
            .store
            .record_task(
                &RecordTaskInput {
                    background_task_id: task.into(),
                    parent_session_id: Some(parent.into()),
                    status_snapshot: "running".into(),
                    task_state: Some("running".into()),
                    ..Default::default()
                },
                1,
            )
            .unwrap();
        e.store
            .set_task_session(task, session, row.row_version, 2)
            .unwrap();
    }
    e.sql("INSERT INTO work_dispatch_intent(intent_id,item_id,campaign_id,bg_task_id,launch_payload_json,launch_payload_hash,state,created_at) VALUES ('pin-dispatch','pin-item','dispatched-campaign','dispatch-task','{}','hash','launched',1)");
    for session in ["dispatch-session", "child-session"] {
        let replay = dispatch(&e, OP_MATERIAL, request.clone(), session);
        assert_eq!(replay["bytes_utf8"], first["bytes_utf8"], "{replay}");
    }
    let foreign = dispatch(&e, OP_MATERIAL, request, "unrelated-session");
    assert_eq!(
        foreign["error"]["code"],
        persona::wire::codes::PERSONA_ROLE_PIN_FORBIDDEN
    );
}
