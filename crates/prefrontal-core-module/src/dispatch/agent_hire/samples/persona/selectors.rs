use super::*;
use prefrontal_base::agent_hire::persona::{self, Resolved, Selection};

const NAME: &str = "local:persona-desk-notes";

fn compose(prompt: &str) -> Value {
    json!({"compose": {
        "name":"desk-notes", "title":"Desk Notes", "summary":"Keep project notes.",
        "extends":"swe-head", "prompt":prompt
    }})
}

async fn hire(
    f: &Fixture,
    samples: &mut Samples,
    key: &'static str,
    selector: Value,
    expected: Option<&str>,
) -> Value {
    let mut params = hire_cases::params(key, hire_cases::hiree());
    params["persona"] = selector;
    if let Some(expected) = expected {
        params["persona_digest"] = json!(expected);
    }
    hire_cases::capture(
        f,
        samples,
        key,
        &hire_cases::route("ck-desktop", true, false),
        params,
        RunnerReply::Accept,
    )
    .await
}

fn pinned(f: &Fixture, reply: &Value) -> String {
    assert_eq!(reply["state"], "started", "{reply}");
    let id = reply["agent_id"].as_str().unwrap();
    f.store().agent_local_persona(id).unwrap().unwrap().digest
}

pub(super) async fn collect_vectors() -> Samples {
    let f = Fixture::new();
    let proposer = hire_cases::capture(
        &f,
        &mut Samples::new(),
        "notes-proposer",
        &hire_cases::route("ck-desktop", true, false),
        hire_cases::params("notes-proposer", json!({"project_id":PROJECT})),
        RunnerReply::Accept,
    )
    .await;
    assert_eq!(proposer["state"], "started");
    let proposer = proposer["agent_id"].as_str().unwrap();
    let mut samples = Samples::new();
    let by_name = json!({"package":NAME});
    let missing = hire(
        &f,
        &mut samples,
        "private-name-missing",
        by_name.clone(),
        None,
    )
    .await;
    assert_eq!(missing["code"], "private_persona_missing");
    assert_eq!(missing["package"], NAME);

    let first = hire(
        &f,
        &mut Samples::new(),
        "compose-notes-v1",
        compose("Keep notes."),
        None,
    )
    .await;
    let d1 = pinned(&f, &first);
    let first_by_name = hire(
        &f,
        &mut Samples::new(),
        "notes-by-name-v1",
        by_name.clone(),
        None,
    )
    .await;
    assert_eq!(pinned(&f, &first_by_name), d1);
    let second = hire(
        &f,
        &mut Samples::new(),
        "compose-notes-v2",
        compose("Keep more notes."),
        None,
    )
    .await;
    let d2 = pinned(&f, &second);
    assert_ne!(d1, d2);
    assert_eq!(f.store().private_persona(&d2).unwrap().unwrap().version, 2);
    assert_eq!(
        pinned(&f, &first),
        d1,
        "compose must not repoint the earlier hire"
    );
    let latest = hire(
        &f,
        &mut samples,
        "private-name-latest",
        by_name.clone(),
        None,
    )
    .await;
    assert_eq!(pinned(&f, &latest), d2);
    let stale = hire(
        &f,
        &mut samples,
        "private-name-changed",
        by_name.clone(),
        Some(&d1),
    )
    .await;
    assert_eq!(stale["code"], "hire_persona_changed");
    let explicit = hire(
        &f,
        &mut samples,
        "private-earlier-digest",
        json!({"package":NAME,"version":d1}),
        Some(&d1),
    )
    .await;
    assert_eq!(pinned(&f, &explicit), d1);
    let wrong = hire(
        &f,
        &mut samples,
        "private-digest-wrong-name",
        json!({"package":"local:persona-other", "version":d1}),
        None,
    )
    .await;
    assert_eq!(wrong["code"], "private_persona_missing");
    assert_eq!(wrong["digest"], d1);

    let session = f
        .store()
        .runner_head_binding(proposer)
        .unwrap()
        .unwrap()
        .native_session;
    let mut args = hire_cases::params("notes-card", hire_cases::hiree());
    args.as_object_mut().unwrap().remove("request_key");
    args["persona"] = by_name.clone();
    args["action"] = json!("propose");
    args["reason"] = json!(WHY);
    let route = RouteContext {
        session,
        classified_project_id: Some(PROJECT.into()),
        route_origin_path: f.root.join("project"),
        provisional: false,
        ..hire_cases::route("opencode2", false, false)
    };
    let proposal = crate::runner_head_tool_runtime::hire_tool::execute(
        &f.handler.state().unwrap(),
        &route,
        &args,
        AT,
    )
    .await
    .unwrap()
    .structured
    .unwrap();
    let ask = proposal["requestID"].as_str().unwrap();

    let other: Selection = serde_json::from_value(compose("Disjoint workspace notes.")).unwrap();
    let Resolved::Local { version: other, .. } =
        persona::resolve(f.store(), &other, None, &f.manager().installed_packages()).unwrap()
    else {
        panic!("expected a compiled private persona");
    };
    f.store()
        .seed_disjoint_migrated_persona_for_test(&other)
        .unwrap();
    let mut tips = vec![d2, other.digest];
    tips.sort();

    f.store()
        .persist_answer_by(ask, "Approve", AT + 1, Some("person"))
        .unwrap();
    let approval = ApprovedHire::from_recorded_approval(f.store(), ask)
        .unwrap()
        .unwrap();
    let checks = f.checks("notes-approve");
    let approved = run_approved(f.store(), f.relay.as_ref(), &checks, &approval, |_| async {
        panic!("an ambiguous choice must stop before starting a runner");
    })
    .await;
    let approved = serde_json::to_value(approved).unwrap();
    assert_eq!(approved["code"], "hire_local_persona_ambiguous");
    assert_eq!(approved["digests"], json!(tips));

    let ambiguous = hire(&f, &mut samples, "private-name-ambiguous", by_name, None).await;
    assert_eq!(ambiguous["code"], "hire_local_persona_ambiguous");
    assert_eq!(ambiguous["digests"], json!(tips));
    let conflict = hire(
        &f,
        &mut samples,
        "compose-name-ambiguous",
        compose("Another notes revision."),
        None,
    )
    .await;
    assert_eq!(conflict["code"], "hire_local_persona_ambiguous");
    assert_eq!(conflict["digests"], json!(tips));
    let reused = hire(
        &f,
        &mut Samples::new(),
        "compose-reuse-digest",
        compose("Keep notes."),
        None,
    )
    .await;
    assert_eq!(pinned(&f, &reused), d1);

    let mut authored = compose("Another notes option.");
    authored["compose"]["options"] = json!([{"id":"reply","title":"Reply","default":"short","values":[
        {"id":"short","title":"Short","message_tool":"say"}, {"id":"long","title":"Long","message_tool":"notify"}
    ]}]);
    let refused = hire(&f, &mut samples, "compose-message-tool", authored, None).await;
    assert_eq!(refused["code"], "persona_message_tool_option");
    samples
}
