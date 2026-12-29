use super::*;
use prefrontal_core::ask::store::AskStore;
use prefrontal_core::ask::types::{AskOption, AskSilencePolicy, SilencePolicyMode};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

const ASKED_AT: i64 = 1_000;
const CLOSED_AT: i64 = 2_000;
const DELIVERED_AT: i64 = 3_000;

fn ask_input(id: &str, asker: &str, question: &str) -> RecordAskInput {
    RecordAskInput {
        request_id: Some(id.into()),
        recipient_kind: AskRecipientKind::User,
        asker_session_id: asker.into(),
        task_id: None,
        parent_session_id: None,
        owner_instance_id: None,
        question: question.into(),
        context: None,
        why_it_matters: None,
        reversibility: None,
        scope: None,
        material_damage: None,
        refs: None,
        default_decision: None,
        silence_policy: Some(AskSilencePolicy {
            mode: SilencePolicyMode::Block,
            wait_until: None,
            effective_autonomy: 0.0,
        }),
        options: None,
        answer_kind: None,
        urgency: None,
        blocking: None,
        asked_at: Some(ASKED_AT),
    }
}

#[tokio::test]
async fn ask_closed_vectors_match_real_handler() {
    let (handler, head) = crate::bind_identity_tests::session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    let store = &state.store;
    let session = &head.session;
    let agent = match store.resolve_live_agent_id_by_session_id(session).unwrap() {
        prefrontal_core_store::agent_registry::ResolveSessionAgent::Live(agent) => agent,
        other => panic!("head did not resolve: {other:?}"),
    };
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let desktop = module
        .bind_route(
            RouteBindRequest::new(
                RouteHandle::detached(1012, 1),
                RouteTarget::ManagementSurface {
                    module_id: "prefrontal-core".into(),
                },
                subc_protocol::BindIdentity::new("ck-desktop", "ckdesk-install"),
            )
            .with_principal(subc_protocol::Principal::Direct)
            .with_peer(crate::operator_app_authority::desktop_operator_peer()),
        )
        .await;

    let mut option = ask_input("ask-option", session, "Which build should I review?");
    option.options = Some(
        ["Staging", "Production"]
            .map(|label| AskOption {
                label: label.into(),
                description: None,
                tradeoff: None,
                recommended: None,
            })
            .to_vec(),
    );
    store.record(&option).unwrap();
    for (id, question) in [
        ("ask-free-text", "What should I include in the report?"),
        ("ask-undelivered", "When should I send the report?"),
        ("ask-dismissed", "Should I retry the build?"),
        ("ask-withdrawn", "Which draft should I use?"),
    ] {
        store.record(&ask_input(id, session, question)).unwrap();
    }
    store
        .record_form_with_attachments_and_artifacts(
            &ask_input("ask-form", session, "Release plan"),
            &json!("Release plan"),
            &json!([
                {"id":"target","kind":"single","title":"Target","options":[
                    {"id":"staging","label":"Staging"}, {"id":"production","label":"Production"}
                ],"recommended":"staging"},
                {"id":"note","kind":"text","title":"Release note","recommended":""}
            ]),
            &[],
            &[],
            0,
        )
        .unwrap();
    let mut silence = ask_input("ask-proceeded", session, "Should I hold the preview?");
    silence.default_decision = Some("Publish the preview".into());
    silence.silence_policy = Some(AskSilencePolicy {
        mode: SilencePolicyMode::VetoWindow,
        wait_until: Some(CLOSED_AT),
        effective_autonomy: 0.5,
    });
    store.record(&silence).unwrap();
    let task_id = "bg_closed_vector";
    let mut task_ask = ask_input("ask-task-ended", session, "Which draft should I finish?");
    task_ask.task_id = Some(task_id.into());
    store.record(&task_ask).unwrap();

    for (id, response, revision) in [
        ("ask-option", json!({"answer":"Staging"}), None),
        (
            "ask-free-text",
            json!({"answer":"Include the staging results and any failures."}),
            None,
        ),
        (
            "ask-undelivered",
            json!({"answer":"Send it tomorrow morning."}),
            None,
        ),
        (
            "ask-form",
            json!({"answers":{"target":"staging","note":"Preview only."},"expectedRevision":1}),
            Some(1),
        ),
    ] {
        let mut params = response;
        params["requestID"] = json!(id);
        params["answeredAt"] = json!(CLOSED_AT);
        let reply = wire(&mut module, desktop, "ask.persist_answer", &params).await;
        assert_eq!(reply["result"]["ok"], true, "{reply}");
        if id != "ask-undelivered" {
            assert!(store
                .mark_answer_delivered_at_revision(id, DELIVERED_AT, revision)
                .unwrap());
        }
    }
    let dismissal = wire(
        &mut module,
        desktop,
        "ask.resolve_user_ask",
        &json!({"requestID":"ask-dismissed","resolution":"We settled it in chat.","at":CLOSED_AT}),
    )
    .await;
    assert_eq!(dismissal["result"]["ok"], true, "{dismissal}");
    assert!(store
        .mark_auto_proceeded("ask-proceeded", CLOSED_AT)
        .unwrap());
    let canceled = store
        .mark_canceled_for_task_with_resolution(task_id, CLOSED_AT, "execution_completed")
        .unwrap();
    assert_eq!(canceled.len(), 1);
    assert_eq!(canceled[0].request_id, "ask-task-ended");
    assert!(store
        .mark_pending_canceled_by_request_id("ask-withdrawn", CLOSED_AT)
        .unwrap()
        .is_some());

    let mut samples = BTreeMap::new();
    for (name, id) in [
        ("answered-option.json", "ask-option"),
        ("answered-free-text.json", "ask-free-text"),
        ("answered-form.json", "ask-form"),
        ("answered-undelivered.json", "ask-undelivered"),
        ("dismissed-with-note.json", "ask-dismissed"),
        ("auto-proceeded.json", "ask-proceeded"),
        ("cancelled-task-ended.json", "ask-task-ended"),
        ("cancelled-withdrawn.json", "ask-withdrawn"),
    ] {
        samples.insert(name, capture_get(&mut module, desktop, id).await);
    }

    let undelivered = &samples["answered-undelivered.json"]["reply"]["result"];
    assert_eq!(undelivered["answeredAtMs"], CLOSED_AT);
    assert!(undelivered.get("resolution").is_none());
    assert!(undelivered.get("resolutionAtMs").is_none());
    let proceeded = &samples["auto-proceeded.json"]["reply"]["result"];
    assert_eq!(proceeded["autoProceededAt"], CLOSED_AT);
    assert!(proceeded.get("answer").is_none());

    let details = wire(
        &mut module,
        desktop,
        "agent.details",
        &json!({"agentId": agent}),
    )
    .await;
    let closed = details["result"]["closedAsks"]
        .as_array()
        .expect("closedAsks");
    for (id, outcome) in [
        ("ask-task-ended", "dismissed"),
        ("ask-withdrawn", "dismissed"),
        ("ask-proceeded", "expired"),
    ] {
        assert!(
            closed
                .iter()
                .any(|ask| ask["askId"] == id && ask["outcome"] == outcome),
            "{id}: {closed:?}"
        );
    }

    // The read has no age cutoff, and retention keeps questions to the person
    // forever, so an answered ask stays readable past the retention cutoff.
    assert_eq!(store.prune_resolved_asks(DELIVERED_AT + 1, 20).unwrap(), 0);
    let kept = wire(
        &mut module,
        desktop,
        "ask.get",
        &json!({"requestID":"ask-option"}),
    )
    .await;
    assert_eq!(kept["result"]["requestID"], "ask-option", "{kept}");
    assert_eq!(kept["result"]["answer"], "Staging", "{kept}");
    capture_get(&mut module, desktop, "ask-undelivered").await;
    module.shutdown().await;
    check_vectors(samples, session, &agent);
}

async fn capture_get(module: &mut ModuleHarness, route: RouteHandle, id: &str) -> Value {
    let params = json!({"requestID": id});
    let reply = wire(module, route, "ask.get", &params).await;
    assert_eq!(reply["result"]["requestID"], id, "{reply}");
    json!({"request": {"method": "ask.get", "params": params}, "reply": reply})
}

fn check_vectors(samples: BTreeMap<&str, Value>, session: &str, agent: &str) {
    let root = std::env::var_os("ASK_CLOSED_VECTOR_OUTPUT")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| {
            std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../test-vectors/ask-closed-v1")
        });
    let update = std::env::var_os("UPDATE_ASK_CLOSED_VECTORS").is_some();
    if update {
        std::fs::create_dir_all(&root).unwrap();
    }
    let mut sums = String::new();
    for (name, mut sample) in samples {
        let row = &mut sample["reply"]["result"];
        assert_eq!(row["askerSessionID"], session);
        assert_eq!(row["askerAgentID"], agent);
        row["askerSessionID"] = json!("<asking-session>");
        row["askerAgentID"] = json!("<asking-agent>");
        let bytes = format!("{}\n", serde_json::to_string_pretty(&sample).unwrap());
        sums.push_str(&format!("{:x}  {name}\n", Sha256::digest(bytes.as_bytes())));
        check_file(&root.join(name), bytes.as_bytes(), update);
    }
    check_file(&root.join("SHA256SUMS"), sums.as_bytes(), update);
}

fn check_file(path: &std::path::Path, bytes: &[u8], update: bool) {
    if update {
        std::fs::write(path, bytes).unwrap();
    }
    let checked_in = std::fs::read(path).unwrap_or_else(|err| panic!("{}: {err}", path.display()));
    assert_eq!(
        std::str::from_utf8(&checked_in).unwrap(),
        std::str::from_utf8(bytes).unwrap(),
        "sample drifted: {}",
        path.display(),
    );
}
