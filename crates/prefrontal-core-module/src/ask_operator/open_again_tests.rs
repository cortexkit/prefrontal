use std::{collections::BTreeMap, path::Path};

use prefrontal_core::ask::{
    store::AskStore,
    types::{AskSilencePolicy, RecordAskInput, SilencePolicyMode},
};
use prefrontal_core_store::agent_registry::ResolveSessionAgent;
use sha2::{Digest, Sha256};
use subc_client_rs::test_support::ModuleHarness;
use subc_protocol::Principal;

use super::*;
use crate::desktop_operator_vectors::{bind, exchange};

const AT: i64 = 20_000;
const ANSWERED: &str = "ask-open-again-answered";
const PARK: &str = "ask-open-again-park";
const PERSON: &str = "ask-open-again-person";
const ASKER: &str = "ask-open-again-asker";
const SELF_REOPENED: &str = "ask-open-again-by-fonso";
const DEFAULT: &str = "ask-open-again-default";
const FORM: &str = "ask-open-again-form";
const GONE: &str = "ask-open-again-gone";
const PARENT: &str = "ask-open-again-parent";

#[tokio::test]
async fn ask_open_again_vectors_match_real_handler() {
    let (handler, head) = crate::bind_identity_tests::session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    let store = &state.store;
    let session = &head.session;
    let ResolveSessionAgent::Live(agent) =
        store.resolve_live_agent_id_by_session_id(session).unwrap()
    else {
        panic!("the fixture head must have a live agent");
    };
    let filing = |id: &str, asker: &str| {
        serde_json::from_value(json!({
            "requestID":id, "recipientKind":if id == PARENT { "parent_session" } else { "user" },
            "askerSessionID":asker, "parentSessionID":(id == PARENT).then_some("parent-session"),
            "question":"Which name should we ship?", "askedAt":10_000,
        }))
        .unwrap()
    };
    for id in [ANSWERED, PARK, PERSON, ASKER, GONE, PARENT] {
        store
            .record(&filing(
                id,
                if id == GONE { "gone-session" } else { session },
            ))
            .unwrap();
    }
    let mut default: RecordAskInput = filing(DEFAULT, session);
    default.default_decision = Some("Keep the existing name".into());
    default.silence_policy = Some(AskSilencePolicy {
        mode: SilencePolicyMode::VetoWindow,
        wait_until: Some(AT),
        effective_autonomy: 0.5,
    });
    store.record(&default).unwrap();
    assert!(store.mark_auto_proceeded(DEFAULT, AT).unwrap());
    store
        .record_form_with_attachments_and_artifacts(
            &filing(FORM, session),
            &json!("Naming plan"),
            &json!([{"id":"label","kind":"text","title":"Label to ship","recommended":"Home"}]),
            &[],
            &[],
            0,
        )
        .unwrap();
    store
        .resolve_user_ask_as(ASKER, session, None, false, None, AT, None)
        .unwrap();

    let mut module = ModuleHarness::start(|_| handler.clone(), []).await;
    let app = bind(&mut module, 121, Principal::Direct).await;
    let label = json!({"harness":"ck-desktop", "principal":"direct", "session":"ckdesk-install", "scope":null});
    for (id, fields) in [
        (ANSWERED, json!({"answer":"Settings"})),
        (PARK, json!({"answer":"Settings"})),
        (GONE, json!({"answer":"Settings"})),
        (FORM, json!({"answers":{"label":"Settings"}})),
    ] {
        let mut params = fields;
        params["requestID"] = json!(id);
        params["expectedRevision"] = json!(1);
        params["answeredAt"] = json!(AT);
        let answer = exchange(&mut module, app, &label, "ask.persist_answer", params).await;
        assert_eq!(answer["reply"]["result"]["ok"], true, "{answer}");
    }
    let dismissed = exchange(
        &mut module,
        app,
        &label,
        "ask.resolve_user_ask_checked",
        json!({"requestID":PERSON,"expectedRevision":1,"at":AT}),
    )
    .await;
    assert_eq!(dismissed["reply"]["result"]["ok"], true, "{dismissed}");

    let mut files = BTreeMap::new();
    for (name, method, params) in [
        ("get-closed.json", "ask.get", json!({"requestID":ANSWERED})),
        (
            "closed-list.json",
            "agent.details",
            json!({"agentId":agent}),
        ),
        (
            "reopen-answer.json",
            REOPEN,
            json!({"id":ANSWERED,"revision":1,"note":"I tapped the wrong option."}),
        ),
        (
            "get-reopened.json",
            "ask.get",
            json!({"requestID":ANSWERED}),
        ),
        ("pending-list.json", "ask.list_pending_for_user", json!({})),
        (
            "reopen-person-dismissal.json",
            REOPEN,
            json!({"id":PERSON,"revision":1}),
        ),
        (
            "reopen-asker-dismissal.json",
            REOPEN,
            json!({"id":ASKER,"revision":1}),
        ),
        (
            "reopen-silence.json",
            REOPEN,
            json!({"id":DEFAULT,"revision":1}),
        ),
        (
            "park-refused-legacy.json",
            KEEP_FOR_LATER,
            json!({"id":PARK}),
        ),
        (
            "park-closed.json",
            KEEP_FOR_LATER,
            json!({"id":PARK,"revision":1,"note":"After review"}),
        ),
        (
            "park-refused-stale.json",
            KEEP_FOR_LATER,
            json!({"id":PARK,"revision":1,"note":"Old note"}),
        ),
        ("get-parked.json", "ask.get", json!({"requestID":PARK})),
        (
            "list-after-parking.json",
            "ask.list_pending_for_user",
            json!({}),
        ),
        ("reopen-form.json", REOPEN, json!({"id":FORM,"revision":1})),
        (
            "get-reopened-form.json",
            "ask.get",
            json!({"requestID":FORM}),
        ),
        (
            "refused-not-found.json",
            REOPEN,
            json!({"id":"missing","revision":1}),
        ),
        (
            "refused-not-user.json",
            REOPEN,
            json!({"id":PARENT,"revision":1}),
        ),
        (
            "refused-not-closed.json",
            REOPEN,
            json!({"id":ANSWERED,"revision":2}),
        ),
        (
            "refused-stale.json",
            REOPEN,
            json!({"id":ANSWERED,"revision":1}),
        ),
        (
            "refused-asker-gone.json",
            REOPEN,
            json!({"id":GONE,"revision":1}),
        ),
        (
            "refused-stale-answer.json",
            "ask.persist_answer",
            json!({"requestID":ANSWERED,"answer":"Old tap","expectedRevision":1,"answeredAt":AT}),
        ),
    ] {
        let mut sample = exchange(&mut module, app, &label, method, params).await;
        if name == "closed-list.json" {
            let rows = sample["reply"]["result"]["closedAsks"].as_array().unwrap();
            let row = rows.iter().find(|row| row["askId"] == ANSWERED).unwrap();
            sample["reply"]["result"] = json!({"closedAsks": [row]});
        }
        files.insert(name, sample);
    }
    store.record(&filing(SELF_REOPENED, session)).unwrap();
    store
        .resolve_user_ask_by(SELF_REOPENED, session, false, None, AT)
        .unwrap();
    store
        .reopen_ask_by_asker(
            SELF_REOPENED,
            session,
            Some(&agent),
            Some("We can ship now."),
            AT + 1,
        )
        .unwrap();
    let mut list = exchange(
        &mut module,
        app,
        &label,
        "ask.list_pending_for_user",
        json!({}),
    )
    .await;
    let rows = list["reply"]["result"].as_array().unwrap();
    let row = rows
        .iter()
        .find(|row| row["requestID"] == SELF_REOPENED)
        .unwrap();
    list["reply"]["result"] = json!([row]);
    files.insert("list-reopened-by-asker.json", list);
    files.insert(
        "get-reopened-by-asker.json",
        exchange(
            &mut module,
            app,
            &label,
            "ask.get",
            json!({"requestID":SELF_REOPENED}),
        )
        .await,
    );

    let result = |name| &files[name]["reply"]["result"];
    let error = |name| &files[name]["reply"];
    assert_eq!(result("get-closed.json")["reopenable"], true);
    assert!(result("closed-list.json")["closedAsks"]
        .as_array()
        .unwrap()
        .iter()
        .any(|ask| ask["askId"] == ANSWERED && ask["revision"] == 1 && ask["reopenable"] == true));
    let reopened = result("get-reopened.json");
    assert_eq!(reopened["revision"], 2);
    assert!(reopened["previous"]["reopened_at_ms"].as_i64().unwrap() > AT);
    assert_eq!(
        reopened["previous"],
        json!({"outcome":"answered","answer":"Settings","at_ms": AT,"note":"I tapped the wrong option.",
               "reopened_by":"person","reopened_at_ms":reopened["updatedAtMs"]})
    );
    for field in [
        "answeredAt",
        "answeredAtMs",
        "canceledAt",
        "autoProceededAt",
        "reopenable",
    ] {
        assert!(reopened.get(field).is_none(), "{field}: {reopened}");
    }
    let pending = result("pending-list.json")
        .as_array()
        .unwrap()
        .iter()
        .find(|ask| ask["requestID"] == ANSWERED)
        .unwrap();
    assert_eq!(pending["previous"], reopened["previous"]);
    for name in [
        "reopen-person-dismissal.json",
        "reopen-asker-dismissal.json",
    ] {
        assert_eq!(
            result(name)["previous"],
            json!({"outcome":"dismissed","at_ms":AT,"reopened_by":"person",
                   "reopened_at_ms":result(name)["previous"]["reopened_at_ms"]})
        );
    }
    assert_eq!(
        result("reopen-silence.json")["previous"],
        json!({"outcome":"default","answer":"Keep the existing name","at_ms":AT,"reopened_by":"person",
               "reopened_at_ms":result("reopen-silence.json")["previous"]["reopened_at_ms"]})
    );
    assert_eq!(
        result("park-closed.json")["kept_for_later"]["note"],
        "After review"
    );
    let parked = result("get-parked.json");
    assert_eq!(parked["kept_for_later"]["note"], "After review");
    assert_eq!(parked["revision"], 2);
    assert_eq!(parked["previous"]["outcome"], "answered");
    let listed = result("list-after-parking.json")
        .as_array()
        .unwrap()
        .iter()
        .find(|ask| ask["requestID"] == PARK)
        .unwrap();
    assert_eq!(listed["previous"], parked["previous"]);
    assert_eq!(listed["kept_for_later"], parked["kept_for_later"]);
    let form = result("get-reopened-form.json");
    assert_eq!(form["round"], 2);
    assert_eq!(
        form["rounds"][0]["questions"],
        form["rounds"][1]["questions"]
    );
    assert!(form["rounds"][1].get("answers").is_none());
    assert_eq!(form["previous"]["answers"], form["rounds"][0]["answers"]);
    let own = result("get-reopened-by-asker.json");
    assert_eq!(own["revision"], 2);
    assert_eq!(
        own["previous"],
        json!({"outcome":"dismissed","at_ms":AT,"note":"We can ship now.",
        "reopened_by":"asker","reopened_at_ms":AT+1})
    );
    assert_eq!(
        result("list-reopened-by-asker.json")[0]["previous"],
        own["previous"]
    );
    for (name, code) in [
        ("park-refused-legacy.json", "ask_not_open"),
        ("park-refused-stale.json", "ask_revised"),
        ("refused-not-found.json", "ask_not_found"),
        ("refused-not-user.json", "ask_not_user_ask"),
        ("refused-not-closed.json", "ask_not_closed"),
        ("refused-stale.json", "ask_revised"),
        ("refused-asker-gone.json", "ask_not_reopenable"),
    ] {
        assert_eq!(error(name)["code"], code, "{}", error(name));
    }
    assert_eq!(
        error("refused-asker-gone.json")["detail"]["reason"],
        "asker_gone"
    );
    assert_eq!(error("refused-stale.json")["detail"]["revision"], 2);
    assert_eq!(error("park-refused-stale.json")["detail"]["revision"], 2);
    assert_eq!(result("refused-stale-answer.json")["code"], "ask_revised");
    assert!(store.get(ANSWERED).unwrap().unwrap().answered_at.is_none());
    module.shutdown().await;
    record_samples(files, session, &agent);
}

fn record_samples(samples: BTreeMap<&str, Value>, session: &str, agent: &str) {
    fn normalize(value: &mut Value, session: &str, agent: &str) {
        match value {
            Value::String(text) if text == session => *text = "<asker-session>".into(),
            Value::String(text) if text == agent => *text = "<asker-agent>".into(),
            Value::Object(fields) => {
                for (key, value) in fields {
                    match key.as_str() {
                        "at_ms" | "updatedAtMs" | "supersededAtMs" | "reopened_at_ms"
                            if value.as_i64().is_some_and(|at| at > AT) =>
                        {
                            *value = json!("<served-at>");
                        }
                        "asOf" => {
                            *value =
                                json!({"incarnation":"<watch-incarnation>","seq":"<watch-seq>"})
                        }
                        _ => normalize(value, session, agent),
                    }
                }
            }
            Value::Array(values) => values
                .iter_mut()
                .for_each(|value| normalize(value, session, agent)),
            _ => {}
        }
    }
    let mut files: BTreeMap<_, _> = samples
        .into_iter()
        .map(|(name, mut exchange)| {
            normalize(&mut exchange, session, agent);
            (
                name,
                format!("{}\n", serde_json::to_string_pretty(&exchange).unwrap()),
            )
        })
        .collect();
    let sums = files
        .iter()
        .map(|(name, bytes)| format!("{:x}  {name}\n", Sha256::digest(bytes.as_bytes())))
        .collect();
    files.insert("SHA256SUMS", sums);
    let root = std::env::var_os("ASK_OPEN_AGAIN_VECTOR_OUTPUT")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| {
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/ask-open-again-v1")
        });
    let record = std::env::var_os("UPDATE_ASK_OPEN_AGAIN_VECTORS").is_some();
    if record {
        std::fs::create_dir_all(&root).unwrap();
    }
    for (name, bytes) in files {
        let path = root.join(name);
        if record {
            std::fs::write(&path, &bytes).unwrap();
        }
        assert_eq!(
            std::fs::read_to_string(path).unwrap_or_default(),
            bytes,
            "served sample drifted: {name}"
        );
    }
}
