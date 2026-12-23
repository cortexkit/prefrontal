use super::*;
use crate::agent_configuration::test_support::use_plugin_fixture;
use serde_json::{json, Value};
use std::{cell::RefCell, collections::VecDeque, rc::Rc};

// Service Connections' own recordings, byte for byte. Its README explains why
// the list and read captures carry different revisions.
macro_rules! sample {
    ($name:literal) => {
        include_bytes!(concat!(
            "../../../../test-vectors/plexus-plugin-skills-v1/",
            $name
        ))
    };
}

const CAPTURE_AGENT: &str = "agent_0000000000000001";
const ALPHA: &str = "@example/plugin-alpha";
const ALPHA_SHARED: &str = "ps_fxtxn7oecgf7rorcqf2t27dhdoy2gdlxtjr2kfeosizc6ldfeena";

fn capture(bytes: &[u8], sha256: &str) -> Value {
    assert_eq!(format!("{:x}", Sha256::digest(bytes)), sha256);
    serde_json::from_slice(bytes).unwrap()
}

fn inventory_capture() -> Value {
    capture(
        sample!("inventory.json"),
        "218189121a46c0b4ea966052d5924dbb704a4c188bad25b67105bd9d20be1e20",
    )
}

fn read_capture() -> Value {
    capture(
        sample!("read.json"),
        "bb5f61b699c98ebd14095f7d5acf4395a439d0ec34d6c9f8a106e5b5732ca032",
    )
}

#[tokio::test]
async fn the_recorded_bind_is_ours_and_any_other_caller_gets_no_skills() {
    let bound = capture(
        sample!("bind.json"),
        "9b86766c7c738762a39d70a735a23572295b2d5352065ab34a87ebabcaa720c7",
    );
    let bind = &bound["bind"];
    assert_eq!(
        bind["principal"],
        json!({"kind": "reserved", "module_id": prefrontal_core::MODULE_ID})
    );
    assert_eq!(
        serde_json::from_value::<RouteTarget>(bind["target"].clone()).unwrap(),
        RouteTarget::ManagementSurface {
            module_id: plugin_access::MODULE.into()
        }
    );
    let refused = capture(
        sample!("refused-caller.json"),
        "c7a8c78b5c9003d46861ed8e7517a289b27f0abe16e5a5cf29b0a636f8a6dd9c",
    );
    let (_fixture, done) =
        wire([&bound, &refused].map(|call| (call["request"].clone(), Ok(call["reply"].clone()))));
    let runtime = crate::manager_runtime::tests::runtime();
    let client = runtime.plugin_skills();
    let served = client.list(CAPTURE_AGENT).await;
    assert_eq!(
        served.revision.as_deref(),
        bound["reply"]["result"]["revision"].as_str()
    );
    assert!(served.skills.is_empty() && served.unavailable_sources.is_empty());
    // A refusal must not read as "no plugin skills".
    let refused = client.list(CAPTURE_AGENT).await;
    assert_eq!(refused.revision, None);
    assert_eq!(
        refused.unavailable_sources[0].reason_code,
        "source_unavailable"
    );
    done();
}

type Exchange = (Value, Result<Value, String>);

fn wire(exchanges: impl IntoIterator<Item = Exchange>) -> (impl Drop, impl FnOnce()) {
    let remaining = Rc::new(RefCell::new(exchanges.into_iter().collect::<VecDeque<_>>()));
    let queue = remaining.clone();
    let fixture = use_plugin_fixture(move |actual| {
        let (expected, reply) = queue
            .borrow_mut()
            .pop_front()
            .expect("unexpected extra call");
        assert_eq!(actual, &expected);
        reply
    });
    (fixture, move || {
        assert!(remaining.borrow().is_empty(), "missing calls")
    })
}

#[tokio::test]
async fn reviewed_listing_has_one_call_per_request_and_no_bodies_or_grants() {
    let capture = inventory_capture();
    let calls = capture["calls"].as_array().unwrap();
    let (_fixture, done) = wire(
        calls
            .iter()
            .map(|call| (call["request"].clone(), Ok(call["reply"].clone()))),
    );
    let runtime = crate::manager_runtime::tests::runtime();
    let client = runtime.plugin_skills();

    let empty = client.list(CAPTURE_AGENT).await;
    assert_eq!(
        empty.revision.as_deref(),
        calls[0]["reply"]["result"]["revision"].as_str()
    );
    assert!(empty.skills.is_empty());
    assert!(empty.unavailable_sources.is_empty());

    let listed = client.list(CAPTURE_AGENT).await;
    assert_eq!(
        listed.revision.as_deref(),
        calls[1]["reply"]["result"]["revision"].as_str()
    );
    assert_eq!(listed.skills.len(), 4);
    let shared = listed.skill(ALPHA_SHARED).unwrap();
    assert_eq!(shared.name, "shared");
    assert_eq!(shared.title.as_deref(), Some("Workspace search"));
    assert_eq!(shared.description, "Search the example workspace.");
    assert!(!shared.guide);
    assert_eq!(shared.source.package, ALPHA);
    assert_eq!(shared.source.plugin_title, "Alpha");
    assert!(listed
        .skills
        .iter()
        .any(|row| row.guide && row.title.is_none()));
    assert!(listed
        .skills
        .iter()
        .any(|row| row.name == shared.name && row.id != shared.id));
    assert_eq!(listed.unavailable_sources.len(), 1);
    let partial = &listed.unavailable_sources[0];
    assert_eq!(partial.package.as_deref(), Some(ALPHA));
    assert_eq!(partial.reason_code, "skill_metadata_invalid");

    let revoked = client.list(CAPTURE_AGENT).await;
    assert_eq!(
        revoked.revision.as_deref(),
        calls[2]["reply"]["result"]["revision"].as_str()
    );
    assert!(revoked.skill(ALPHA_SHARED).is_none());
    assert_eq!(revoked.skills.len(), 2);
    for row in revoked.skills {
        assert_eq!(
            listed.skill(&row.id).unwrap().source.package,
            row.source.package
        );
    }
    done();
}

#[tokio::test]
async fn unavailable_listings_never_return_rows_or_a_revision() {
    let capture = inventory_capture();
    let mut ambiguous = capture["calls"][1]["reply"].clone();
    let skills = ambiguous["result"]["skills"].as_array_mut().unwrap();
    skills[1]["id"] = skills[0]["id"].clone();
    let mut mixed = capture["calls"][1]["reply"].clone();
    mixed["error"] = json!({"code": "plugin_access_service_required", "message": "fixture"});
    let mut other_kind = capture["calls"][1]["reply"].clone();
    other_kind["result"]["skills"][0]["source"]["kind"] = json!("remote_server");
    let request = &capture["calls"][1]["request"];
    let (_fixture, done) = wire([
        (request.clone(), Ok(other_kind)),
        (request.clone(), Err("no Plexus route".into())),
        (request.clone(), Ok(json!({}))),
        (request.clone(), Ok(ambiguous)),
        (request.clone(), Ok(mixed)),
    ]);
    let runtime = crate::manager_runtime::tests::runtime();
    let client = runtime.plugin_skills();
    for _ in 0..5 {
        let snapshot = client.list(CAPTURE_AGENT).await;
        assert!(snapshot.skills.is_empty());
        assert_eq!(snapshot.revision, None);
        assert_eq!(snapshot.unavailable_sources.len(), 1);
        let hint = &snapshot.unavailable_sources[0];
        assert_eq!(hint.package, None);
        assert_eq!(hint.reason_code, "source_unavailable");
        assert_eq!(
            client
                .read(&snapshot, ALPHA_SHARED, None)
                .await
                .unwrap_err()
                .code,
            UNAVAILABLE
        );
    }
    done();
}

#[tokio::test]
async fn reviewed_reads_forward_exact_parameters_content_and_refusals() {
    let capture = read_capture();
    let calls = capture.as_array().unwrap();
    let (_fixture, done) = wire(
        calls
            .iter()
            .map(|call| (call["request"].clone(), Ok(call["reply"].clone()))),
    );
    let runtime = crate::manager_runtime::tests::runtime();
    let client = runtime.plugin_skills();
    for (call, expected) in calls.iter().zip([
        Ok("---\nname: shared\ndescription: >-\n  Search the example\n  workspace.\ntitle: Workspace search\n---\n\nExample instructions.\n"),
        Ok("Sample reference.\n"),
        Err(UNSUPPORTED), Err(UNSUPPORTED), Err(UNSUPPORTED), Err(UNSUPPORTED),
        Err(UNVERIFIED), Err(UNAVAILABLE), Err(STALE), Err(NOT_AVAILABLE),
    ]) {
        let params = &call["request"]["params"];
        let result = client.read_file(
            CAPTURE_AGENT,
            ALPHA_SHARED,
            params["revision"].as_str().unwrap(),
            params["path"].as_str(),
            ALPHA,
        ).await;
        match expected {
            Ok(text) => {
                let file = result.unwrap();
                assert_eq!(file.text, text);
                assert_eq!(file.source.plugin_title, "Alpha");
            }
            Err(code) => {
                let error = result.unwrap_err();
                assert_eq!(error.code, code);
                assert_eq!(error.message, call["reply"]["error"]["message"].as_str().unwrap());
            }
        }
    }
    done();
}

fn file_reply(text: &str, package: &str) -> Value {
    json!({"result": {
        "text": text,
        "size": text.len(),
        "digest": format!("{:x}", Sha256::digest(text.as_bytes())),
        "source": {"kind": "plugin_package", "package": package, "plugin_title": "Alpha"},
    }})
}

#[test]
fn file_checks_all_utf8_bytes_and_rejects_mismatches_without_truncating() {
    let bytes = |reply: Value| serde_json::to_vec(&reply).unwrap();
    let text = "é".repeat(MAX_FILE_BYTES / 2);
    let reply = file_reply(&text, ALPHA);
    let file = check_file(decode(&bytes(reply.clone())).unwrap(), ALPHA).unwrap();
    assert_eq!(file.text, text);
    let mut oversized = reply.clone();
    oversized["result"]["text"] = json!(format!("{text}a"));
    assert_eq!(
        check_file(decode(&bytes(oversized)).unwrap(), ALPHA)
            .unwrap_err()
            .code,
        UNSUPPORTED
    );
    let mut modified = reply.clone();
    modified["result"]["text"] = json!(format!("{}ß", &text[..text.len() - 2]));
    assert_eq!(
        check_file(decode(&bytes(modified)).unwrap(), ALPHA)
            .unwrap_err()
            .code,
        UNVERIFIED
    );
    let mut wrong_size = file_reply("body", ALPHA);
    wrong_size["result"]["size"] = json!(3);
    assert_eq!(
        check_file(decode(&bytes(wrong_size)).unwrap(), ALPHA)
            .unwrap_err()
            .code,
        UNVERIFIED
    );
    assert_eq!(
        check_file(decode(&bytes(reply)).unwrap(), "@example/plugin-beta")
            .unwrap_err()
            .code,
        UNVERIFIED
    );

    let mut non_utf8 = bytes(file_reply("_body_", ALPHA));
    let offset = non_utf8
        .windows(6)
        .position(|window| window == b"_body_")
        .unwrap();
    non_utf8[offset] = 0xff;
    assert!(decode::<File>(&non_utf8).is_err());
}

const RETRY_AGENT: &str = "agent_adapter_retry";
const RETRY_ID: &str = "opaque-retry-example";
const REFERENCE: &str = "references/example.txt";

fn list_request(agent: &str) -> Value {
    json!({"method": "plugin_skills.list", "params": {"agent_id": agent}})
}

fn list_reply(revision: &str, id: Option<&str>) -> Value {
    let skills: Vec<_> = id
        .into_iter()
        .map(|id| {
            json!({
                "id": id, "name": "guide", "description": "Fixture guide", "guide": true,
                "source": {"kind": "plugin_package", "package": ALPHA, "plugin_title": "Alpha"},
            })
        })
        .collect();
    json!({"result": {"revision": revision, "skills": skills, "unavailable_sources": []}})
}

fn read_request(agent: &str, revision: &str) -> Value {
    json!({"method": "plugin_skills.read", "params": {
        "agent_id": agent, "id": RETRY_ID, "revision": revision, "path": REFERENCE,
    }})
}

fn producer_refusal(code: &str) -> Value {
    json!({"error": {"code": code, "message": "Fixture refusal"}})
}

#[tokio::test]
async fn stale_read_relists_once_and_retries_the_same_id_and_path_only_if_visible() {
    let runtime = crate::manager_runtime::tests::runtime();
    let client = runtime.plugin_skills();
    for (new_id, visible, second_reply) in [
        (
            Some(RETRY_ID),
            true,
            Some(file_reply("Guide reference.\n", ALPHA)),
        ),
        (Some(RETRY_ID), true, Some(producer_refusal(STALE))),
        (Some(RETRY_ID), false, None),
        (Some("another-guide-with-the-same-name"), true, None),
    ] {
        let expected = second_reply
            .as_ref()
            .and_then(|r| r["result"]["text"].as_str());
        let (_fixture, done) = wire(
            [
                (
                    list_request(RETRY_AGENT),
                    Ok(list_reply("r1", Some(RETRY_ID))),
                ),
                (read_request(RETRY_AGENT, "r1"), Ok(producer_refusal(STALE))),
                (list_request(RETRY_AGENT), Ok(list_reply("r2", new_id))),
            ]
            .into_iter()
            .chain(
                second_reply
                    .iter()
                    .cloned()
                    .map(|reply| (read_request(RETRY_AGENT, "r2"), Ok(reply))),
            ),
        );
        let original = client.list(RETRY_AGENT).await;
        let checked = std::cell::Cell::new(false);
        let result = client
            .read_visible(&original, RETRY_ID, Some(REFERENCE), |fresh| {
                assert_eq!(fresh.revision.as_deref(), Some("r2"));
                assert!(fresh.skill(RETRY_ID).is_some());
                checked.set(true);
                std::future::ready(visible)
            })
            .await;
        if let Some(text) = expected {
            assert_eq!(result.unwrap().text, text);
        } else {
            let error = result.unwrap_err();
            assert_eq!(error.code, STALE);
            assert_eq!(error.message, "Fixture refusal");
        }
        assert_eq!(checked.get(), new_id == Some(RETRY_ID));
        done();
    }
}

#[tokio::test]
async fn stale_read_refuses_an_id_that_moved_to_another_package() {
    let mut moved = list_reply("r2", Some(RETRY_ID));
    moved["result"]["skills"][0]["source"]["package"] = json!("@example/plugin-beta");
    let (_fixture, done) = wire([
        (
            list_request(RETRY_AGENT),
            Ok(list_reply("r1", Some(RETRY_ID))),
        ),
        (read_request(RETRY_AGENT, "r1"), Ok(producer_refusal(STALE))),
        (list_request(RETRY_AGENT), Ok(moved)),
    ]);
    let runtime = crate::manager_runtime::tests::runtime();
    let client = runtime.plugin_skills();
    let snapshot = client.list(RETRY_AGENT).await;
    let err = client
        .read_visible(&snapshot, RETRY_ID, Some(REFERENCE), |_| async { true })
        .await
        .unwrap_err();
    assert_eq!(err.code, STALE);
    done();
}

#[tokio::test]
async fn source_refusal_is_terminal_on_both_envelope_and_module_error_paths() {
    let (_fixture, done) = wire([
        (
            list_request(RETRY_AGENT),
            Ok(list_reply("r1", Some(RETRY_ID))),
        ),
        (
            read_request(RETRY_AGENT, "r1"),
            Ok(producer_refusal(UNAVAILABLE)),
        ),
    ]);
    let runtime = crate::manager_runtime::tests::runtime();
    let client = runtime.plugin_skills();
    let snapshot = client.list(RETRY_AGENT).await;
    let err = client
        .read_visible(&snapshot, RETRY_ID, Some(REFERENCE), |_| async {
            panic!("a source refusal must not re-list")
        })
        .await
        .unwrap_err();
    assert_eq!(err.code, UNAVAILABLE);
    assert_eq!(err.message, "Fixture refusal");
    let err = call_refusal(CallError::Module(err));
    assert_eq!(err.code, UNAVAILABLE);
    assert_eq!(err.message, "Fixture refusal");
    done();
}

#[tokio::test]
async fn generation_check_covers_the_list_call_and_a_later_invalidation() {
    const AGENT: &str = "agent_adapter_generation";
    let runtime = crate::manager_runtime::tests::runtime();
    let client = runtime.plugin_skills();
    let fixture = use_plugin_fixture(|request| {
        assert_eq!(request, &list_request(AGENT));
        plugin_access::mark_changed(AGENT);
        Ok(list_reply("r1", Some(RETRY_ID)))
    });
    let snapshot = client.list(AGENT).await;
    assert_eq!(snapshot.ensure_current().unwrap_err().code, STALE);
    drop(fixture);

    let (_fixture, done) = wire([(list_request(AGENT), Ok(list_reply("r2", Some(RETRY_ID))))]);
    let snapshot = client.list(AGENT).await;
    plugin_access::mark_changed("agent_another_generation");
    snapshot.ensure_current().unwrap();
    plugin_access::mark_changed(AGENT);
    assert_eq!(snapshot.ensure_current().unwrap_err().code, STALE);
    done();
}

#[tokio::test]
async fn get_discards_content_if_invalidation_arrives_during_the_read() {
    const AGENT: &str = "agent_adapter_get_generation";
    let mut calls = 0;
    let _fixture = use_plugin_fixture(move |request| {
        calls += 1;
        match calls {
            1 => {
                assert_eq!(request, &list_request(AGENT));
                Ok(list_reply("r1", Some(RETRY_ID)))
            }
            2 => {
                assert_eq!(request, &read_request(AGENT, "r1"));
                plugin_access::mark_changed(AGENT);
                Ok(file_reply("No longer visible.\n", ALPHA))
            }
            _ => panic!("unexpected call after invalidation: {request}"),
        }
    });
    let runtime = crate::manager_runtime::tests::runtime();
    let client = runtime.plugin_skills();
    let snapshot = client.list(AGENT).await;
    let err = client
        .read_visible(&snapshot, RETRY_ID, Some(REFERENCE), |_| async {
            panic!("a generation mismatch must not re-list")
        })
        .await
        .unwrap_err();
    assert_eq!(err.code, STALE);
}

#[test]
fn reviewed_notice_invalidates_only_its_agent_and_wakes_the_watch() {
    let capture = inventory_capture();
    assert_eq!(
        capture["notice"]["subject"],
        format!(
            "plexus.{}.v1",
            crate::bus::event_readers::PLUGIN_SKILLS_CHANGED
        )
    );
    let mut wake = plugin_access::watch_wake();
    let before = plugin_access::generation(CAPTURE_AGENT);
    let other = plugin_access::generation("agent_adapter_notice_other");
    let bad = br#"{"agent_id":"agent_0000000000000001","revision":""}"#;
    assert!(matches!(
        invalidate(bad),
        Err(crate::bus::event_readers::ReadFailure::Permanent)
    ));
    assert_eq!(plugin_access::generation(CAPTURE_AGENT), before);
    wake.borrow_and_update();
    invalidate(&serde_json::to_vec(&capture["notice"]["body"]).unwrap()).unwrap();
    assert_eq!(plugin_access::generation(CAPTURE_AGENT), before + 1);
    assert_eq!(
        plugin_access::generation("agent_adapter_notice_other"),
        other
    );
    assert!(wake.has_changed().unwrap());
}
