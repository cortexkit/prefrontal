//! `artifact.list_for_user` and `page.bundle {artifact}` samples for the
//! Artifacts place, captured through management route admission and dispatch.
use super::*;
use prefrontal_core_module::page_bundle::fake::FakePageProvider;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

const TAG: &str = "artifacts-list-v1";
const PAGE: &[u8] =
    b"<!doctype html><link rel=stylesheet href=style.css><img src=img/logo.png><p>Report</p>";
const CSS: &[u8] = b"p { color: #222 }\n";
const LOGO: &[u8] = b"\x89PNG logo";

fn art(n: u32) -> String {
    format!("art_{n:016x}")
}

/// Files of every origin owned by the fixture head, at fixed times and ids so
/// the samples and their cursors are stable. Same numbered bytes are the same
/// file.
fn seed_list(store: &prefrontal_core_store::AlfonsoCoreStore, head: &str) {
    store
        .with_board_write_for_test(|c| {
            for (n, title, mime, time, bytes) in [
                (0xa1, "notes.html", "text/html", 1000, 1),
                (0xa2, "report.html", "text/html", 2000, 2),
                (0xa3, "report.html", "text/html", 3000, 2),
                (0xa4, "review.diff", "text/x-diff", 4000, 4),
                (0xa6, "index.html", "text/html", 4500, 6),
                (0xa5, "index.html", page_bundle::MANIFEST_MIME, 5000, 5),
            ] {
                let digest = format!("{bytes:064x}");
                c.execute(
                    "INSERT OR IGNORE INTO artifact_blob(digest,byte_count,refcount,created_at) VALUES(?1,10,1,0)",
                    [&digest],
                )?;
                c.execute(
                    "INSERT INTO artifact(artifact_id,owner_agent_id,project_id,title,mime,kind,sealed,digest,byte_count,created_at,sealed_at)
                     VALUES(?1,?2,'pj-caller',?3,?4,'file',1,?5,10,?6,?6)",
                    rusqlite::params![art(n), head, title, mime, digest, time],
                )?;
            }
            c.execute(
                "INSERT INTO review(review_id,agent_id,opened_by_kind,subject_kind,subject_json,created_at_ms,updated_at_ms)
                 VALUES('rev_sample',?1,'agent','diff',?2,4000,4000)",
                rusqlite::params![head, json!({"kind":"diff","repository":"/projects/caller","base":"1234567890","head":"abcdef1234"}).to_string()],
            )?;
            c.execute(
                "INSERT INTO review_round(review_id,number,version,sender_kind,created_at_ms,snapshot_artifact_id)
                 VALUES('rev_sample',1,'abcdef1234','agent',4000,?1)",
                [art(0xa4)],
            )?;
            c.execute(
                "INSERT INTO page_bundle(bundle_id,harness,session,entry,agent_id,file_set_digest,created_at_ms,last_returned_at_ms)
                 VALUES(?1,'opencode','ses_caller','artifact:sample',?2,'d',5000,?3)",
                rusqlite::params![art(0xa5), head, i64::MAX / 2],
            )?;
            c.execute(
                "INSERT INTO page_bundle_file(bundle_id,path,artifact_id) VALUES(?1,'index.html',?2)",
                [art(0xa5), art(0xa6)],
            )
        })
        .unwrap();
}

#[tokio::test]
async fn artifacts_list_vectors_match_real_serving_handler() {
    let (handler, head_route) =
        crate::bind_identity_tests::session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    let head = match state
        .store
        .resolve_live_agent_id_by_session_id(&head_route.session)
        .unwrap()
    {
        prefrontal_core_store::agent_registry::ResolveSessionAgent::Live(agent) => agent,
        other => panic!("fixture head did not resolve: {other:?}"),
    };
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let phone = bind(&mut module, 1101, "fed-phone:artifacts").await;
    let mut replacements = vec![
        (head.clone(), "<owner-agent>".to_string()),
        (head_route.session.clone(), "<owner-session>".to_string()),
    ];
    let mut vectors = BTreeMap::new();
    let mut sample = |name: &str, method: &str, params: Value, reply: Value| {
        vectors.insert(
            format!("{name}.json"),
            json!({"tag": TAG, "request": {"method": method, "params": params}, "reply": reply}),
        );
    };

    seed_list(&state.store, &head);
    let first_ask = record_ask(&state.store, &head_route.session, &[], &[art(0xa2)]);
    let second_ask = record_ask(&state.store, &head_route.session, &[], &[art(0xa3)]);
    replacements.push((first_ask.clone(), "<ask:first>".into()));
    replacements.push((second_ask.clone(), "<ask:second>".into()));
    let list = "artifact.list_for_user";
    let default = wire(&mut module, phone, list, &json!({})).await;
    let rows = default["result"]["items"].as_array().unwrap();
    assert_eq!(
        rows.iter()
            .map(|row| row["artifact_id"].clone())
            .collect::<Vec<_>>(),
        [json!(art(0xa3)), json!(art(0xa1))],
        "{default}"
    );
    assert_eq!(rows[0]["origin"], "ask_attachment");
    assert_eq!(rows[1]["origin"], "published");
    assert_eq!(
        rows[0]["copies"],
        json!([{"artifactId": art(0xa3), "askId": second_ask}, {"artifactId": art(0xa2), "askId": first_ask}])
    );
    sample("list-default", list, json!({}), default);
    let all = wire(&mut module, phone, list, &json!({"include": "all"})).await;
    assert_eq!(
        all["result"]["items"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| row["origin"].as_str().unwrap())
            .collect::<Vec<_>>(),
        [
            "page_bundle",
            "bundle_member",
            "review_snapshot",
            "ask_attachment",
            "published"
        ],
        "{all}"
    );
    sample("list-include-all", list, json!({"include": "all"}), all);
    let first = wire(&mut module, phone, list, &json!({"limit": 1})).await;
    assert_eq!(
        first["result"]["items"][0]["copies"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    let cursor = first["result"]["nextCursor"].clone();
    assert!(cursor.is_string(), "{first}");
    sample(
        "list-collapsed-first-page",
        list,
        json!({"limit": 1}),
        first,
    );
    let params = json!({"limit": 1, "cursor": cursor});
    let next = wire(&mut module, phone, list, &params).await;
    assert_eq!(
        next["result"]["items"][0]["artifact_id"],
        art(0xa1),
        "{next}"
    );
    assert!(next["result"]["nextCursor"].is_null(), "{next}");
    sample("list-next-page", list, params, next);

    let provider = FakePageProvider::new(&[
        ("index.html", PAGE),
        ("style.css", CSS),
        ("img/logo.png", LOGO),
    ]);
    provider.mimes.lock().unwrap().extend([
        ("style.css".to_string(), "text/css".to_string()),
        ("img/logo.png".to_string(), "image/png".to_string()),
    ]);
    *provider.entry_as.lock().unwrap() = Some("index.html".into());
    state.manager.set_page_provider_port(provider.clone());
    let caller = prefrontal_core_module::artifacts_v2::ArtifactCaller {
        agent_id: head.clone(),
        project_id: None,
    };
    let store_page = |title: &str, mime: &str, bytes: &[u8], source: Option<&str>| {
        let (record, _) = prefrontal_core_module::artifacts_v2::PrivateCopy::of(bytes, u64::MAX)
            .unwrap()
            .publish(
                &state.store,
                &caller,
                title,
                mime,
                source.map(std::path::Path::new),
            )
            .unwrap();
        assert_eq!(record.source_path.as_deref(), source);
        record.artifact_id
    };
    let alone = store_page(
        "report.html",
        "text/html",
        b"<!doctype html><link rel=stylesheet href=style.css><p>Report</p>",
        None,
    );
    let collected = store_page(
        "index.html",
        "text/html",
        PAGE,
        Some(prefrontal_test_support::test_absolute_path!(
            "/work/site/index.html"
        )),
    );
    let style = store_page("style.css", "text/css", CSS, None);
    for (name, id) in [
        ("bundle-entry-alone", &alone),
        ("bundle-siblings-collected", &collected),
        ("refused-entry-not-html", &style),
    ] {
        replacements.push((id.clone(), format!("<artifact:{name}>")));
        let params = json!({"artifact": id});
        let reply = request(&mut module, phone, &params).await;
        let mut entry = json!({"tag": TAG, "request": {"method": page_bundle::OP, "params": params}, "reply": reply});
        match name {
            "refused-entry-not-html" => {
                assert_eq!(reply["code"], "entry_not_html", "{reply}");
                assert_eq!(reply["detail"]["artifact"], json!(id), "{reply}");
            }
            _ => {
                let result = &reply["result"];
                assert_eq!(result["reused"], false, "{reply}");
                if name == "bundle-entry-alone" {
                    assert_eq!(result["files"], 1, "{reply}");
                    assert_eq!(
                        result["omitted"],
                        json!([{"path": "style.css", "reason": "source_missing"}])
                    );
                } else {
                    assert_eq!(result["files"], 3, "{reply}");
                    assert_eq!(result["omitted"], json!([]), "{reply}");
                }
                let mut sealed = manifest(&state.store, &reply);
                assert_eq!(sealed["agent"], head);
                sealed["created_at_ms"] = json!("<served-at>");
                replacements.push((
                    result["bundle"].as_str().unwrap().into(),
                    format!("<bundle:{name}>"),
                ));
                for (path, file) in sealed["files"].as_object().unwrap() {
                    let bytes = prefrontal_core_module::artifacts_v2::read_core_file(
                        &state.store,
                        file["artifact"].as_str().unwrap(),
                    )
                    .unwrap();
                    assert_eq!(file["sha256"], format!("{:x}", Sha256::digest(&bytes)));
                    replacements.push((
                        file["artifact"].as_str().unwrap().into(),
                        format!("<file:{name}:{path}>"),
                    ));
                }
                entry["manifest"] = sealed;
                let again = request(&mut module, phone, &params).await;
                assert_eq!(again["result"]["reused"], true, "{again}");
                assert_eq!(again["result"]["bundle"], reply["result"]["bundle"]);
            }
        }
        vectors.insert(format!("{name}.json"), entry);
    }
    // The entry is the sealed artifact; only the files next to it are read.
    let reads = provider
        .calls
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, call)| call["op"] == page_bundle::OP_READ)
        .map(|(_, call)| call["params"]["path"].as_str().unwrap().to_string())
        .collect::<Vec<_>>();
    assert_eq!(reads, ["img/logo.png", "style.css"]);
    module.shutdown().await;
    write_or_check(vectors, replacements);
}

fn write_or_check(vectors: BTreeMap<String, Value>, mut replacements: Vec<(String, String)>) {
    replacements.sort_by_key(|(value, _)| std::cmp::Reverse(value.len()));
    let mut files = BTreeMap::new();
    for (name, value) in vectors {
        let mut text = serde_json::to_string_pretty(&value).unwrap();
        for (value, marker) in &replacements {
            text = text.replace(value, marker);
        }
        files.insert(name, format!("{text}\n"));
    }
    let sums = files
        .iter()
        .map(|(name, bytes)| format!("{:x}  {name}\n", Sha256::digest(bytes.as_bytes())))
        .collect::<String>();
    files.insert("SHA256SUMS".into(), sums);
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors")
        .join(TAG);
    for (name, bytes) in files {
        if std::env::var_os("UPDATE_ARTIFACTS_LIST_VECTORS").is_some() {
            std::fs::create_dir_all(&root).unwrap();
            std::fs::write(root.join(&name), &bytes).unwrap();
        }
        assert_eq!(
            std::fs::read_to_string(root.join(&name)).unwrap_or_default(),
            bytes,
            "served sample drifted: {name}"
        );
    }
}
