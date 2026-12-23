use super::*;
use rusqlite::{params, Connection};

fn fixture() -> (AlfonsoCoreStore, Connection) {
    let scratch = prefrontal_test_support::ScratchDir::new("content-lists");
    let db = scratch.path().join("store.sqlite");
    let store = prefrontal_core_store::open_migrated_for_tests(
        &prefrontal_core_store::dev_descriptor("content-lists", db.to_string_lossy()),
    )
    .unwrap()
    .with_test_scratch(scratch);
    let machine = store.ensure_local_machine_binding().unwrap();
    let c = Connection::open(db).unwrap();
    c.execute("INSERT INTO agent_placement(project_id,workspace_id,roots_json) VALUES('project-a','workspace-a','[\"/projects/a\",\"/projects/a-extra\"]'),('project-b','workspace-b','[\"/projects/b\"]')", []).unwrap();
    for (agent, name, project, workspace) in [
        (
            "agent_aaaaaaaa",
            "Ada",
            Some("project-a"),
            "stale-workspace",
        ),
        (
            "agent_bbbbbbbb",
            "Bea",
            Some("project-b"),
            "stale-workspace",
        ),
        ("agent_cccccccc", "Cy", None, "workspace-a"),
    ] {
        c.execute("INSERT INTO agent(agent_id,name,tag,role,project_id,workspace_id,residence_machine_id,residence_harness,residence_address_json,residence_epoch,residence_state,created_at_ms,updated_at_ms)
            VALUES(?1,?2,'fixture',?7,?3,?4,?5,'opencode',?6,0,'live',1,1)",
            params![agent,name,project,workspace,machine.machine_id,json!({"server":"local","session":format!("session-{agent}"),"version":1}).to_string(),if project.is_some() { "hiree" } else { "workspace_head" }]).unwrap();
    }
    for (n, owner, project, time) in [
        (1, "agent_aaaaaaaa", Some("project-a"), 100),
        (2, "agent_bbbbbbbb", Some("project-b"), 200),
        (3, "agent_aaaaaaaa", Some("project-a"), 200),
        (4, "agent_cccccccc", None, 150),
    ] {
        insert_content(&c, n, owner, project, time);
    }
    (store, c)
}

fn insert_content(c: &Connection, n: usize, owner: &str, project: Option<&str>, time: i64) {
    let art = format!("art_{n:016x}");
    c.execute("INSERT INTO artifact(artifact_id,owner_agent_id,project_id,title,mime,kind,sealed,url,created_at) VALUES(?1,?2,?3,?4,'text/html','link',1,'https://example.com/document',?5)",params![art,owner,project,format!("Document {n}"),time]).unwrap();
    let subject = match n {
        1 => json!({"kind":"artifact","artifact":art}),
        3 => {
            json!({"kind":"diff","repository":"/projects/a","base":"1234567890","head":"abcdef1234"})
        }
        _ => json!({"kind":"file","computer":"local","path":format!("/documents/review-{n}.md")}),
    };
    c.execute("INSERT INTO review(review_id,agent_id,opened_by_kind,subject_kind,subject_json,created_at_ms,updated_at_ms) VALUES(?1,?2,'user',?3,?4,?5,?5)",params![format!("rev_{n:02}"),owner,subject["kind"].as_str().unwrap(),subject.to_string(),time]).unwrap();
}

fn page(store: &AlfonsoCoreStore, method: &str, params: Value) -> Value {
    dispatch(method, params, store, true).unwrap()
}
fn ids(page: &Value, method: &str) -> Vec<String> {
    let (key, id) = if method == OP_ARTIFACT_LIST {
        ("items", "artifact_id")
    } else {
        ("reviews", "id")
    };
    page[key]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row[id].as_str().unwrap().to_string())
        .collect()
}
fn expected(method: &str, ns: &[usize]) -> Vec<String> {
    ns.iter()
        .map(|n| {
            if method == OP_ARTIFACT_LIST {
                format!("art_{n:016x}")
            } else {
                format!("rev_{n:02}")
            }
        })
        .collect()
}

/// A sealed file artifact `n` whose bytes are numbered `bytes`: two files with
/// the same number hold the same bytes.
fn insert_file(c: &Connection, n: usize, owner: &str, project: Option<&str>, time: i64, bytes: u8) {
    let digest = format!("{bytes:064x}");
    c.execute("INSERT OR IGNORE INTO artifact_blob(digest,byte_count,refcount,created_at) VALUES(?1,10,1,0)", [&digest]).unwrap();
    c.execute("INSERT INTO artifact(artifact_id,owner_agent_id,project_id,title,mime,kind,sealed,digest,byte_count,created_at,sealed_at) VALUES(?1,?2,?3,?4,'text/html','file',1,?5,10,?6,?6)",
        params![format!("art_{n:016x}"), owner, project, format!("File {n}"), digest, time]).unwrap();
}

fn art(n: usize) -> String {
    format!("art_{n:016x}")
}

fn bundle_manifest(c: &Connection, n: usize) {
    c.execute("INSERT INTO page_bundle(bundle_id,harness,session,entry,agent_id,file_set_digest,created_at_ms,last_returned_at_ms) VALUES(?1,'opencode','ses','index.html','agent_aaaaaaaa','d',1,1)", [art(n)]).unwrap();
}

fn bundle_member(c: &Connection, bundle: usize, n: usize) {
    c.execute(
        "INSERT INTO page_bundle_file(bundle_id,path,artifact_id) VALUES(?1,?2,?2)",
        [art(bundle), art(n)],
    )
    .unwrap();
}

/// Mark artifact `n` as a review round's snapshot. Only the round row matters
/// to the list, so foreign keys are off and the review row is not needed.
fn review_snapshot(c: &Connection, n: usize) {
    c.execute_batch("PRAGMA foreign_keys=OFF").unwrap();
    c.execute("INSERT INTO review_round(review_id,number,version,sender_kind,created_at_ms,snapshot_artifact_id) VALUES(?1,1,'v','agent',1,?2)", [format!("rev_snap_{n}"), art(n)]).unwrap();
}

/// Attach artifact `n` to `ask`. Only the attachment row matters to the list,
/// so foreign keys are off and the ask row itself is not needed.
fn attach(c: &Connection, ask: &str, n: usize) {
    c.execute_batch("PRAGMA foreign_keys=OFF").unwrap();
    c.execute("INSERT INTO ask_artifact(request_id,ordinal,artifact_id) VALUES(?1,(SELECT COUNT(*) FROM ask_artifact WHERE request_id=?1),?2)", [ask, &art(n)]).unwrap();
}

fn origins(page: &Value) -> Vec<(String, String)> {
    page["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| {
            (
                row["artifact_id"].as_str().unwrap().to_string(),
                row["origin"].as_str().unwrap().to_string(),
            )
        })
        .collect()
}

/// Every row of the artifact list, read `limit` rows at a time.
fn every_page(store: &AlfonsoCoreStore, params: Value, limit: usize) -> Vec<String> {
    let mut ids = Vec::new();
    let mut cursor = Value::Null;
    loop {
        let mut request = params.clone();
        request["limit"] = json!(limit);
        if !cursor.is_null() {
            request["cursor"] = cursor;
        }
        let page = page(store, OP_ARTIFACT_LIST, request);
        ids.extend(ids_of(&page));
        cursor = page["nextCursor"].clone();
        if cursor.is_null() {
            return ids;
        }
    }
}

fn ids_of(page: &Value) -> Vec<String> {
    ids(page, OP_ARTIFACT_LIST)
}

#[test]
fn artifact_origins_follow_their_precedence_and_the_default_list_hides_copies() {
    let (store, c) = fixture();
    for n in 10..=14 {
        insert_file(
            &c,
            n,
            "agent_aaaaaaaa",
            Some("project-a"),
            990 + n as i64,
            n as u8,
        );
    }
    // Each artifact also matches every origin below its own, so the first
    // match must win.
    bundle_manifest(&c, 10);
    bundle_member(&c, 10, 10);
    bundle_member(&c, 10, 11);
    for n in 10..=12 {
        review_snapshot(&c, n);
    }
    for n in 10..=13 {
        attach(&c, "ask_origin", n);
    }
    let all = page(&store, OP_ARTIFACT_LIST, json!({"include":"all"}));
    let want = [
        (14, "published"),
        (13, "ask_attachment"),
        (12, "review_snapshot"),
        (11, "bundle_member"),
        (10, "page_bundle"),
        (3, "published"),
        (2, "published"),
        (4, "published"),
        (1, "published"),
    ];
    assert_eq!(
        origins(&all),
        want.map(|(n, origin)| (art(n), origin.to_string()))
    );
    assert_eq!(
        ids_of(&page(&store, OP_ARTIFACT_LIST, json!({}))),
        expected(OP_ARTIFACT_LIST, &[14, 13, 3, 2, 4, 1])
    );
    assert_eq!(
        page(&store, OP_ARTIFACT_LIST, json!({}))["items"][1]["copies"],
        json!([{"artifactId": art(13), "askId": "ask_origin"}])
    );
}

#[test]
fn artifact_copies_collapse_to_their_newest_copy_across_pages_and_filters() {
    let (store, c) = fixture();
    // One file published once and attached to three asks over time, then
    // copied into a page bundle.
    insert_file(&c, 20, "agent_aaaaaaaa", Some("project-a"), 1000, 7);
    insert_file(&c, 21, "agent_aaaaaaaa", Some("project-a"), 1100, 7);
    attach(&c, "ask_1", 21);
    attach(&c, "ask_2", 21);
    insert_file(&c, 22, "agent_aaaaaaaa", None, 1200, 7);
    attach(&c, "ask_3", 22);
    insert_file(&c, 23, "agent_aaaaaaaa", None, 1300, 7);
    bundle_manifest(&c, 30);
    bundle_member(&c, 30, 23);
    // The same bytes from another agent, and other bytes from the same one.
    insert_file(&c, 24, "agent_bbbbbbbb", Some("project-b"), 1050, 7);
    insert_file(&c, 25, "agent_aaaaaaaa", Some("project-a"), 1150, 8);

    let first = page(&store, OP_ARTIFACT_LIST, json!({}));
    assert_eq!(
        ids_of(&first),
        expected(OP_ARTIFACT_LIST, &[22, 25, 24, 3, 2, 4, 1])
    );
    assert_eq!(first["items"][0]["origin"], "ask_attachment");
    assert_eq!(
        first["items"][0]["copies"],
        json!([
            {"artifactId": art(22), "askId": "ask_3"},
            {"artifactId": art(21), "askId": "ask_1"},
            {"artifactId": art(21), "askId": "ask_2"},
            {"artifactId": art(20)},
        ])
    );
    assert_eq!(
        first["items"][2]["copies"],
        json!([{"artifactId": art(24)}])
    );
    for limit in 1..=4 {
        assert_eq!(
            every_page(&store, json!({}), limit),
            ids_of(&first),
            "limit {limit}"
        );
    }

    let all = page(&store, OP_ARTIFACT_LIST, json!({"include":"all"}));
    assert_eq!(
        ids_of(&all),
        expected(OP_ARTIFACT_LIST, &[23, 25, 24, 3, 2, 4, 1])
    );
    assert_eq!(all["items"][0]["origin"], "bundle_member");
    assert_eq!(all["items"][0]["copies"].as_array().unwrap().len(), 5);
    for limit in 1..=4 {
        assert_eq!(
            every_page(&store, json!({"include":"all"}), limit),
            ids_of(&all)
        );
    }

    // A filter collapses only the copies it shows: the project filter leaves
    // out the projectless copies, so its row is the newest copy in project-a.
    for (filter, want) in [
        (json!({"projectId":"project-a"}), vec![25, 21, 3, 1]),
        (json!({"agentId":"agent_bbbbbbbb"}), vec![24, 2]),
        (json!({"workspaceId":"workspace-b"}), vec![24, 2]),
        (json!({"workspaceId":"workspace-a"}), vec![22, 25, 3, 4, 1]),
        (json!({"agentId":"agent_aaaaaaaa"}), vec![22, 25, 3, 1]),
    ] {
        assert_eq!(
            ids_of(&page(&store, OP_ARTIFACT_LIST, filter.clone())),
            expected(OP_ARTIFACT_LIST, &want),
            "{filter}"
        );
        for limit in 1..=3 {
            assert_eq!(
                every_page(&store, filter.clone(), limit),
                expected(OP_ARTIFACT_LIST, &want),
                "{filter} limit {limit}"
            );
        }
    }
    let project = page(&store, OP_ARTIFACT_LIST, json!({"projectId":"project-a"}));
    assert_eq!(
        project["items"][1]["copies"],
        json!([
            {"artifactId": art(21), "askId": "ask_1"},
            {"artifactId": art(21), "askId": "ask_2"},
            {"artifactId": art(20)},
        ])
    );

    // A cursor continues only the listing it came from.
    let default = page(&store, OP_ARTIFACT_LIST, json!({"limit":1}));
    let everything = page(&store, OP_ARTIFACT_LIST, json!({"limit":1,"include":"all"}));
    for params in [
        json!({"cursor":default["nextCursor"],"include":"all"}),
        json!({"cursor":everything["nextCursor"]}),
    ] {
        assert_eq!(
            dispatch(OP_ARTIFACT_LIST, params, &store, true)
                .unwrap_err()
                .code,
            "invalid_cursor"
        );
    }
    for (method, params) in [
        (OP_ARTIFACT_LIST, json!({"include":"hidden"})),
        (OP_REVIEW_LIST, json!({"include":"all"})),
    ] {
        assert_eq!(
            dispatch(method, params, &store, true).unwrap_err().code,
            "invalid_request"
        );
    }
}

#[test]
fn content_lists_order_across_agents_and_cursor_survives_new_arrivals() {
    for method in [OP_ARTIFACT_LIST, OP_REVIEW_LIST] {
        let (store, c) = fixture();
        let first = page(&store, method, json!({"limit":2}));
        assert_eq!(ids(&first, method), expected(method, &[3, 2]));
        insert_content(&c, 5, "agent_bbbbbbbb", Some("project-b"), 300);
        insert_content(&c, 6, "agent_bbbbbbbb", Some("project-b"), 200);
        let second = page(
            &store,
            method,
            json!({"limit":2,"cursor":first["nextCursor"]}),
        );
        assert_eq!(ids(&second, method), expected(method, &[4, 1]));
        assert!(second["nextCursor"].is_null());
        assert_eq!(
            ids(&page(&store, method, json!({})), method),
            expected(method, &[5, 6, 3, 2, 4, 1])
        );
    }
}

#[test]
fn content_lists_filters_use_placement_and_cursor_is_bound_to_scope() {
    let (store, _) = fixture();
    for method in [OP_ARTIFACT_LIST, OP_REVIEW_LIST] {
        for (filter, want) in [
            (json!({"workspaceId":"workspace-a"}), vec![3, 4, 1]),
            (json!({"workspaceId":"workspace-b"}), vec![2]),
            (json!({"workspaceId":"stale-workspace"}), vec![]),
            (json!({"projectId":"project-a"}), vec![3, 1]),
            (json!({"agentId":"agent_bbbbbbbb"}), vec![2]),
            (
                json!({"workspaceId":"workspace-a","projectId":"project-a","agentId":"agent_aaaaaaaa"}),
                vec![3, 1],
            ),
            (
                json!({"workspaceId":"workspace-b","projectId":"project-a"}),
                vec![],
            ),
            (json!({"agentId":"unknown"}), vec![]),
        ] {
            assert_eq!(
                ids(&page(&store, method, filter), method),
                expected(method, &want)
            );
        }
        let first = page(&store, method, json!({"limit":1}));
        for params in [
            json!({"cursor":first["nextCursor"],"agentId":"agent_aaaaaaaa"}),
            json!({"cursor":"garbage"}),
            json!({"limit":0}),
            json!({"limit":201}),
            json!({"agentId":" "}),
            json!({"offset":2}),
        ] {
            assert!(dispatch(method, params, &store, true).is_err());
        }
        let other = if method == OP_ARTIFACT_LIST {
            OP_REVIEW_LIST
        } else {
            OP_ARTIFACT_LIST
        };
        assert_eq!(
            dispatch(other, json!({"cursor":first["nextCursor"]}), &store, true)
                .unwrap_err()
                .code,
            "invalid_cursor"
        );
    }
}

#[test]
fn ask_attachment_review_subject_carries_artifact_metadata_without_a_joined_list_item() {
    let (store, c) = fixture();
    let artifact = art(11);
    insert_file(&c, 11, "agent_aaaaaaaa", Some("project-a"), 101, 11);
    attach(&c, "ask_document", 11);
    let subject = json!({"kind":"artifact","artifact":artifact,"ask":"ask_document"});
    c.execute(
        "UPDATE review SET subject_json=?1 WHERE review_id='rev_01'",
        [subject.to_string()],
    )
    .unwrap();
    c.execute(
        "INSERT INTO review_round(review_id,number,version,sender_kind,created_at_ms,snapshot_artifact_id) VALUES('rev_01',1,'v','user',101,?1)",
        [&artifact],
    )
    .unwrap();
    assert!(!ids(&page(&store, OP_ARTIFACT_LIST, json!({})), OP_ARTIFACT_LIST).contains(&artifact));

    let read_subject = || {
        page(&store, OP_REVIEW_LIST, json!({}))["reviews"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["id"] == "rev_01")
            .unwrap()["subject"]
            .clone()
    };
    let served = read_subject();
    assert_eq!(served["mime"], "text/html");
    assert_eq!(served["byte_count"], 10);
    assert_eq!(served["ask"], "ask_document");

    // The current schema requires a nonblank MIME. Simulate a row without one.
    c.pragma_update(None, "ignore_check_constraints", true)
        .unwrap();
    c.execute(
        "UPDATE artifact SET mime='' WHERE artifact_id=?1",
        [&artifact],
    )
    .unwrap();
    c.pragma_update(None, "ignore_check_constraints", false)
        .unwrap();
    let served = read_subject();
    assert!(served.get("mime").is_none());
    assert_eq!(served["byte_count"], 10);
}

#[test]
fn content_lists_desktop_samples_match_served_pages() {
    let (store, _) = fixture();
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/content-list-for-user-v1");
    let mut checked = 0;
    for entry in std::fs::read_dir(root).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().and_then(|e| e.to_str()) != Some("json") {
            continue;
        }
        let sample: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        let request = &sample["request"];
        let method = request["method"].as_str().unwrap();
        let operator = sample["caller"] == "operator";
        let actual = match dispatch(method, request["params"].clone(), &store, operator) {
            Ok(value) => json!({"result":value}),
            Err(error) => json!({"error":{"code":error.code,"message":error.message}}),
        };
        assert_eq!(actual, sample["reply"], "{}", path.display());
        checked += 1;
    }
    assert_eq!(checked, 14, "every desktop sample must be exercised");
}

#[test]
fn content_lists_default_and_maximum_page_sizes_are_bounded() {
    let (store, c) = fixture();
    for n in 5..=205 {
        insert_content(&c, n, "agent_aaaaaaaa", Some("project-a"), n as i64 + 1000);
    }
    for method in [OP_ARTIFACT_LIST, OP_REVIEW_LIST] {
        let default = page(&store, method, json!({}));
        assert_eq!(ids(&default, method).len(), 50);
        assert_eq!(ids(&default, method)[0], expected(method, &[205])[0]);
        let maximum = page(&store, method, json!({"limit":200}));
        assert_eq!(ids(&maximum, method).len(), 200);
        let tail = page(
            &store,
            method,
            json!({"limit":200,"cursor":maximum["nextCursor"]}),
        );
        assert_eq!(ids(&tail, method), expected(method, &[5, 3, 2, 4, 1]));
        assert!(tail["nextCursor"].is_null());
    }
}

#[test]
fn content_lists_preserve_stamped_artifact_projects_and_current_review_placement() {
    let (store, c) = fixture();
    c.execute(
        "UPDATE agent SET project_id='project-b' WHERE agent_id='agent_aaaaaaaa'",
        [],
    )
    .unwrap();
    assert_eq!(
        ids(
            &page(
                &store,
                OP_ARTIFACT_LIST,
                json!({"workspaceId":"workspace-a"})
            ),
            OP_ARTIFACT_LIST
        ),
        expected(OP_ARTIFACT_LIST, &[3, 4, 1])
    );
    let reviews = page(&store, OP_REVIEW_LIST, json!({"workspaceId":"workspace-b"}));
    assert_eq!(
        ids(&reviews, OP_REVIEW_LIST),
        expected(OP_REVIEW_LIST, &[3, 2, 1])
    );
    assert_eq!(
        reviews["reviews"][0]["projectRoots"],
        json!(["/projects/b"])
    );
    let artifacts = page(&store, OP_ARTIFACT_LIST, json!({"projectId":"project-a"}));
    assert_eq!(
        artifacts["items"][0]["projectRoots"],
        json!(["/projects/a", "/projects/a-extra"])
    );
}

#[test]
fn content_lists_review_summary_fields_match_existing_reader() {
    let (store, c) = fixture();
    c.execute_batch("INSERT INTO review_round(review_id,number,version,sender_kind,created_at_ms) VALUES('rev_03',1,'abcdef1234','user',200);
        INSERT INTO review_note(review_id,note_id,seq,round,author_kind,kind,text,created_at_ms) VALUES('rev_03','n1',1,1,'user','comment','Check the heading',201);
        INSERT INTO review_reply(review_id,reply_id,note_id,author_kind,author_id,text,created_at_ms) VALUES('rev_03','r1','n1','agent','agent_aaaaaaaa','Done',202);").unwrap();
    let fleet = page(&store, OP_REVIEW_LIST, json!({"agentId":"agent_aaaaaaaa"}));
    let old = crate::reviews::dispatch(
        "review.list",
        &json!({"agent":"agent_aaaaaaaa"}),
        &store,
        1000,
    )
    .unwrap();
    for (actual, previous) in fleet["reviews"]
        .as_array()
        .unwrap()
        .iter()
        .zip(old["reviews"].as_array().unwrap())
    {
        for (key, value) in previous.as_object().unwrap() {
            assert_eq!(&actual[key], value, "{key}");
        }
    }
    assert_eq!(fleet["reviews"][0]["notes"], 1);
    assert_eq!(fleet["reviews"][0]["agentReplies"], 1);
    c.execute(
        "DELETE FROM artifact WHERE artifact_id='art_0000000000000001'",
        [],
    )
    .unwrap();
    assert_eq!(
        dispatch(OP_REVIEW_LIST, json!({}), &store, true)
            .unwrap_err()
            .code,
        "invalid_subject"
    );
}
