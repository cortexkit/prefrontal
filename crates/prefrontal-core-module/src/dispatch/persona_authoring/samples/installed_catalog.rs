//! New, fork, edit and delete against the packages a real computer has
//! installed, on an empty store. Fixtures alone could pass while the editor
//! refuses every installed persona.

use std::path::Path;

use prefrontal_core_module::persona_selection_test_support::catalog_fixture;
use serde_json::{json, Value};

use super::{capture_routes, DELETE, LIST, READ, SAVE};

/// `INSTALLED_CATALOG` is a folder with `closure.json` (the active install
/// generation's package list) and copies of the store's `catalog-blobs` and
/// `github-skills` folders. It writes every request and reply to
/// `replies.json` in that folder's `out`.
#[tokio::test]
#[ignore = "needs INSTALLED_CATALOG, a copy of a real computer's installed packages"]
async fn every_installed_persona_can_be_forked_changed_edited_and_deleted() {
    let source = std::path::PathBuf::from(std::env::var_os("INSTALLED_CATALOG").unwrap());
    let (handler, root) = crate::bind_identity_tests::initialized_handler_at();
    let state = handler.state().unwrap();
    for folder in ["catalog-blobs", "github-skills"] {
        copy(&source.join(folder), &root.join(format!("store.{folder}")));
    }
    let mut closure: Vec<Value> =
        serde_json::from_slice(&std::fs::read(source.join("closure.json")).unwrap()).unwrap();
    for pin in &mut closure {
        // The test catalog locks only packages with an installation id.
        pin["incarnation"] = json!("41".repeat(16));
    }
    let catalog = catalog_fixture(&state.manager, &root);
    catalog.publish(3, &closure).await;
    let (mut capture, _) = capture_routes(&handler).await;
    let mut failures = Vec::new();

    let listed = capture
        .try_call("agent.configuration", json!({"newPersona":true}))
        .await;
    let listed = expect(&mut failures, "list for a new persona", listed);
    let offered = |listed: &Value, field: &str, key: &str, name: &str| -> Vec<Value> {
        listed["other"][field]
            .as_array()
            .into_iter()
            .flatten()
            .map(|row| {
                let mut entry = json!({name: row[key], "need":"optional"});
                if row["pin"]["commit"].is_string() {
                    entry["commit"] = row["pin"]["commit"].clone();
                    entry["content_sha256"] = row["pin"]["content_sha256"].clone();
                }
                if field != "flows" {
                    entry["delivery"] = json!("search");
                }
                entry
            })
            .collect()
    };
    // What the page offers to add, all of it. What a base already brings isn't
    // offered, and a base's mandatory entry can't be added again as optional.
    let everything_offered = |listed: &Value| {
        json!({
            "capabilities": offered(listed, "capabilities", "tag", "capability"),
            "flows": offered(listed, "flows", "package", "flow"),
            "skills": offered(listed, "skills", "id", "skill"),
        })
    };
    let everything = everything_offered(&listed);

    let bases = [
        None,
        Some("@cortexkit/persona-base"),
        Some("@cortexkit/persona-swe-head"),
    ];
    for (index, base) in bases.into_iter().enumerate() {
        let mut added = everything.clone();
        if let Some(base) = base {
            let on_base = capture
                .try_call(
                    "agent.configuration",
                    json!({"newPersona":true, "extends":base}),
                )
                .await;
            let label = format!("list for a new persona on {base}");
            let on_base = expect(&mut failures, &label, on_base);
            if !on_base["capabilities"]
                .as_array()
                .is_some_and(|rows| rows.len() > 5)
            {
                failures.push(format!("{label}: inherits too little"));
            }
            added = everything_offered(&on_base);
        }
        let mut params = json!({"request_key":format!("new-{index}"), "slug":format!("new-{index}"),
            "title":"Trial", "summary":"A trial persona.", "prompt":"You try things out.\n", "options":[],
            "capabilities":added["capabilities"], "flows":added["flows"], "skills":added["skills"]});
        if let Some(base) = base {
            params["extends"] = json!(base);
        }
        let label = format!("new on {}", base.unwrap_or("nothing"));
        let saved = capture.try_call(SAVE, params).await;
        let saved = expect(&mut failures, &label, saved);
        edit_and_delete(&mut capture, &mut failures, &label, &saved).await;
    }

    for persona in closure.iter().filter(|pin| pin["kind"] == "persona") {
        let (name, version) = (&persona["name"], &persona["version"]);
        let label = name.as_str().unwrap().to_owned();
        let slug = label.rsplit('/').next().unwrap().to_owned();
        let original = capture
            .try_call(READ, json!({"name":name, "version":version}))
            .await;
        let original = expect(&mut failures, &format!("read {label}"), original);
        let page = capture
            .try_call("agent.configuration", json!({"personaId":name}))
            .await;
        let page = expect(&mut failures, &format!("lists of {label}"), page);
        if page["persona"]["version"] != *version {
            failures.push(format!("lists of {label}: {}", page["persona"]));
        }
        let exact = capture
            .try_call(
                SAVE,
                json!({"request_key":format!("copy-{slug}"), "slug":format!("copy-{slug}"),
                    "from":{"name":name, "version":version}}),
            )
            .await;
        let exact = expect(&mut failures, &format!("copy {label}"), exact);
        edit_and_delete(
            &mut capture,
            &mut failures,
            &format!("copy of {label}"),
            &exact,
        )
        .await;
        let mut changed = json!({"request_key":format!("fork-{slug}"), "slug":format!("fork-{slug}"),
            "from":{"name":name, "version":version}, "title":"My version", "summary":"My own version.",
            "prompt":format!("{}\nOne more rule.\n", original["prompt"].as_str().unwrap_or_default()),
            "body":original["body"], "requires":original["requires"]});
        for skill in everything["skills"].as_array().unwrap() {
            let skills = changed["body"]["skills"].as_array_mut().unwrap();
            if !skills.iter().any(|own| own["skill"] == skill["skill"]) {
                skills.push(skill.clone());
            }
        }
        let forked = capture.try_call(SAVE, changed).await;
        let forked = expect(&mut failures, &format!("fork {label} with changes"), forked);
        edit_and_delete(
            &mut capture,
            &mut failures,
            &format!("fork of {label}"),
            &forked,
        )
        .await;
    }
    let left = capture.try_call(LIST, json!({})).await;
    let left = expect(&mut failures, "list", left);
    if left["personas"] != json!([]) {
        failures.push(format!("personas left after every delete: {left}"));
    }

    let out = source.join("out");
    std::fs::create_dir_all(&out).unwrap();
    std::fs::write(
        out.join("replies.json"),
        serde_json::to_vec_pretty(&capture.log).unwrap(),
    )
    .unwrap();
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// Reads a saved version, saves one change on it and deletes both versions.
async fn edit_and_delete(
    capture: &mut super::Capture,
    failures: &mut Vec<String>,
    label: &str,
    saved: &Value,
) {
    if saved.is_null() {
        return;
    }
    let read = capture
        .try_call(READ, json!({"digest":saved["digest"]}))
        .await;
    let read = expect(failures, &format!("read {label}"), read);
    let edited = capture
        .try_call(
            SAVE,
            json!({"request_key":format!("edit-{label}"), "digest":saved["digest"], "title":"Edited",
                "summary":read["summary"], "prompt":read["prompt"], "body":read["body"], "requires":read["requires"]}),
        )
        .await;
    let edited = expect(failures, &format!("edit {label}"), edited);
    for version in [&edited, saved] {
        if version.is_null() {
            continue;
        }
        let deleted = capture
            .try_call(
                DELETE,
                json!({"request_key":format!("delete-{}", version["digest"]), "digest":version["digest"]}),
            )
            .await;
        expect(failures, &format!("delete {label}"), deleted);
    }
}

fn expect(failures: &mut Vec<String>, label: &str, reply: Value) -> Value {
    if reply["result"].is_null() {
        failures.push(format!("{label}: {reply}"));
    }
    reply["result"].clone()
}

fn copy(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap().flatten() {
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}
