use super::*;

const UPDATE_INCARNATION: &str = "update-check-installed";

fn persona_version(name: &str, version: &str, mut body: Value, prompt: &[u8]) -> TestPackage {
    if body.get("prompt").is_none() {
        body["prompt"] = json!(PROMPT);
    }
    for field in ["capabilities", "flows", "skills"] {
        if body.get(field).is_none() {
            body[field] = json!([]);
        }
    }
    pack_version(
        PackageKind::Persona,
        name,
        version,
        body,
        &[(PROMPT, prompt)],
    )
}

fn skill_version(name: &str, version: &str, text: &[u8]) -> TestPackage {
    pack_version(
        PackageKind::Skill,
        name,
        version,
        json!({"entry": "SKILL.md", "audience": "developer", "scripts": []}),
        &[("SKILL.md", text)],
    )
}

fn role_version(name: &str, version: &str, capabilities: Value, prompt: &[u8]) -> TestPackage {
    pack_version(
        PackageKind::Role,
        name,
        version,
        json!({
            "prompt": PROMPT,
            "implements": "prefrontal/worker.swe@1",
            "capabilities": capabilities,
        }),
        &[(PROMPT, prompt)],
    )
}

fn edit_manifest(package: &TestPackage, edit: impl FnOnce(&mut Value)) -> TestPackage {
    let mut manifest: Value =
        serde_json::from_slice(&package.blobs[&package.pin.manifest_sha256]).unwrap();
    edit(&mut manifest);
    let manifest = serde_json::to_vec(&manifest).unwrap();
    let files = crate::catalog_skill::read_ustar(&package.blobs[&package.pin.archive_sha256])
        .unwrap()
        .into_iter()
        .filter(|(path, _)| path != "ck.json")
        .map(|(path, bytes)| (path.to_owned(), bytes.to_vec()))
        .collect::<BTreeMap<_, _>>();
    let mut members = vec![("ck.json", manifest.as_slice())];
    members.extend(
        files
            .iter()
            .map(|(path, bytes)| (path.as_str(), bytes.as_slice())),
    );
    let archive = tar(&members);
    pinned(
        &package.pin.name,
        &package.pin.version,
        package.pin.kind.clone(),
        manifest,
        archive,
    )
}

fn empty_install(wire: &FixtureWire) {
    *wire.reply.lock().unwrap() = json!({
        "generation": 1,
        "locked": [],
        "active": Value::Null,
        "ready": [],
    });
}

fn installed_pin(package: &TestPackage, root: bool) -> CatalogPin {
    CatalogPin {
        incarnation: Some(UPDATE_INCARNATION.into()),
        root,
        ..package.pin.clone()
    }
}

fn answer_installed(wire: &FixtureWire, old: &TestPackage, installed_dependencies: &[TestPackage]) {
    let mut closure = vec![installed_pin(old, true)];
    closure.extend(
        installed_dependencies
            .iter()
            .map(|package| installed_pin(package, false)),
    );
    let locked = closure
        .iter()
        .map(|pin| json!({"name": pin.name, "incarnation": pin.incarnation}))
        .collect::<Vec<_>>();
    *wire.reply.lock().unwrap() = json!({
        "generation": 1,
        "locked": locked,
        "active": {
            "target": "install",
            "generation_id": "installed-before-update",
            "state": "active",
            "pin_digest": "d".repeat(64),
            "closure": closure,
            "pinned_status": [],
        },
        "ready": [],
    });
}

async fn update_reply_with_dependencies(
    old: &TestPackage,
    new: &TestPackage,
    installed_dependencies: &[TestPackage],
) -> Value {
    let scratch = root();
    let packages = std::iter::once(old)
        .chain(std::iter::once(new))
        .chain(installed_dependencies.iter())
        .cloned()
        .collect::<Vec<_>>();
    let (reader, wire) = check_reader(scratch.path(), &packages);
    answer_installed(&wire, old, installed_dependencies);
    check(&reader, &[new.pin.clone()], &[new.pin.name.as_str()]).await
}

async fn update_reply(old: &TestPackage, new: &TestPackage) -> Value {
    update_reply_with_dependencies(old, new, &[]).await
}

/// The single `package_asks` entry a check that updates only `new` must carry.
fn one_entry(new: &TestPackage, asks: bool) -> Value {
    json!([{"package": new.pin.name, "version": new.pin.version, "asks": asks}])
}

async fn expect_update_asks(old: &TestPackage, new: &TestPackage, expected: bool) {
    let reply = update_reply(old, new).await;
    assert_eq!(reply["ok"], true, "{reply}");
    assert_eq!(reply["package_asks"], one_entry(new, expected), "{reply}");
    assert!(reply.get("asks").is_none(), "{reply}");
}

#[tokio::test]
async fn new_install_keeps_the_existing_reply_shape() {
    let package = skill_version("@example/new-skill", "1.0.0", b"# New skill\n");
    let scratch = root();
    let (reader, wire) = check_reader(scratch.path(), std::slice::from_ref(&package));
    empty_install(&wire);
    let reply = check(
        &reader,
        &[package.pin.clone()],
        &[package.pin.name.as_str()],
    )
    .await;
    assert_eq!(reply["ok"], true, "{reply}");
    assert!(reply.get("package_asks").is_none(), "{reply}");
    assert!(reply.get("asks").is_none(), "{reply}");
}

#[tokio::test]
async fn package_asks_has_one_entry_per_updated_package_only() {
    let quiet_old = skill_version("@example/quiet", "1.0.0", b"Old instructions");
    let quiet_new = skill_version("@example/quiet", "1.1.0", b"New instructions");
    let loud_old = role_version(
        "@example/loud",
        "1.0.0",
        json!(["code.read/v1", "code.edit/v1"]),
        b"Prompt",
    );
    let loud_new = role_version(
        "@example/loud",
        "1.1.0",
        json!(["code.read/v1", "code.edit/v1", "shell.exec/v1"]),
        b"Prompt",
    );
    let same = skill_version("@example/same", "1.0.0", b"Same instructions");
    let fresh = skill_version("@example/fresh", "1.0.0", b"Fresh instructions");
    let kept = skill_version("@example/kept", "1.0.0", b"Kept instructions");
    let kept_newer = skill_version("@example/kept", "2.0.0", b"Kept instructions");
    let packages = [
        quiet_old.clone(),
        quiet_new.clone(),
        loud_old.clone(),
        loud_new.clone(),
        same.clone(),
        fresh.clone(),
        kept.clone(),
        kept_newer.clone(),
    ];
    let scratch = root();
    let (reader, wire) = check_reader(scratch.path(), &packages);
    // `kept` differs from the installed copy but is only present in this
    // check, so it is not an update this check decides.
    answer_installed(&wire, &quiet_old, &[loud_old, same.clone(), kept]);
    let request_pin = |package: &TestPackage, status: &str| {
        let mut pin = serde_json::to_value(&package.pin).unwrap();
        pin["root"] = json!(status == "added");
        pin["status"] = json!(status);
        pin
    };
    let reply = check_params(
        &reader,
        json!({"plan_id": "plan:persona-test", "packages": [
            request_pin(&quiet_new, "added"),
            request_pin(&loud_new, "added"),
            request_pin(&same, "added"),
            request_pin(&fresh, "added"),
            request_pin(&kept_newer, "present"),
        ]}),
    )
    .await;
    assert_eq!(reply["ok"], true, "{reply}");
    assert_eq!(
        reply["package_asks"],
        json!([
            {"package": "@example/loud", "version": "1.1.0", "asks": true},
            {"package": "@example/quiet", "version": "1.1.0", "asks": false},
        ]),
        "{reply}"
    );
    assert!(reply.get("asks").is_none(), "{reply}");
}

#[tokio::test]
async fn identical_releases_only_omit_package_asks() {
    let same = skill_version("@example/same", "1.0.0", b"Same instructions");
    let scratch = root();
    let (reader, wire) = check_reader(scratch.path(), std::slice::from_ref(&same));
    answer_installed(&wire, &same, &[]);
    let reply = check(&reader, &[same.pin.clone()], &[same.pin.name.as_str()]).await;
    assert_eq!(reply["ok"], true, "{reply}");
    assert!(reply.get("package_asks").is_none(), "{reply}");
}

#[tokio::test]
async fn name_installed_twice_asks_once() {
    let name = "@example/skill";
    let old = skill_version(name, "1.0.0", b"Old instructions");
    let older = skill_version(name, "0.9.0", b"Older instructions");
    let new = skill_version(name, "1.1.0", b"New instructions");
    let scratch = root();
    let packages = [old.clone(), older.clone(), new.clone()];
    let (reader, wire) = check_reader(scratch.path(), &packages);
    answer_installed(&wire, &old, &[older]);
    let reply = check(&reader, &[new.pin.clone()], &[name]).await;
    assert_eq!(reply["ok"], true, "{reply}");
    assert_eq!(reply["package_asks"], one_entry(&new, true), "{reply}");
}

#[tokio::test]
async fn persona_text_title_summary_removals_and_weaker_needs_do_not_ask() {
    let name = "@example/persona";
    let old = persona_version(
        name,
        "1.0.0",
        json!({"capabilities": [
            {"capability": "code.read/v1", "need": "mandatory"},
            {"capability": "code.edit/v1", "need": "recommended", "delivery": "direct"},
        ]}),
        b"Old prompt",
    );
    let old = edit_manifest(&old, |manifest| {
        manifest["title"] = json!("Old title");
        manifest["summary"] = json!("Old summary");
    });
    let new = persona_version(
        name,
        "1.1.0",
        json!({"capabilities": [
            {"capability": "code.read/v1", "need": "recommended", "delivery": "direct"},
        ]}),
        b"New prompt and guide text",
    );
    let new = edit_manifest(&new, |manifest| {
        manifest["title"] = json!("New title");
        manifest["summary"] = json!("New summary");
    });
    expect_update_asks(&old, &new, false).await;
}

#[tokio::test]
async fn persona_added_capability_flow_and_prefrontal_tool_ask() {
    let name = "@example/persona";
    let old = persona_version(name, "1.0.0", json!({}), b"Prompt");
    let capability = persona_version(
        name,
        "1.1.0",
        json!({"capabilities": [
            {"capability": "code.read/v1", "need": "optional", "delivery": "direct"},
        ]}),
        b"Prompt",
    );
    expect_update_asks(&old, &capability, true).await;

    let flow = persona_version(
        name,
        "1.1.0",
        json!({"flows": [{"flow": "@example/flow", "need": "optional"}]}),
        b"Prompt",
    );
    expect_update_asks(&old, &flow, true).await;

    let option_values = |with_tool: bool| {
        json!([
            {"id": "quiet", "title": "Quiet"},
            {"id": "spoken", "title": "Spoken"},
        ])
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .map(|value| {
            if with_tool {
                value["message_tool"] = json!("say");
            }
            value.clone()
        })
        .collect::<Vec<_>>()
    };
    let with_options = |with_tool: bool| {
        persona_version(
            name,
            if with_tool { "1.1.0" } else { "1.0.0" },
            json!({"options": [{
                "id": "replies", "title": "Replies", "default": "quiet",
                "values": option_values(with_tool),
            }]}),
            b"Prompt",
        )
    };
    expect_update_asks(&with_options(false), &with_options(true), true).await;
}

#[tokio::test]
async fn persona_stronger_existing_needs_ask() {
    let name = "@example/persona";
    for (before, before_delivery, after, after_delivery) in [
        ("optional", Some("direct"), "recommended", Some("direct")),
        ("recommended", Some("direct"), "mandatory", None),
    ] {
        let capability = |version, need, delivery| {
            let mut entry = json!({"capability": "code.read/v1", "need": need});
            if let Some(delivery) = delivery {
                entry["delivery"] = json!(delivery);
            }
            persona_version(name, version, json!({"capabilities": [entry]}), b"Prompt")
        };
        expect_update_asks(
            &capability("1.0.0", before, before_delivery),
            &capability("1.1.0", after, after_delivery),
            true,
        )
        .await;
    }

    let flow = |version, need| {
        persona_version(
            name,
            version,
            json!({"flows": [{"flow": "@example/flow", "need": need}]}),
            b"Prompt",
        )
    };
    expect_update_asks(
        &flow("1.0.0", "optional"),
        &flow("1.1.0", "recommended"),
        true,
    )
    .await;
}

#[tokio::test]
async fn persona_new_dependencies_and_ranges_that_need_another_package_ask() {
    let name = "@example/persona";
    let dependency = "@example/dependency";
    let old = persona_version(name, "1.0.0", json!({}), b"Prompt");
    let added = edit_manifest(
        &persona_version(name, "1.1.0", json!({}), b"Prompt"),
        |manifest| {
            manifest["requires"]["packages"][dependency] = json!("^1.0.0");
        },
    );
    expect_update_asks(&old, &added, true).await;

    let ranged = |version, range| {
        edit_manifest(
            &persona_version(name, version, json!({}), b"Prompt"),
            |manifest| {
                manifest["requires"]["packages"][dependency] = json!(range);
            },
        )
    };
    let installed = skill_version(dependency, "1.5.0", b"Installed dependency");
    let first = ranged("1.1.0", "^2.0.0");
    let reply =
        update_reply_with_dependencies(&ranged("1.0.0", "^1.0.0"), &first, &[installed.clone()])
            .await;
    assert_eq!(reply["ok"], true, "{reply}");
    assert_eq!(reply["package_asks"], one_entry(&first, true), "{reply}");

    let second = ranged("1.1.0", ">=1.0.0");
    let reply =
        update_reply_with_dependencies(&ranged("1.0.0", "^1.0.0"), &second, &[installed]).await;
    assert_eq!(reply["ok"], true, "{reply}");
    assert_eq!(reply["package_asks"], one_entry(&second, false), "{reply}");
}

#[tokio::test]
async fn role_added_capabilities_ask_but_prompt_and_removals_do_not() {
    let name = "@example/role";
    let old = role_version(
        name,
        "1.0.0",
        json!(["code.read/v1", "code.edit/v1"]),
        b"Old prompt",
    );
    let added = role_version(
        name,
        "1.1.0",
        json!(["code.read/v1", "code.edit/v1", "shell.exec/v1"]),
        b"Old prompt",
    );
    expect_update_asks(&old, &added, true).await;

    let removed = role_version(
        name,
        "1.2.0",
        json!(["code.read/v1", "code.edit/v1"]),
        b"New prompt",
    );
    expect_update_asks(&added, &removed, false).await;
}

#[tokio::test]
async fn skill_only_new_allowed_tools_ask() {
    let name = "@example/skill";
    let old = skill_version(
        name,
        "1.0.0",
        b"---\nname: Example\ndescription: Old guide\nallowed-tools: Read\n---\nOld instructions\n",
    );
    let added = skill_version(
        name,
        "1.1.0",
        b"---\nname: Example\ndescription: New guide\nallowed-tools: Read Bash\n---\nNew instructions\n",
    );
    expect_update_asks(&old, &added, true).await;

    let removed = skill_version(
        name,
        "1.1.0",
        b"---\nname: Example\ndescription: New guide\n---\nNew instructions\n",
    );
    let removed = edit_manifest(&removed, |manifest| {
        manifest["requires"]["capabilities"] = json!(["code.edit/v1"]);
        manifest["requires"]["packages"]["@example/dependency"] = json!("^1.0.0");
    });
    expect_update_asks(&old, &removed, false).await;
}

#[tokio::test]
async fn unreadable_installed_package_fails_safe() {
    let name = "@example/persona";
    let old = persona_version(name, "1.0.0", json!({}), b"Old prompt");
    let new = persona_version(name, "1.1.0", json!({}), b"New prompt");
    let scratch = root();
    let (reader, wire) = check_reader(scratch.path(), std::slice::from_ref(&new));
    answer_installed(&wire, &old, &[]);
    let reply = check(&reader, &[new.pin.clone()], &[name]).await;
    assert_eq!(reply["ok"], true, "{reply}");
    assert_eq!(reply["package_asks"], one_entry(&new, true), "{reply}");
}

#[tokio::test]
async fn unreadable_install_target_asks_for_every_added_package() {
    // With no installed generation to compare against, an update can't be
    // told from a first install, so both packages get an asking entry.
    let update = skill_version("@example/skill", "1.1.0", b"New instructions");
    let maybe_new = skill_version("@example/other", "1.0.0", b"Other instructions");
    let packages = [update.clone(), maybe_new.clone()];
    let scratch = root();
    let (reader, wire) = check_reader(scratch.path(), &packages);
    for package in &packages {
        for (sha256, bytes) in &package.blobs {
            reader.cache.store(sha256, bytes).unwrap();
        }
    }
    wire.offline.store(true, Ordering::SeqCst);
    let reply = check(
        &reader,
        &[update.pin.clone(), maybe_new.pin.clone()],
        &["@example/skill", "@example/other"],
    )
    .await;
    assert_eq!(reply["ok"], true, "{reply}");
    assert_eq!(
        reply["package_asks"],
        json!([
            {"package": "@example/other", "version": "1.0.0", "asks": true},
            {"package": "@example/skill", "version": "1.1.0", "asks": true},
        ]),
        "{reply}"
    );
}

#[tokio::test]
async fn pending_ready_generation_does_not_replace_the_installed_comparison() {
    let name = "@example/persona";
    let old = persona_version(name, "1.0.0", json!({}), b"Prompt");
    let new = persona_version(
        name,
        "1.1.0",
        json!({"capabilities": [
            {"capability": "code.read/v1", "need": "optional", "delivery": "direct"},
        ]}),
        b"Prompt",
    );
    let scratch = root();
    let packages = [old.clone(), new.clone()];
    let (reader, wire) = check_reader(scratch.path(), &packages);
    answer_installed(&wire, &old, &[]);
    let ready_pin = installed_pin(&new, true);
    wire.reply.lock().unwrap()["ready"] = json!([{
        "target": "install",
        "generation_id": "pending-update",
        "state": "ready",
        "pin_digest": "e".repeat(64),
        "closure": [ready_pin],
        "pinned_status": [],
    }]);
    let reply = check(&reader, &[new.pin.clone()], &[name]).await;
    assert_eq!(reply["ok"], true, "{reply}");
    assert_eq!(reply["package_asks"], one_entry(&new, true), "{reply}");
}

fn recorded(bytes: &[u8]) -> Vec<Value> {
    serde_json::from_slice(bytes).unwrap()
}

fn recorded_reply(records: &[Value], case: &str) -> Value {
    let record = records
        .iter()
        .find(|record| record["case"] == case)
        .unwrap_or_else(|| panic!("missing recorded case {case}"));
    serde_json::from_str(record["reply_bytes"].as_str().unwrap()).unwrap()
}

fn keys(value: &Value) -> BTreeSet<&str> {
    value
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect()
}

#[tokio::test]
async fn ento_recorded_auto_update_shape_distinguishes_false_from_absent() {
    let records = recorded(include_bytes!(
        "../../../../test-vectors/entorhinal-reader-checks/catalog-auto-updates-v1/inventory.json"
    ));
    let automatic = recorded_reply(&records, "terminal-updated-automatically");
    assert!(automatic["result"]["packages"]
        .as_array()
        .unwrap()
        .iter()
        .any(|package| package["updated_automatically"].is_object()));
    let absent = recorded_reply(&records, "terminal-asks-absent");
    assert_eq!(
        absent["result"]["packages"][0]["update"]["manual_reason"],
        "asks"
    );
}

/// Replays Entorhinal's recorded text-consumer check replies: each recorded
/// `package_asks` entry names a package and version from its check request,
/// `asks: false` leads to an automatic offer and anything else to a manual
/// one, and a check reply built here has the same members and entry shape.
#[tokio::test]
async fn ento_recorded_package_asks_replay_matches_the_check_reply() {
    let records = recorded(include_bytes!(
        "../../../../test-vectors/entorhinal-reader-checks/catalog-auto-updates-v1/memory-profile-package-asks.json"
    ));
    let mut recorded_entry_keys = BTreeSet::new();
    for (consumer_case, offer_case, automatic) in [
        ("consumer-automatic", "automatic", true),
        ("consumer-asks-true", "asks-true", false),
        ("consumer-asks-entry-missing", "asks-entry-missing", false),
    ] {
        let record = records
            .iter()
            .find(|record| record["case"] == consumer_case)
            .unwrap();
        let request: Value =
            serde_json::from_str(record["request_bytes"].as_str().unwrap()).unwrap();
        assert_eq!(request["method"], CHECK_OP, "{consumer_case}");
        let result = &recorded_reply(&records, consumer_case)["result"];
        assert_eq!(
            keys(result),
            BTreeSet::from(["card_section", "ok", "package_asks"]),
            "{consumer_case}"
        );
        for entry in result["package_asks"].as_array().unwrap() {
            recorded_entry_keys.extend(keys(entry).into_iter().map(str::to_owned));
            assert!(entry["asks"].is_boolean(), "{consumer_case}");
            assert!(
                request["params"]["packages"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|package| package["name"] == entry["package"]
                        && package["version"] == entry["version"]),
                "{consumer_case}"
            );
        }
        let offer = &recorded_reply(&records, offer_case)["result"]["packages"][0]["update"];
        if automatic {
            assert_eq!(offer["automatic"], true, "{offer_case}");
        } else {
            assert_eq!(offer["manual_reason"], "asks", "{offer_case}");
        }
    }
    assert_eq!(
        recorded_entry_keys,
        BTreeSet::from([
            "asks".to_owned(),
            "package".to_owned(),
            "version".to_owned()
        ])
    );

    let old = skill_version("@example/skill", "1.0.0", b"Old instructions");
    let new = skill_version("@example/skill", "1.1.0", b"New instructions");
    let checked = update_reply(&old, &new).await;
    let recorded = &recorded_reply(&records, "consumer-automatic")["result"];
    assert_eq!(keys(&checked), keys(recorded), "{checked}");
    for entry in checked["package_asks"].as_array().unwrap() {
        assert_eq!(keys(entry), keys(&recorded["package_asks"][0]), "{checked}");
    }
    assert_eq!(checked["package_asks"], one_entry(&new, false), "{checked}");
}
