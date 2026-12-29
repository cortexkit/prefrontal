use super::*;

#[path = "activation_tests.rs"]
mod activation_tests;
#[path = "delegate_tests.rs"]
mod delegate_tests;
#[path = "options_tests.rs"]
mod options_tests;
#[path = "update_check_tests.rs"]
mod update_check;

const PROMPT: &str = "prompt.jinja";
const FLOW_TEXT: &str = r#"{"format":1,"id":"example--hello-flow","version":3,"abilities":[]}"#;
const FLOW_SCRIPT: &str = "// hello pack script\n";

#[derive(Clone)]
struct TestPackage {
    pin: CatalogPin,
    blobs: HashMap<String, Vec<u8>>,
}

fn pack(pin_kind: PackageKind, name: &str, body: Value, files: &[(&str, &[u8])]) -> TestPackage {
    pack_version(pin_kind, name, "1.2.3", body, files)
}

fn pack_version(
    pin_kind: PackageKind,
    name: &str,
    version: &str,
    body: Value,
    files: &[(&str, &[u8])],
) -> TestPackage {
    let listing: Vec<_> = files
        .iter()
        .map(|(path, bytes)| json!({"path": path, "sha256": digest(bytes), "bytes": bytes.len()}))
        .collect();
    let packages: serde_json::Map<String, Value> = if pin_kind == PackageKind::Persona {
        [body["extends"].as_str(), body["memory_profile"].as_str()]
            .into_iter()
            .flatten()
            .chain(
                body["flows"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|f| f["flow"].as_str()),
            )
            .chain(
                body["skills"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|s| s["skill"].as_str()),
            )
            .chain(
                body["delegates_to"]
                    .as_object()
                    .into_iter()
                    .flat_map(|m| m.values())
                    .filter_map(Value::as_str),
            )
            .filter(|name| !name.starts_with("github:"))
            .map(|name| (name.into(), json!("^1")))
            .collect()
    } else {
        serde_json::Map::new()
    };
    let manifest = serde_json::to_vec(&json!({
        "schema": "ck-package/v1", "name": name, "version": version, "kind": pin_kind,
        "summary": "Test package", "license": "MIT", "source": "https://example.test/claimed",
        "requires": {"capabilities": [], "packages": packages}, "files": listing, "body": body,
    }))
    .unwrap();
    let mut members = vec![("ck.json", manifest.as_slice())];
    members.extend_from_slice(files);
    let archive = tar(&members);
    pinned(name, version, pin_kind, manifest, archive)
}

fn pinned(
    name: &str,
    version: &str,
    kind: PackageKind,
    manifest: Vec<u8>,
    archive: Vec<u8>,
) -> TestPackage {
    let manifest_sha256 = digest(&manifest);
    let archive_sha256 = digest(&archive);
    TestPackage {
        blobs: HashMap::from([
            (manifest_sha256.clone(), manifest),
            (archive_sha256.clone(), archive),
        ]),
        pin: CatalogPin {
            incarnation: None,
            name: name.into(),
            version: version.into(),
            kind,
            manifest_sha256,
            archive_sha256,
            github: None,
            publisher_fingerprint: String::new(),
            publisher: None,
            root: false,
        },
    }
}

fn persona(name: &str, base: &str) -> TestPackage {
    persona_with(name, json!({"extends": base}), b"A catalog persona.")
}

fn root_persona(name: &str) -> TestPackage {
    persona_with(name, json!({}), b"A catalog persona.")
}

fn persona_with(name: &str, mut body: Value, template: &[u8]) -> TestPackage {
    if body.get("prompt").is_none() {
        body["prompt"] = json!(PROMPT);
    }
    for field in ["capabilities", "flows", "skills"] {
        if body.get(field).is_none() {
            body[field] = json!([]);
        }
    }
    pack(PackageKind::Persona, name, body, &[(PROMPT, template)])
}

fn flow() -> TestPackage {
    pack(
        PackageKind::Flow,
        "@example/hello-flow",
        json!({"manifest": "flow.json", "script": "flow.js"}),
        &[
            ("flow.json", FLOW_TEXT.as_bytes()),
            ("flow.js", FLOW_SCRIPT.as_bytes()),
        ],
    )
}

fn skill(name: &str) -> TestPackage {
    let (pin, wire) = fixture(name, false);
    TestPackage {
        pin,
        blobs: wire.blobs.clone(),
    }
}

fn check_reader(
    path: &std::path::Path,
    packages: &[TestPackage],
) -> (CatalogConsumer, Arc<FixtureWire>) {
    let wire = Arc::new(FixtureWire {
        reply: StdMutex::new(json!({
            "generation": 0,
            "locked": [],
            "active": Value::Null,
            "ready": [],
        })),
        blobs: packages
            .iter()
            .flat_map(|package| package.blobs.clone())
            .collect(),
        ..Default::default()
    });
    (reader(path, wire.clone()), wire)
}

async fn check(reader: &CatalogConsumer, pins: &[CatalogPin], roots: &[&str]) -> Value {
    let pins: Vec<_> = pins
        .iter()
        .cloned()
        .map(|mut pin| {
            pin.root = roots.contains(&pin.name.as_str());
            pin
        })
        .collect();
    check_params(
        reader,
        json!({"plan_id": "plan:persona-test", "packages": pins}),
    )
    .await
}

async fn check_params(reader: &CatalogConsumer, params: Value) -> Value {
    reader
        .internal(
            Some(&Principal::Reserved {
                module_id: "entorhinal".into(),
            }),
            CHECK_OP,
            params,
        )
        .await
        .unwrap()
}

#[tokio::test]
async fn present_only_persona_is_verified_without_a_card() {
    let packages = [root_persona("@t/base")];
    let root = root();
    let (reader, wire) = check_reader(root.path(), &packages);
    let mut entry = json!(packages[0].pin);
    entry["status"] = json!("present");
    entry["root"] = json!(true);
    let result = check_params(
        &reader,
        json!({"plan_id": "plan:present-only", "packages": [entry]}),
    )
    .await;
    assert_eq!(wire.calls.load(Ordering::SeqCst), 2);
    assert_eq!(result, json!({"ok": true, "card_section": ""}));
}

#[tokio::test]
async fn review_names_changed_persona_dependencies_even_without_a_new_root() {
    let packages = [root_persona("@t/base"), persona("@t/head", "@t/base")];
    let root = root();
    let (reader, _) = check_reader(root.path(), &packages);
    let mut base = json!(packages[0].pin);
    base["status"] = json!("added");
    base["root"] = json!(false);
    let mut head = json!(packages[1].pin);
    head["status"] = json!("present");
    head["root"] = json!(true);
    for entries in [json!([base]), json!([base, head])] {
        let result = check_params(
            &reader,
            json!({"plan_id":"plan:update-base", "packages":entries}),
        )
        .await;
        assert_eq!(result["ok"], true, "{result}");
        assert_eq!(
            result["card_section"],
            "Persona dependency @t/base 1.2.3: Test package"
        );
    }
    base["archive_sha256"] = json!("0".repeat(64));
    let refused = check_params(
        &reader,
        json!({"plan_id":"plan:bad-dependency", "packages":[base]}),
    )
    .await;
    assert_eq!(refused["ok"], false, "{refused}");
    assert!(refused.get("card_section").is_none());
}

#[tokio::test]
async fn recorded_present_base_request_replays_with_verified_persona_blobs() {
    let bytes = include_bytes!(
        "../../../../test-vectors/ento-catalog-present-deps-v1/persona-present-base.json"
    );
    assert_eq!(
        digest(bytes),
        "b6bbddfabff468813b8d747c1499ee160af9e002344ee6a35969036bb74d2a7f"
    );
    let capture: Value = serde_json::from_slice(bytes).unwrap();
    assert_eq!(capture[0]["case"], "check-child");
    let request: Value = serde_json::from_str(capture[0]["request"].as_str().unwrap()).unwrap();
    assert_eq!(request["method"], CHECK_OP);
    let mut params = request["params"].clone();
    let child = "@cortexkit/persona-child";
    let base = "@cortexkit/persona-parent";
    let packages = [
        pack_version(
            PackageKind::Persona,
            child,
            "1.0.0",
            json!({"extends": base, "prompt": PROMPT, "capabilities": [], "flows": [], "skills": []}),
            &[(PROMPT, b"Child prompt.")],
        ),
        pack_version(
            PackageKind::Persona,
            base,
            "1.0.0",
            json!({"prompt": PROMPT, "capabilities": [], "flows": [], "skills": []}),
            &[(PROMPT, b"Base prompt.")],
        ),
    ];
    // The capture pins digests but does not include blob contents. Replace only
    // the digests so the real checker verifies the fixtures behind the request.
    let entries = params["packages"].as_array_mut().unwrap();
    assert_eq!(entries.len(), packages.len());
    for (entry, package) in entries.iter_mut().zip(&packages) {
        assert_eq!(entry["name"], package.pin.name);
        entry["manifest_sha256"] = json!(package.pin.manifest_sha256);
        entry["archive_sha256"] = json!(package.pin.archive_sha256);
    }
    let root = root();
    let (reader, wire) = check_reader(root.path(), &packages);
    assert_eq!(
        check_params(&reader, params.clone()).await,
        json!({"ok": true, "card_section": "Persona @cortexkit/persona-child 1.0.0: Test package"})
    );
    assert_eq!(wire.calls.load(Ordering::SeqCst), 5);

    params["packages"].as_array_mut().unwrap().pop().unwrap();
    let refused = check_params(&reader, params).await;
    assert_eq!(refused["ok"], false);
    assert_eq!(refused["refusals"][0]["code"], "persona_base_unknown");
    assert_eq!(refused["refusals"][0]["detail"]["base"], base);
    assert_eq!(refused["refusals"][0]["detail"]["field"], "body.extends");
}

#[tokio::test]
async fn present_persona_with_an_invalid_archive_is_refused() {
    let name = "@t/invalid-base";
    let original = root_persona(name);
    let mut archive = original.blobs[&original.pin.archive_sha256].clone();
    archive[148] ^= 1;
    let packages = [pinned(
        name,
        &original.pin.version,
        PackageKind::Persona,
        original.blobs[&original.pin.manifest_sha256].clone(),
        archive,
    )];
    let root = root();
    let (reader, _) = check_reader(root.path(), &packages);
    let mut entry = json!(packages[0].pin);
    entry["status"] = json!("present");
    let refused = check_params(
        &reader,
        json!({"plan_id": "plan:bad-present", "packages": [entry]}),
    )
    .await;
    assert_eq!(refused["ok"], false);
    assert_eq!(refused["refusals"][0]["package"], name);
    assert_eq!(refused["refusals"][0]["code"], "archive_invalid");
    assert_eq!(refused["refusals"][0]["detail"]["field"], "header_checksum");
}

#[tokio::test]
async fn present_base_does_not_change_added_root_inference() {
    let base = "@t/base";
    let packages = [
        root_persona(base),
        persona("@t/first", base),
        persona("@t/second", base),
    ];
    let root = root();
    let (reader, _) = check_reader(root.path(), &packages);
    let mut entries = packages.iter().map(|p| json!(p.pin)).collect::<Vec<_>>();
    entries[0]["status"] = json!("present");
    entries[0]["root"] = json!(false);
    entries[1]["status"] = json!("added");
    for added in &mut entries[1..] {
        added.as_object_mut().unwrap().remove("root");
    }
    let reply = check_params(
        &reader,
        json!({"plan_id": "plan:two-roots", "packages": entries}),
    )
    .await;
    assert_eq!(
        reply,
        json!({"ok": true, "card_section":
        "Persona @t/first 1.2.3: Test package\nPersona @t/second 1.2.3: Test package"})
    );
}

fn permutations(pins: &mut [CatalogPin], index: usize, visit: &mut impl FnMut(&[CatalogPin])) {
    if index == pins.len() {
        visit(pins);
    } else {
        for next in index..pins.len() {
            pins.swap(index, next);
            permutations(pins, index + 1, visit);
            pins.swap(index, next);
        }
    }
}

async fn assert_refusal(
    packages: &[TestPackage],
    package: &str,
    code: &str,
    detail: Value,
    permute: bool,
) {
    let root = root();
    let (reader, _) = check_reader(root.path(), packages);
    let mut pins: Vec<_> = packages.iter().map(|test| test.pin.clone()).collect();
    let version = pins
        .iter()
        .find(|pin| pin.name == package)
        .unwrap()
        .version
        .clone();
    let mut requests = Vec::new();
    if permute {
        permutations(&mut pins, 0, &mut |pins| requests.push(pins.to_vec()));
    } else {
        requests.push(pins);
    }
    let mut first_result = None;
    for pins in requests {
        let result = check(&reader, &pins, &[package]).await;
        assert_eq!(result["ok"], false, "{result}");
        let refusals = result["refusals"].as_array().unwrap();
        assert_eq!(refusals.len(), 1);
        let refusal = &refusals[0];
        assert_eq!(refusal["code"], code, "{result}");
        assert_eq!(refusal["package"], package, "{result}");
        assert_eq!(refusal["version"], version);
        for (field, expected) in detail.as_object().unwrap() {
            assert_eq!(refusal["detail"][field], *expected, "{result}");
        }
        assert!(refusal["message"]
            .as_str()
            .is_some_and(|message| !message.is_empty()));
        if let Some(first) = &first_result {
            assert_eq!(first, &result);
        } else {
            first_result = Some(result);
        }
    }
}

#[tokio::test]
async fn persona_checks_each_pin_before_the_next() {
    let a = "@t/a";
    let invalid_role = "@t/b!";
    assert_refusal(
        &[root_persona(invalid_role)],
        invalid_role,
        "persona_role_invalid",
        json!({"reference": "t.b!"}),
        false,
    )
    .await;
    assert_refusal(
        &[persona_with(a, json!({"prompt": "missing.md"}), b"text")],
        a,
        "manifest_invalid",
        json!({"name": a, "version": "1.2.3", "field": "body.prompt"}),
        false,
    )
    .await;
    assert_refusal(&[
        persona_with(a, json!({"skills": [{"skill": "@t/z-skill", "need": "mandatory"}, {"skill": "@t/a-skill", "need": "mandatory"}], "flows": [{"flow": "@t/0-flow", "need": "mandatory"}], "memory_profile": "@t/memory"}), b"text"),
    ], a, "persona_reference_unbound", json!({"field": "body.skills[].skill", "reference": "@t/a-skill"}), false).await;
}

#[tokio::test]
async fn install_review_refuses_a_persona_folder_skill() {
    let name = "@example/persona-notes";
    assert_refusal(
        &[persona_with(
            name,
            json!({"skills": [{"skill": "notes", "need": "mandatory"}]}),
            b"Keep notes.",
        )],
        name,
        "manifest_invalid",
        json!({"field": "body.skills[].skill"}),
        false,
    )
    .await;
}

#[tokio::test]
async fn persona_base_walk_precedes_head_and_depth_checks() {
    let a = "@t/a";
    let b = "@t/b";
    assert_refusal(
        &[persona(a, b), persona(b, "@t/missing")],
        b,
        "persona_base_unknown",
        json!({"base": "@t/missing", "field": "body.extends"}),
        true,
    )
    .await;
    assert_refusal(
        &[persona(a, b), persona(b, a)],
        a,
        "persona_extends_cycle",
        json!({"base": a}),
        true,
    )
    .await;
    assert_refusal(
        &[root_persona(a), persona(b, "@t/c"), persona("@t/c", b)],
        b,
        "persona_extends_cycle",
        json!({"base": b}),
        true,
    )
    .await;
    let mut chain = vec![root_persona("@t/p1")];
    chain.extend((2..=5).map(|i| persona(&format!("@t/p{i}"), &format!("@t/p{}", i - 1))));
    assert_refusal(
        &chain,
        "@t/p5",
        "persona_chain_too_deep",
        json!({"depth": 5, "field": "body.extends"}),
        false,
    )
    .await;
}

#[tokio::test]
async fn install_check_preserves_sections_for_multiple_persona_roots() {
    let packages = [root_persona("@t/second"), root_persona("@t/first")];
    let pins: Vec<_> = packages.iter().map(|package| package.pin.clone()).collect();
    let root = root();
    let (reader, _) = check_reader(root.path(), &packages);
    let checked = check(&reader, &pins, &["@t/first", "@t/second"]).await;
    assert_eq!(checked["ok"], true, "{checked}");
    let sections = checked["card_section"].as_str().unwrap();
    assert!(sections
        .lines()
        .any(|line| line.starts_with("Persona @t/first ")));
    assert!(sections
        .lines()
        .any(|line| line.starts_with("Persona @t/second ")));

    let packages = [root_persona("@t/first"), persona("@t/second", "@t/absent")];
    let pins: Vec<_> = packages.iter().map(|package| package.pin.clone()).collect();
    let next_root = self::root();
    let (reader, _) = check_reader(next_root.path(), &packages);
    let refused = check(&reader, &pins, &["@t/first", "@t/second"]).await;
    assert_eq!(refused["ok"], false, "{refused}");
    assert!(refused.get("card_section").is_none());
    assert_eq!(refused["refusals"].as_array().unwrap().len(), 1);
    assert_eq!(refused["refusals"][0]["package"], "@t/second");
    assert_eq!(refused["refusals"][0]["code"], "persona_base_unknown");
}

#[tokio::test]
async fn catalog_persona_prompt_refuses_template_inheritance_and_invalid_text() {
    let base = "@t/z-base";
    let head = "@t/a-head";
    assert_refusal(
        &[
            root_persona(base),
            persona_with(head, json!({"extends": base}), b"{%- extends dynamic -%}"),
        ],
        head,
        "persona_prompt_extends",
        json!({"file": PROMPT, "field": "body.prompt"}),
        true,
    )
    .await;
    for bad in [b"\xff".as_slice(), b"{{ broken"] {
        assert_refusal(
            &[persona_with(head, json!({}), bad)],
            head,
            "persona_prompt_invalid",
            json!({"file": PROMPT, "field": "body.prompt"}),
            false,
        )
        .await;
    }
}

#[tokio::test]
async fn builtin_extends_in_requires_is_refused_on_the_body_field() {
    let name = "@t/head";
    let original = persona(name, "builtin:alfonso");
    let mut manifest: Value =
        serde_json::from_slice(&original.blobs[&original.pin.manifest_sha256]).unwrap();
    let files =
        crate::catalog_skill::read_ustar(&original.blobs[&original.pin.archive_sha256]).unwrap();
    manifest["requires"]["packages"] = json!({"builtin:alfonso": "^1.0.0", "!bad-name": "^1.0.0"});
    let manifest = serde_json::to_vec(&manifest).unwrap();
    let archive = tar(&[("ck.json", &manifest), (PROMPT, files[PROMPT])]);
    assert_refusal(
        &[pinned(
            name,
            "1.2.3",
            PackageKind::Persona,
            manifest,
            archive,
        )],
        name,
        "manifest_invalid",
        json!({"name": name, "version": "1.2.3", "field": "body.extends"}),
        false,
    )
    .await;
}

#[tokio::test]
async fn starter_body_compiles_as_a_root_with_empty_delegates() {
    let vectors: Value = serde_json::from_str(include_str!(
        "../../../../test-vectors/ck-catalog-v1/starter-bundle.json"
    ))
    .unwrap();
    let starter = &vectors["valid"]["packages"][0];
    let name = starter["name"].as_str().unwrap();
    let version = starter["version"].as_str().unwrap();
    let archive = STANDARD
        .decode(starter["archive_base64"].as_str().unwrap())
        .unwrap();
    let files = crate::catalog_skill::read_ustar(&archive).unwrap();
    let manifest: Value = serde_json::from_slice(files["ck.json"]).unwrap();
    assert_eq!(manifest["body"]["delegates_to"], json!({}));
    let packages = [pinned(
        name,
        version,
        PackageKind::Persona,
        files["ck.json"].to_vec(),
        archive,
    )];
    let root = root();
    let (reader, _) = check_reader(root.path(), &packages);
    let accepted = check(&reader, &[packages[0].pin.clone()], &[name]).await;
    assert_eq!(accepted["ok"], true, "{accepted}");
    assert_eq!(
        accepted["card_section"],
        format!("Persona {name} {version}: A minimal first-party starter persona")
    );
}

async fn stage_persona(
    pins: &[CatalogPin],
    root: &str,
    cache: &BlobCache,
    wire: &dyn CatalogWire,
) -> catalog_package_persona::install::InstalledPersona {
    let pins: Vec<_> = pins
        .iter()
        .cloned()
        .map(|mut pin| {
            pin.root = pin.name == root;
            pin
        })
        .collect();
    let mut staged = catalog_package_persona::install::stage(
        &pins,
        &BTreeSet::new(),
        &PackageReads::new(cache, wire),
        false,
        |pin| pin.root,
    )
    .await
    .unwrap();
    assert_eq!(staged.roots.len(), 1);
    staged.roots.pop().unwrap()
}

#[tokio::test]
async fn persona_card_and_compiled_revision_follow_the_head_and_bindings() {
    let base = "@t/base";
    let head = "@t/head";
    let (s1, s2) = ("@example/s1", "@example/s2");
    let flow_name = "@example/hello-flow";
    let packages = [
        persona_with(
            base,
            json!({"skills": [{"skill": s1, "need": "optional", "delivery": "search"}],
                "flows": [{"flow": flow_name, "need": "optional"}],
                "capabilities": [{"capability": "base/v1", "need": "mandatory"},
                                 {"capability": "shared/v1", "need": "optional", "delivery": "pinned"}],
                "routing": {"iq": 67, "eq": 89}, "memory_profile": "@t/memory",
            }),
            b"{% set suffix = 'body' %}Base",
        ),
        persona_with(
            head,
            json!({"extends": base, "skills": [{"skill": s2, "need": "mandatory"},
                    {"skill": s1, "need": "recommended", "delivery": "pinned"}],
                "flows": [{"flow": flow_name, "need": "recommended"}],
                "capabilities": [{"capability": "shared/v1", "need": "mandatory"},
                    {"capability": "head/v1", "need": "mandatory"},
                    {"capability": "optional/v1", "need": "optional", "delivery": "search"}],
            }),
            b"Head {{ suffix }}",
        ),
        skill(s2),
        skill(s1),
    ];
    let mut pins: Vec<_> = packages.iter().map(|package| package.pin.clone()).collect();
    let root = root();
    let (reader, wire) = check_reader(root.path(), &packages);
    let result = check(&reader, &pins[..4], &[head]).await;
    pins.swap(0, 1);
    let reversed = check(&reader, &pins[..4], &[head]).await;
    assert_eq!(result, reversed);
    assert_eq!(result["ok"], true, "{result}");
    assert!(result["card_section"]
        .as_str()
        .unwrap()
        .contains(&format!("Persona {head} 1.2.3")));
    let installed = stage_persona(&pins, head, &reader.cache, wire.as_ref()).await;
    let compiled = installed.revision();
    let payload = &compiled.payload;
    assert_eq!(payload.role, "t.head");
    let binding = payload.catalog_pin.as_ref().unwrap();
    assert_eq!(binding.head.name, head);
    assert_eq!(binding.chain[0].name, base);
    assert_eq!(binding.memory_profile.as_deref(), Some("@t/memory"));
    assert_eq!(payload.manifest["routing"], json!({"iq":0,"eq":0}));
    assert_eq!(
        serde_json::to_value(&binding.capabilities).unwrap(),
        json!({
            "required":["base/v1","head/v1","shared/v1"], "optional":["optional/v1"]
        })
    );
    assert_eq!(
        compiled.templates.render(&json!({})).unwrap(),
        "Base\nHead body"
    );
    assert_eq!(payload.manifest["skills"], json!([]));
    assert_eq!(
        payload.manifest["skill_settings"],
        json!([
            {"skill": s1, "need": "recommended", "default_delivery": "pinned"},
            {"skill": s2, "need": "mandatory", "default_delivery": "pinned"}
        ])
    );
    assert_eq!(
        payload.manifest["capabilities"],
        json!([
            {"capability": "base/v1", "need": "mandatory", "default_delivery": "direct"},
            {"capability": "head/v1", "need": "mandatory", "default_delivery": "direct"},
            {"capability": "optional/v1", "need": "optional", "default_delivery": "search"},
            {"capability": "shared/v1", "need": "mandatory", "default_delivery": "direct"}
        ])
    );
    assert_eq!(installed.flows.len(), 1);
    assert_eq!(installed.flows[0].package, flow_name);
    assert_eq!(
        installed.flows[0].need,
        crate::persona::manifest::PersonaNeed::Recommended
    );
    assert!(binding.flows.is_empty());
    assert!(payload.extends.is_empty());

    let depth_one = stage_persona(&pins[1..], base, &reader.cache, wire.as_ref()).await;
    let layers = &depth_one.revision().payload.layers;
    assert_eq!(layers.len(), 1);
    assert_eq!(layers[0].tier, "registry");
    assert_eq!(
        serde_json::to_value(&layers[0].source_kind).unwrap(),
        "catalog"
    );
    assert_eq!(layers[0].logical_path, base);
    assert_eq!(layers[0].sha256, pins[1].archive_sha256);
    assert!(serde_json::to_value(payload).unwrap()["catalog_pin"]
        .get("builtin")
        .is_none());
    assert!(depth_one.revision().payload.extends.is_empty());
}

#[tokio::test]
async fn catalog_chain_refuses_a_mandatory_capability_downgrade() {
    let base = "@t/base";
    let head = "@t/head";
    for capabilities in [
        json!([{"capability": "code.read/v1", "need": "optional", "delivery": "direct"}]),
        json!([{"capability": "code.read/v1", "need": "recommended", "delivery": "pinned"}]),
    ] {
        let packages = [
            persona_with(
                base,
                json!({"capabilities": [{"capability": "code.read/v1", "need": "mandatory"}]}),
                b"Base",
            ),
            persona_with(
                head,
                json!({"extends": base, "capabilities": capabilities}),
                b"Head",
            ),
        ];
        assert_refusal(
            &packages,
            head,
            "persona_layer_lowers_mandatory",
            json!({
            "field": "body.capabilities[].need", "reference": "code.read/v1",
            }),
            false,
        )
        .await;
    }
}

#[tokio::test]
async fn install_check_binds_skill_pins_but_accepts_flow_names_without_flow_pins() {
    let skill_name = "@example/new-skill";
    let flow = flow();
    let packages = [
        persona_with(
            "@t/head",
            json!({
                "capabilities": [{"capability": "code.read/v1", "need": "mandatory"}],
                "flows": [{"flow": flow.pin.name, "need": "recommended"}],
                "skills": [{"skill": skill_name, "need": "mandatory"}],
            }),
            b"Head",
        ),
        skill(skill_name),
        flow,
    ];
    let pins: Vec<_> = packages.iter().map(|package| package.pin.clone()).collect();
    let root = root();
    let (reader, _) = check_reader(root.path(), &packages);
    let result = check(&reader, &pins[..2], &["@t/head"]).await;
    assert_eq!(result["ok"], true, "{result}");
    assert!(result["card_section"]
        .as_str()
        .unwrap()
        .contains(&format!("Skill {skill_name} 1.0.0")));
    assert!(result.get("card_facts").is_none());
    let missing_skill = check(&reader, &pins[..1], &["@t/head"]).await;
    assert_eq!(
        missing_skill["refusals"][0]["code"], "persona_reference_unbound",
        "{missing_skill}"
    );
}

#[tokio::test]
async fn github_skill_persona_binds_the_install_set_commit_not_its_starting_commit() {
    let name = "github:example-org/demo#folder-check";
    let installed_commit = "2".repeat(40);
    let installed_hash = "3".repeat(64);
    let persona = persona_with(
        "@t/head",
        json!({"skills": [{
            "skill":name, "commit":"1".repeat(40), "content_sha256":"4".repeat(64),
            "need":"mandatory"
        }]}),
        b"Head",
    );
    let mut head = persona.pin.clone();
    head.root = true;
    let skill: CatalogPin = serde_json::from_value(json!({
        "name": name, "version": installed_commit, "kind": "skill", "source": "github",
        "repository": "example-org/demo", "skill": "folder-check", "content_sha256": installed_hash
    }))
    .unwrap();
    let scratch = root();
    let (_, wire) = check_reader(scratch.path(), &[persona]);
    let cache = BlobCache::new(scratch.path().join("blobs"));
    let unavailable = Default::default();
    let staged = crate::catalog_package_persona::install::stage(
        &[head.clone(), skill],
        &unavailable,
        &PackageReads::new(&cache, wire.as_ref()),
        false,
        |pin| pin.root,
    )
    .await
    .unwrap();
    let bound = &staged.roots[0]
        .revision()
        .payload
        .catalog_pin
        .as_ref()
        .unwrap()
        .skills[0];
    let encoded = serde_json::to_value(bound).unwrap();
    assert_eq!(encoded["version"], installed_commit);
    assert_eq!(encoded["content_sha256"], installed_hash);
    assert!(encoded.get("archive_sha256").is_none());
    let missing = crate::catalog_package_persona::install::stage(
        &[head],
        &unavailable,
        &PackageReads::new(&cache, wire.as_ref()),
        false,
        |pin| pin.root,
    )
    .await
    .unwrap_err();
    assert_eq!(missing.code, "persona_reference_unbound");
}

#[tokio::test]
async fn catalog_checks_render_skill_summaries() {
    let packages = [skill("@example/hello")];
    let pins = packages.iter().map(|p| p.pin.clone()).collect::<Vec<_>>();
    let root = root();
    let (reader, _) = check_reader(root.path(), &packages);
    for (pins, section) in [
        (&pins[..1], "Skill @example/hello 1.0.0: Greeting skill"),
        (&pins[..0], ""),
    ] {
        let checked = check(&reader, pins, &[]).await;
        assert_eq!(checked["ok"], true);
        assert_eq!(checked["card_section"], section);
        assert!(checked.get("card_facts").is_none());
    }
}

#[tokio::test]
async fn catalog_check_words_are_opt_in_and_cover_all_our_install_lines() {
    let mut head = persona("@t/head", "@t/base");
    head.pin.root = true;
    let mut packages = [
        root_persona("@t/base"),
        head,
        pack(
            PackageKind::Skill,
            "@t/skill",
            json!({
                "entry":"SKILL.md", "audience":"developer", "scripts":[
                    {"path":"scripts/a.sh","runs_with":"bash"},
                    {"path":"scripts/b.sh","runs_with":"bash"}
                ]
            }),
            &[
                ("SKILL.md", b"# Skill"),
                ("scripts/a.sh", b"true"),
                ("scripts/b.sh", b"true"),
            ],
        ),
        pack(
            PackageKind::Role,
            "@t/role",
            json!({"prompt":PROMPT,"implements":"prefrontal/worker.swe@1","capabilities":["code.read/v1","code.edit/v1"]}),
            &[(PROMPT, b"Help with the work.")],
        ),
    ];
    packages[3].pin.root = true;
    let pins: Vec<_> = packages.iter().map(|package| &package.pin).collect();
    let root = root();
    let (reader, _) = check_reader(root.path(), &packages);
    let params = json!({"plan_id":"plan:words", "packages":pins});
    let legacy = check_params(&reader, params.clone()).await;
    let legacy_section = "Persona dependency @t/base 1.2.3: Test package\nPersona @t/head 1.2.3: Test package\nSkill @t/skill 1.2.3: Test package\n  Can run these scripts: scripts/a.sh, scripts/b.sh\nRole @t/role 1.2.3: Test package";
    assert_eq!(legacy, json!({"ok":true, "card_section":legacy_section}));
    let mut params = params;
    params["accepts"] = json!(["card.words"]);
    let reply = check_params(&reader, params.clone()).await;
    assert_eq!(reply["ok"], true, "{reply}");
    let words: prefrontal_core::causes::phrases::Text =
        serde_json::from_value(reply["card_section_words"].clone()).unwrap();
    prefrontal_core::causes::list().allows_text(&words).unwrap();
    let sample = json!({"request":{"method":CHECK_OP,"params":params},"reply":reply});
    let recorded = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/catalog-consumer-v1/card-words.json");
    let bytes = format!("{}\n", serde_json::to_string_pretty(&sample).unwrap());
    if let Some(output) = std::env::var_os("CATALOG_CARD_WORDS_SAMPLE") {
        std::fs::write(output, &bytes).unwrap();
    } else {
        assert_eq!(std::fs::read_to_string(recorded).unwrap(), bytes);
    }

    use crate::catalog_consumer::card_section::{section, PackageLine, ReviewLine};
    let long = "x".repeat(401);
    let make_long = || ReviewLine::package(pins[0], &long, PackageLine::PersonaNeeded);
    assert_eq!(
        section(vec![make_long()], true),
        section(vec![make_long()], false)
    );
    let github = || ReviewLine::github("GitHub skill text".into());
    assert_eq!(
        section(vec![github()], true),
        ("GitHub skill text".into(), None)
    );
}

#[tokio::test]
async fn install_check_preserves_first_package_refusal_before_persona_staging() {
    let packages = [
        persona("@t/bad-persona", "no-base"),
        skill("@t/skill"),
        skill("@t/second-skill"),
    ];
    let mut pins = packages.iter().map(|p| p.pin.clone()).collect::<Vec<_>>();
    for pin in &mut pins[1..] {
        pin.archive_sha256 = "8".repeat(64);
    }
    let root = root();
    let (reader, _) = check_reader(root.path(), &packages);
    for order in [[0, 1, 2], [2, 0, 1]] {
        let request = order.map(|index| pins[index].clone());
        let first_skill = request
            .iter()
            .find(|pin| pin.kind != PackageKind::Persona)
            .unwrap();
        assert_eq!(
            check(&reader, &request, &["@t/bad-persona"]).await,
            json!({"ok": false, "refusals": [{
                "package": first_skill.name, "version": first_skill.version, "code": "blob_unknown", "message": "blob_unknown",
            }]})
        );
    }
}
