use super::*;

fn store(root: &ScratchDir) -> Arc<AlfonsoCoreStore> {
    Arc::new(
        prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
            "catalog-publication",
            root.path().join("store.db").to_string_lossy(),
        ))
        .unwrap(),
    )
}

fn package(
    wire: &mut Wire,
    kind: PackageKind,
    name: &str,
    version: &str,
    body: Value,
    files: &[(&str, &[u8])],
    requires: Value,
) -> CatalogPin {
    let listing: Vec<_> = files
        .iter()
        .map(|(path, bytes)| json!({"path":path,"sha256":digest(bytes),"bytes":bytes.len()}))
        .collect();
    let manifest = serde_json::to_vec(&json!({
        "schema":"ck-package/v1", "name": name, "version":version, "kind": kind,
        "summary":"Test package", "license":"MIT", "source":"https://example.test/claimed",
        "requires":{"capabilities":[],"packages":requires}, "files":listing, "body":body,
    }))
    .unwrap();
    let mut members = vec![("ck.json", manifest.as_slice())];
    members.extend_from_slice(files);
    let archive = tar(&members);
    let pin = CatalogPin {
        incarnation: Some("41".repeat(16)),
        name: name.into(),
        version: version.into(),
        kind,
        manifest_sha256: digest(&manifest),
        archive_sha256: digest(&archive),
        github: None,
        publisher_fingerprint: "03".repeat(32),
        publisher: None,
        root: true,
    };
    wire.blobs.insert(pin.manifest_sha256.clone(), manifest);
    wire.blobs.insert(pin.archive_sha256.clone(), archive);
    pin
}

fn skill(wire: &mut Wire, name: &str, content: &[u8]) -> CatalogPin {
    package(
        wire,
        PackageKind::Skill,
        name,
        "1.0.0",
        json!({"entry":"SKILL.md", "audience":"developer", "scripts":[]}),
        &[("SKILL.md", content)],
        json!({}),
    )
}

fn persona(wire: &mut Wire, name: &str, body: Value, requires: Value, prompt: &[u8]) -> CatalogPin {
    persona_version(wire, name, "1.0.0", body, requires, prompt)
}

fn persona_version(
    wire: &mut Wire,
    name: &str,
    version: &str,
    mut body: Value,
    requires: Value,
    prompt: &[u8],
) -> CatalogPin {
    body["prompt"] = json!(PROMPT);
    for field in ["capabilities", "flows", "skills"] {
        body.as_object_mut()
            .unwrap()
            .entry(field)
            .or_insert_with(|| json!([]));
    }
    package(
        wire,
        PackageKind::Persona,
        name,
        version,
        body,
        &[(PROMPT, prompt)],
        requires,
    )
}

fn block(generation: &mut Value, pin: &CatalogPin, state: &str) {
    generation["pinned_status"] =
        json!([{"name": pin.name, "version": pin.version, "state": state, "reason":"test notice"}]);
}

fn select_persona(store: &AlfonsoCoreStore, agent: &str, package: &str, incarnation: &str) {
    use prefrontal_core_store::agent_configuration::{ApplyAgentConfiguration, ConfigurationActor};
    store
        .apply_agent_configuration(ApplyAgentConfiguration {
            agent_id: agent,
            expected_revision: 0,
            request_key: "choice",
            persona_id: package,
            persona_incarnation: Some(incarnation),
            changes: &[],
            updated_at_ms: 10,
            updated_by: ConfigurationActor::Person,
        })
        .unwrap();
}

#[tokio::test]
async fn catalog_reconcile_removing_a_root_keeps_its_dependent_root() {
    let root = ScratchDir::new("catalog-reconcile-root");
    let store = store(&root);
    let install = InstallRoleConsumer::default();
    install.attach_store(store.clone());
    let cache = BlobCache::new(root.path().join("blobs"));
    let mut wire = Wire::default();
    let mut p = persona(&mut wire, "@example/p", json!({}), json!({}), b"Base text.");
    let r = persona(
        &mut wire,
        "@example/r",
        json!({"extends":p.name}),
        json!({"@example/p":"^1"}),
        b"Derived text.",
    );
    let incarnation = p.incarnation.clone().unwrap();
    select_persona(&store, "on-p", &p.name, &incarnation);
    select_persona(&store, "on-r", &r.name, &incarnation);
    wire.answer_at(
        1,
        generation("roots", "active", &[p.clone(), r.clone()]),
        vec![],
    );
    install.refresh(&cache, &wire).await.unwrap();
    p.root = false;
    wire.answer_at(
        2,
        generation("only-r", "active", &[p.clone(), r.clone()]),
        vec![],
    );
    install.refresh(&cache, &wire).await.unwrap();
    install.refresh(&cache, &wire).await.unwrap();
    // `p` is only here for `r` now. The Fonso that uses it keeps it, but holds the package no more.
    let kept = store.agent_configuration("on-p").unwrap().unwrap();
    assert_eq!(
        (kept.persona_id.as_str(), kept.persona_incarnation),
        ("@example/p", None)
    );
    let kept = store.agent_configuration("on-r").unwrap().unwrap();
    assert_eq!((kept.persona_id, kept.revision), (r.name, 1));
    // Its plan stays as it is, so there is nothing to apply.
    assert!(store.pending_catalog_plans().unwrap().is_empty());
    drop(install);
    drop(store);
    let clears = self::store(&root).catalog_detach_clears().unwrap();
    assert_eq!(clears.len(), 1);
    assert_eq!(
        (
            &clears[0].agent_id,
            &clears[0].package,
            &clears[0].incarnation
        ),
        (&"on-p".to_owned(), &p.name, &incarnation)
    );
}

#[tokio::test]
async fn catalog_reconcile_revoked_old_digest_does_not_detach_reinstalled_persona() {
    let root = ScratchDir::new("catalog-reconcile-new-incarnation");
    let store = store(&root);
    let install = Arc::new(InstallRoleConsumer::default());
    install.attach_store(store.clone());
    let cache = BlobCache::new(root.path().join("blobs"));
    let mut wire = Wire {
        consumer: Some(install.clone()),
        ..Wire::default()
    };
    let old = persona(
        &mut wire,
        "@example/p",
        json!({}),
        json!({}),
        b"Old prompt.",
    );
    let mut new = persona_version(
        &mut wire,
        "@example/p",
        "2.0.0",
        json!({}),
        json!({}),
        b"New prompt.",
    );
    // Distinct selected bytes at a new incarnation must not inherit the old block.
    new.incarnation = Some("42".repeat(16));
    select_persona(
        &store,
        "new",
        &new.name,
        new.incarnation.as_deref().unwrap(),
    );
    let mut active = generation("old", "degraded", &[old.clone()]);
    block(&mut active, &old, "revoked");
    wire.answer_at(2, active, vec![generation("new", "ready", &[new.clone()])]);
    install.refresh(&cache, &wire).await.unwrap();
    assert_eq!(
        store
            .agent_configuration("new")
            .unwrap()
            .unwrap()
            .persona_id,
        new.name
    );
    assert!(install.active().persona(&new.name).is_some());
    assert!(store.catalog_detach_clears().unwrap().is_empty());
}

#[tokio::test]
async fn catalog_reconcile_locked_persona_without_selected_pin_stays_unready() {
    let root = ScratchDir::new("catalog-reconcile-unready");
    let store = store(&root);
    let install = InstallRoleConsumer::default();
    install.attach_store(store.clone());
    let cache = BlobCache::new(root.path().join("blobs"));
    let records = vectors(DETACH);
    let reply: Value = serde_json::from_slice(reply_bytes(&records[0])).unwrap();
    let locked = &reply["result"]["locked"][0];
    let package = locked["name"].as_str().unwrap();
    select_persona(
        &store,
        "waiting",
        package,
        locked["incarnation"].as_str().unwrap(),
    );
    assert!(!store.catalog_has_applied_read());
    install
        .refresh(&cache, &CapturedAck(&records[0]))
        .await
        .unwrap();
    assert!(store.catalog_has_applied_read());
    let kept = store.agent_configuration("waiting").unwrap().unwrap();
    assert_eq!((kept.persona_id.as_str(), kept.revision), (package, 1));
    assert!(install.active().persona(package).is_none());
    assert!(store.catalog_detach_clears().unwrap().is_empty());
}

#[tokio::test]
async fn roots_stage_separately_and_flow_and_memory_references_need_no_pins() {
    let root = ScratchDir::new("catalog-root-material");
    let install = Arc::new(InstallRoleConsumer::default());
    let mut wire = Wire {
        consumer: Some(install.clone()),
        ..Default::default()
    };
    let skill = skill(&mut wire, "@example/search-skill", b"Search skill");
    let first = persona(
        &mut wire,
        "@example/first",
        json!({
            "flows":[{"flow":"@example/flow-watch","need":"recommended"}],
            "memory_profile":"@example/profile",
            "skills":[{"skill":skill.name, "need":"recommended", "delivery":"search"}],
        }),
        json!({(skill.name.clone()):"^1"}),
        b"The first prompt.",
    );
    let second = persona(
        &mut wire,
        "@example/second",
        json!({"extends":first.name}),
        json!({(first.name.clone()):"^1"}),
        b"The second prompt.",
    );
    let mut role = wire.package("@example/role-default", "1.0.0", b"Verified worker role");
    role.root = true;
    let pins = [first.clone(), second.clone(), skill.clone(), role.clone()];
    wire.answer(Value::Null, vec![generation("ready", "ready", &pins)]);
    let wire = Arc::new(wire);
    let cache = BlobCache::new(root.path().join("blobs"));
    let consumer = CatalogConsumer::new(wire.clone(), cache.clone());
    let principal = Principal::Reserved {
        module_id: "entorhinal".into(),
    };
    let card = consumer
        .internal(
            Some(&principal),
            CHECK_OP,
            json!({"plan_id":"plan", "packages":pins}),
        )
        .await
        .unwrap();
    assert_eq!(card["ok"], true, "{card}");
    for line in [
        "Persona @example/first",
        "Persona @example/second",
        "Role @example/role-default",
    ] {
        assert!(
            card["card_section"].as_str().unwrap().contains(line),
            "{card}"
        );
    }
    assert_eq!(
        consumer
            .internal(
                Some(&principal),
                PREFETCH_OP,
                json!({"generation_id":"ready", "packages":pins})
            )
            .await
            .unwrap(),
        json!({"ready":true})
    );

    install.refresh(&cache, wire.as_ref()).await.unwrap();
    let snapshot = install.active();
    let one = snapshot.persona(&first.name).unwrap();
    let two = snapshot.persona(&second.name).unwrap();
    assert_eq!(wire.active_at_ack.lock().unwrap().len(), 1);
    assert!(one.pin().chain.is_empty());
    assert_eq!(two.pin().chain[0].name, first.name);
    assert_ne!(one.material_key(), two.material_key());
    assert!(
        two.pin().skills.is_empty(),
        "search skill must not enter the material key"
    );
    assert!(two.pin().flows.is_empty());
    assert_eq!(
        two.pin().memory_profile.as_deref(),
        Some("@example/profile")
    );
    assert_eq!(two.flows[0].mapped_id, "example--flow-watch");
    assert_eq!(two.flows[0].package, "@example/flow-watch");
    assert_eq!(snapshot.role(CONTRACT), Some(&role));
}

#[tokio::test]
async fn catalog_check_keeps_the_newest_sixteen_root_revisions() {
    let root = ScratchDir::new("catalog-checked-personas");
    let mut wire = Wire::default();
    let pins: Vec<_> = (0..17)
        .map(|index| {
            persona(
                &mut wire,
                &format!("@example/persona-{index:02}"),
                json!({}),
                json!({}),
                b"Test prompt",
            )
        })
        .collect();
    let changed = persona(
        &mut wire,
        &pins[2].name,
        json!({}),
        json!({}),
        b"A different prompt",
    );
    let mut dependency = json!(persona(
        &mut wire,
        "@example/dependency",
        json!({}),
        json!({}),
        b"Dependency prompt",
    ));
    dependency["root"] = json!(false);
    let mut present = json!(persona(
        &mut wire,
        "@example/present",
        json!({}),
        json!({}),
        b"Present prompt"
    ));
    present["status"] = json!("present");
    wire.answer(Value::Null, vec![]);
    let consumer = CatalogConsumer::new(Arc::new(wire), BlobCache::new(root.path().join("blobs")));
    let principal = Principal::Reserved {
        module_id: "entorhinal".into(),
    };
    let check = |packages| {
        consumer.internal(
            Some(&principal),
            CHECK_OP,
            json!({"plan_id":"plan", "packages":packages}),
        )
    };

    assert_eq!(
        check(json!([dependency, present])).await.unwrap()["ok"],
        true
    );
    assert!(consumer
        .checked_persona("@example/dependency", "1.0.0")
        .is_none());
    assert!(consumer
        .checked_persona("@example/present", "1.0.0")
        .is_none());
    assert_eq!(check(json!(pins[..16])).await.unwrap()["ok"], true);
    assert!(consumer.checked_persona(&pins[0].name, "1.0.0").is_some());
    assert_eq!(check(json!([pins[16]])).await.unwrap()["ok"], true);
    assert!(consumer.checked_persona(&pins[0].name, "1.0.0").is_none());
    let second = consumer.checked_persona(&pins[1].name, "1.0.0").unwrap();
    assert_eq!(
        second.catalog_pin.as_ref().unwrap().head.archive_sha256,
        pins[1].archive_sha256
    );

    assert_eq!(check(json!([changed])).await.unwrap()["ok"], true);
    assert!(
        consumer.checked_persona(&pins[1].name, "1.0.0").is_none(),
        "a distinct digest occupied the oldest entry's slot"
    );
    let latest = consumer.checked_persona(&changed.name, "1.0.0").unwrap();
    assert_eq!(
        latest.catalog_pin.as_ref().unwrap().head.archive_sha256,
        changed.archive_sha256
    );
}

#[tokio::test]
async fn catalog_persona_install_with_a_flow_in_the_closure_needs_no_flow_blobs() {
    let root = ScratchDir::new("catalog-persona-with-flow");
    let install = Arc::new(InstallRoleConsumer::default());
    let mut wire = Wire {
        consumer: Some(install.clone()),
        ..Default::default()
    };
    let (mut flow, _, _) = crate::catalog_flow::tests::fixture_package();
    flow.incarnation = Some("42".repeat(16));
    let persona = persona(
        &mut wire,
        "@example/persona-with-flow",
        json!({"flows": [{"flow": flow.name, "need": "recommended"}]}),
        json!({}),
        b"Persona with a recommended flow.",
    );
    let ready = generation("ready", "ready", &[persona.clone(), flow.clone()]);
    wire.answer(Value::Null, vec![ready]);
    let cache = BlobCache::new(root.path().join("blobs"));

    install.refresh(&cache, &wire).await.unwrap();

    let snapshot = install.active();
    let installed = snapshot.persona(&persona.name).unwrap();
    assert_eq!(wire.active_at_ack.lock().unwrap().len(), 1);
    assert_eq!(installed.listed_flows().len(), 1);
    assert_eq!(installed.listed_flows()[0].package, flow.name);
    assert_eq!(
        installed.listed_flows()[0].need,
        prefrontal_core_store::catalog_flow::Need::Recommended
    );
    assert!(cache.read(&flow.manifest_sha256).unwrap().is_none());
    assert!(cache.read(&flow.archive_sha256).unwrap().is_none());
}

async fn blocked_published_candidate(has_active: bool) {
    let root = ScratchDir::new("catalog-candidate-block");
    let install = Arc::new(InstallRoleConsumer::default());
    let store = store(&root);
    install.attach_store(store.clone());
    let cache = BlobCache::new(root.path().join("blobs"));
    let mut wire = Wire {
        consumer: Some(install.clone()),
        ..Default::default()
    };
    let skill = skill(&mut wire, "@example/pinned", b"Pinned skill");
    let p = persona(
        &mut wire,
        "@example/head",
        json!({
            "skills":[{"skill":skill.name,"need":"recommended","delivery":"pinned"}],
        }),
        json!({(skill.name.clone()):"^1"}),
        b"Shared persona prompt",
    );
    let other = persona(
        &mut wire,
        "@example/ready-only",
        json!({}),
        json!({}),
        b"Ready-only prompt",
    );
    let active = if has_active {
        generation("A", "active", &[p.clone(), skill.clone()])
    } else {
        Value::Null
    };
    let mut ready = generation("R", "ready", &[p.clone(), skill.clone(), other.clone()]);
    wire.answer(active.clone(), vec![ready.clone()]);
    install.refresh(&cache, &wire).await.unwrap();
    let previous = install.active();
    assert_eq!(previous.generation_id(), Some("R"));
    let material = previous.persona(&p.name).unwrap();
    assert_eq!(material.pin().skills[0].name, skill.name);
    assert!(previous.persona(&other.name).is_some());

    block(&mut ready, &skill, "revoked");
    wire.answer(active, vec![ready]);
    install.refresh(&cache, &wire).await.unwrap();
    let current = install.active();
    assert_eq!(current.generation_id(), has_active.then_some("A"));
    assert!(current.persona(&other.name).is_none());
    assert!(current.pins().all(|pin| pin.name != skill.name));
    assert_eq!(current.status(&skill).unwrap().state, PinState::Revoked);
    assert!(store
        .catalog_blocked_pin(&skill.archive_sha256)
        .unwrap()
        .is_some());
    if has_active {
        let current = current.persona(&p.name).unwrap();
        assert!(current.pin().skills.is_empty());
        assert_ne!(material.material_key(), current.material_key());
    } else {
        assert!(current.persona(&p.name).is_none());
    }
    assert_eq!(wire.active_at_ack.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn blocked_candidate_republishes_active_without_the_blocked_skill() {
    blocked_published_candidate(true).await;
}

#[tokio::test]
async fn blocked_candidate_with_no_active_publishes_empty() {
    blocked_published_candidate(false).await;
}

#[tokio::test]
async fn bad_new_candidate_keeps_the_previously_published_candidate() {
    let root = ScratchDir::new("catalog-bad-replacement");
    let install = Arc::new(InstallRoleConsumer::default());
    let mut wire = Wire {
        consumer: Some(install.clone()),
        ..Default::default()
    };
    let old = skill(&mut wire, "@example/skill", b"Active skill");
    let published = skill(&mut wire, &old.name, b"Published skill");
    let mut bad = skill(&mut wire, &old.name, b"Invalid candidate");
    bad.archive_sha256 = "01".repeat(32);
    let cache = BlobCache::new(root.path().join("blobs"));
    let active = generation("A", "active", &[old]);
    wire.answer(
        active.clone(),
        vec![generation("R", "ready", &[published.clone()])],
    );
    install.refresh(&cache, &wire).await.unwrap();
    wire.answer(active, vec![generation("R2", "ready", &[bad])]);
    install.refresh(&cache, &wire).await.unwrap();
    assert_eq!(install.active().generation_id(), Some("R"));
    assert_eq!(install.active().pins().collect::<Vec<_>>(), [&published]);
    assert_eq!(wire.active_at_ack.lock().unwrap().len(), 1);
}

#[tokio::test(start_paused = true)]
async fn activation_blocked_rereads_while_other_ack_failures_retry_only_the_ack() {
    let root = ScratchDir::new("catalog-ack-outcomes");
    let install = Arc::new(InstallRoleConsumer::default());
    let mut wire = Wire {
        consumer: Some(install.clone()),
        ..Default::default()
    };
    // A role: placing a skill's folder waits for a worker thread, and each step
    // below must finish within one poll.
    let pin = wire.package("@cortexkit/role-pinned", "1.0.0", b"Pinned role");
    let cache = BlobCache::new(root.path().join("blobs"));
    let ready = generation("R", "ready", &[pin]);
    wire.answer(Value::Null, vec![ready]);
    wire.ack_refusals
        .lock()
        .unwrap()
        .extend(["catalog_timeout", "activation_blocked"]);
    let wake = Refresh::default();
    let mut follower = Box::pin(install.follow(&cache, &wire, &wake));
    assert!(poll!(&mut follower).is_pending());
    assert_eq!(install.active().generation_id(), Some("R"));
    let before = wire.requests.lock().unwrap().len();
    advance(READ_RETRY_INITIAL).await;
    assert!(poll!(&mut follower).is_pending());
    assert_eq!(
        &wire.requests.lock().unwrap()[before..],
        [ACK_ACTIVATION_OP, INSTALL_GENERATION_OP]
    );
    assert!(install.active().pins().next().is_none());
    advance(READ_RETRY_MAX).await;
    assert!(poll!(&mut follower).is_pending());
    assert_eq!(wire.active_at_ack.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn degraded_tagged_cold_start_records_blocks_before_fetching_unblocked_skill() {
    let root = ScratchDir::new("catalog-degraded-cold");
    let store = store(&root);
    let mut wire = Wire::default();
    let valid = skill(&mut wire, "@cortexkit/hello-skill", b"Still available");
    let cache = BlobCache::new(root.path().join("blobs"));
    let records = vectors(STATUS);
    let tagged = reply_bytes(vector_case(&records, "degraded_and_ready_blocked"));
    let raw: Value = serde_json::from_slice(tagged).unwrap();
    let revoked = raw["result"]["active"]["closure"]
        .as_array()
        .unwrap()
        .iter()
        .find(|pin| pin["name"] == "@example/hello-skill")
        .unwrap();
    let revoked: CatalogPin = serde_json::from_value(revoked.clone()).unwrap();
    let cold = InstallRoleConsumer::default();
    cold.attach_store(store.clone());
    wire.read_replies
        .lock()
        .unwrap()
        .push_back(Ok(tagged.to_vec()));
    cold.refresh(&cache, &wire).await.unwrap();
    assert_eq!(
        store
            .catalog_blocked_pin(&revoked.archive_sha256)
            .unwrap()
            .unwrap()
            .state,
        "revoked"
    );
    let InstallRoleReadState::Failed(error) = cold.read_state() else {
        panic!("the wire vector uses placeholder blob digests")
    };
    assert_eq!(error.code, "blob_unknown");
    assert_eq!(error.detail["sha256"], "55".repeat(32));

    // Replace only the available skill's placeholder digests with real package digests.
    let mut raw = raw;
    for generation in ["active", "ready"] {
        let value = &mut raw["result"][generation];
        let value = if generation == "ready" {
            &mut value[0]
        } else {
            value
        };
        for pin in value["closure"].as_array_mut().unwrap() {
            if pin["name"] == valid.name {
                pin["manifest_sha256"] = json!(valid.manifest_sha256);
                pin["archive_sha256"] = json!(valid.archive_sha256);
            }
        }
    }
    let cold = InstallRoleConsumer::default();
    cold.attach_store(store);
    wire.read_replies
        .lock()
        .unwrap()
        .push_back(Ok(serde_json::to_vec(&raw).unwrap()));
    cold.refresh(&cache, &wire).await.unwrap();
    let snapshot = cold.active();
    assert_eq!(snapshot.generation_id(), Some("generation:available"));
    assert_eq!(
        snapshot
            .pins()
            .map(|pin| pin.name.as_str())
            .collect::<Vec<_>>(),
        [valid.name.as_str()]
    );
    assert!(wire
        .requests
        .lock()
        .unwrap()
        .iter()
        .all(|op| op != ACK_ACTIVATION_OP));
}

#[tokio::test]
async fn withdrawn_is_served_and_a_block_binds_the_digest_not_the_name_or_incarnation() {
    let root = ScratchDir::new("catalog-digest-block");
    let store = store(&root);
    let cache = BlobCache::new(root.path().join("blobs"));
    let install = InstallRoleConsumer::default();
    install.attach_store(store.clone());
    let mut wire = Wire::default();
    let old = skill(&mut wire, "@example/skill", b"Old skill");
    let mut new = skill(
        &mut wire,
        "@example/skill",
        b"Different archive at the same name and version",
    );
    new.incarnation = Some("42".repeat(16));
    let mut active = generation("A", "active", &[old.clone()]);
    block(&mut active, &old, "withdrawn");
    wire.answer(active.clone(), vec![]);
    install.refresh(&cache, &wire).await.unwrap();
    assert_eq!(install.active().pins().collect::<Vec<_>>(), [&old]);
    assert_eq!(
        install.active().status(&old).unwrap().state,
        PinState::Withdrawn
    );
    assert!(store
        .catalog_blocked_pin(&old.archive_sha256)
        .unwrap()
        .is_none());

    wire.generations.lock().unwrap()["locked"][0]["incarnation"] = json!(new.incarnation);
    install.refresh(&cache, &wire).await.unwrap();
    assert!(
        install.active().pins().next().is_none(),
        "active at the old incarnation is not served"
    );

    let mut blocked = generation("obsolete", "ready", &[old.clone()]);
    block(&mut blocked, &old, "tombstoned");
    wire.answer(generation("B", "active", &[new.clone()]), vec![blocked]);
    wire.generations.lock().unwrap()["locked"][0]["incarnation"] = json!(new.incarnation);
    install.refresh(&cache, &wire).await.unwrap();
    assert_eq!(install.active().pins().collect::<Vec<_>>(), [&new]);
    assert_eq!(
        install.active().status(&old).unwrap().state,
        PinState::Tombstoned
    );
    assert!(install.active().status(&new).is_none());

    let writers = store.writer_access_call_count();
    let projection = store.catalog_projection_version();
    let selections = install.selection_changes();
    install.refresh(&cache, &wire).await.unwrap();
    assert_eq!(store.writer_access_call_count(), writers);
    assert_eq!(store.catalog_projection_version(), projection);
    assert!(!selections.has_changed().unwrap());
}

#[tokio::test]
async fn blocking_a_compiled_role_leaves_its_persona_unserved_but_keeps_other_roots() {
    let root = ScratchDir::new("catalog-blocked-role-base");
    let install = InstallRoleConsumer::default();
    let mut wire = Wire::default();
    let base = wire.package("@example/role-base", "1.0.0", b"Base role prompt");
    let head = persona(
        &mut wire,
        "@example/extends-role",
        json!({"extends":base.name}),
        json!({(base.name.clone()):"^1"}),
        b"Persona prompt",
    );
    let other = persona(
        &mut wire,
        "@example/separate",
        json!({}),
        json!({}),
        b"Unrelated persona",
    );
    let mut active = generation("A", "active", &[base.clone(), head.clone(), other.clone()]);
    let cache = BlobCache::new(root.path().join("blobs"));
    wire.answer(active.clone(), vec![]);
    install.refresh(&cache, &wire).await.unwrap();
    assert_eq!(
        install.active().persona(&head.name).unwrap().pin().chain[0].name,
        base.name
    );
    block(&mut active, &base, "revoked");
    wire.answer(active, vec![]);
    install.refresh(&cache, &wire).await.unwrap();
    assert!(install.active().persona(&head.name).is_none());
    assert!(install
        .active()
        .pins()
        .all(|pin| pin != &head && pin != &base));
    assert!(install.active().persona(&other.name).is_some());
}

#[tokio::test]
async fn same_version_material_is_retained_until_the_applied_plan_releases_it() {
    use prefrontal_core_store::{
        PersonaActivationInput, PersonaPointerWrite, PersonaRevisionWrite,
    };

    let root = ScratchDir::new("catalog-retired-persona");
    let store = store(&root);
    let cache = BlobCache::new(root.path().join("blobs"));
    let install = InstallRoleConsumer::default();
    install.attach_store(store.clone());
    let mut wire = Wire::default();
    let old = persona(
        &mut wire,
        "@example/head",
        json!({}),
        json!({}),
        b"Original prompt",
    );
    let new = persona(
        &mut wire,
        &old.name,
        json!({}),
        json!({}),
        b"Replacement prompt",
    );
    let apply = |material: &InstalledPersona| {
        let revision = material.revision();
        store
            .commit_persona_activation(&PersonaActivationInput {
                actor_subject: "agent_self".into(),
                actor_id: "agent_fixture".into(),
                selector: "agent:agent_fixture".into(),
                reason: "Test applied persona".into(),
                created_at: 1,
                changes: vec![PersonaPointerWrite {
                    target: "agent:agent_fixture".into(),
                    role: revision.payload.role.clone(),
                    source_revision_hash: revision.source_revision_hash.clone(),
                }],
                expected_active: None,
                revisions: vec![PersonaRevisionWrite {
                    source_revision_hash: revision.source_revision_hash.clone(),
                    role: revision.payload.role.clone(),
                    payload_json: revision.payload.canonical_json(),
                    template_bundle_json: revision.template_bundle_json(),
                    created_at: 1,
                }],
                renders: vec![],
                fail_after_pointer_writes: None,
            })
            .unwrap();
    };

    wire.answer(generation("old", "active", &[old.clone()]), vec![]);
    install.refresh(&cache, &wire).await.unwrap();
    let old_snapshot = install.active();
    let applied = old_snapshot.persona(&old.name).unwrap();
    apply(applied);
    wire.answer(generation("new", "active", &[new.clone()]), vec![]);
    install.refresh(&cache, &wire).await.unwrap();
    let new_snapshot = install.active();
    let current = new_snapshot.persona(&new.name).unwrap();
    assert_eq!(applied.pin().head.version, current.pin().head.version);
    assert_ne!(applied.material_key(), current.material_key());
    assert!(install
        .progress
        .lock()
        .await
        .retired
        .contains_key(applied.material_key()));
    assert!(cache.read(&old.archive_sha256).unwrap().is_some());

    apply(current);
    install.reclaim(&cache).await;
    assert!(install.progress.lock().await.retired.is_empty());
    assert!(cache.read(&old.archive_sha256).unwrap().is_none());
    assert!(cache.read(&new.archive_sha256).unwrap().is_some());
}

#[tokio::test]
async fn one_install_run_reads_and_checks_each_package_once() {
    use crate::catalog_blob::CACHE_READ_ATTEMPTS;

    let root = ScratchDir::new("catalog-one-read-per-package");
    let install = Arc::new(InstallRoleConsumer::default());
    let cache = BlobCache::new(root.path().join("blobs"));
    let mut wire = Wire {
        consumer: Some(install.clone()),
        ..Wire::default()
    };
    let mut worker = wire.package("@example/worker", "1.0.0", b"Worker text.");
    worker.root = true;
    let delegates = json!({(CONTRACT): worker.name});
    let base = persona(
        &mut wire,
        "@example/base",
        json!({"delegates_to": delegates}),
        json!({"@example/worker": "^1"}),
        b"Base text.",
    );
    let derived = persona(
        &mut wire,
        "@example/derived",
        json!({"extends": base.name, "delegates_to": delegates}),
        json!({"@example/base": "^1", "@example/worker": "^1"}),
        b"Derived text.",
    );
    let added = persona(&mut wire, "@example/added", json!({}), json!({}), b"Added.");
    let active = [worker.clone(), base.clone(), derived.clone()];
    let ready = [worker.clone(), base, derived.clone(), added.clone()];
    wire.answer(
        generation("active", "active", &active),
        vec![generation("ready", "ready", &ready)],
    );

    CACHE_READ_ATTEMPTS.set(0);
    install.refresh(&cache, &wire).await.unwrap();

    let installed = install.active();
    assert_eq!(installed.generation_id(), Some("ready"));
    assert!(installed.persona(&derived.name).is_some());
    assert!(installed.persona(&added.name).is_some());
    assert_eq!(installed.role(CONTRACT), Some(&worker));
    // A manifest and an archive of four packages, although the role belongs to
    // two personas and to the installed roles, and both generations hold it.
    assert_eq!(CACHE_READ_ATTEMPTS.get(), 8);
}
