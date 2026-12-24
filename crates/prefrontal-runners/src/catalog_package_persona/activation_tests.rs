use super::*;

#[path = "reconcile_tests.rs"]
mod reconcile_tests;

fn wire(packages: &[&TestPackage]) -> Arc<FixtureWire> {
    Arc::new(FixtureWire {
        blobs: packages
            .iter()
            .flat_map(|package| package.blobs.clone())
            .collect(),
        ..Default::default()
    })
}

async fn prefetch(
    consumer: &CatalogConsumer,
    packages: &[&TestPackage],
    roots: &[&str],
) -> Result<Value, CatalogRefusal> {
    let pins: Vec<_> = packages
        .iter()
        .map(|package| install_pin(package, roots))
        .collect();
    consumer
        .internal(
            Some(&Principal::Reserved {
                module_id: "entorhinal".into(),
            }),
            PREFETCH_OP,
            json!({"generation_id":"gen:prefetch", "packages":pins}),
        )
        .await
}

const INSTALL_INCARNATION: &str = "fixture-incarnation";

fn install_pin(package: &TestPackage, roots: &[&str]) -> CatalogPin {
    let mut pin = package.pin.clone();
    pin.incarnation = Some(INSTALL_INCARNATION.into());
    pin.root = roots.contains(&pin.name.as_str());
    pin
}

fn install_generation(id: &str, state: &str, packages: &[&TestPackage], roots: &[&str]) -> Value {
    let closure: Vec<_> = packages
        .iter()
        .map(|package| install_pin(package, roots))
        .collect();
    json!({"target":"install", "generation_id":id, "state":state, "closure":closure,
        "pin_digest":"c".repeat(64), "pinned_status":[]})
}

fn answer_install(wire: &FixtureWire, generation: u64, active: Value, ready: Vec<Value>) {
    let locked: Vec<_> = ready.last().unwrap_or(&active)["closure"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|pin| json!({"name":pin["name"],"incarnation":pin["incarnation"]}))
        .collect();
    *wire.reply.lock().unwrap() =
        json!({"generation":generation,"locked":locked,"active":active,"ready":ready});
}

#[tokio::test]
async fn install_prefetch_verifies_each_pin_and_a_fresh_consumer_publishes_without_blob_rpcs() {
    let root = root();
    let base = root_persona("@example/base");
    let head = persona_with(
        "@example/fork",
        json!({"extends": base.pin.name, "memory_profile": "@example/memory",
            "delegates_to": {"prefrontal/worker.swe@1": "@example/role-mason"}}),
        b"The fork system text.",
    );
    let role = pack(
        PackageKind::Role,
        "@example/role-mason",
        json!({"prompt": PROMPT, "implements": "prefrontal/worker.swe@1", "capabilities": ["code.read/v1", "code.edit/v1"]}),
        &[(PROMPT, b"Worker fixture")],
    );
    let packages = [&head, &base, &role];
    let roots = [head.pin.name.as_str()];
    let wire = wire(&packages);
    let consumer = reader(root.path(), wire.clone());
    assert_eq!(
        prefetch(&consumer, &packages, &roots).await.unwrap(),
        json!({"ready": true})
    );
    assert_eq!(wire.calls.load(Ordering::SeqCst), 6);
    let bytes_and_times = || -> BTreeMap<_, _> {
        wire.blobs
            .keys()
            .map(|digest| {
                let path = root.path().join("blobs").join(digest);
                (
                    digest,
                    (
                        std::fs::read(&path).unwrap(),
                        path.metadata().unwrap().modified().unwrap(),
                    ),
                )
            })
            .collect()
    };
    let cached = bytes_and_times();
    assert!(cached
        .iter()
        .all(|(digest, (bytes, _))| bytes == &wire.blobs[*digest]));
    prefetch(&consumer, &packages, &roots).await.unwrap();
    assert_eq!(wire.calls.load(Ordering::SeqCst), 6);
    assert_eq!(bytes_and_times(), cached);

    let fresh_wire = self::wire(&[]); // There is no blob service behind the fresh consumer.
    let generation = install_generation("gen:one", "ready", &packages, &roots);
    answer_install(&fresh_wire, 1, Value::Null, vec![generation.clone()]);
    let fresh = reader(root.path(), fresh_wire.clone());
    fresh.read_install_target().await.unwrap();
    assert_eq!(fresh_wire.calls.load(Ordering::SeqCst), 2);
    assert_eq!(fresh_wire.acks.load(Ordering::SeqCst), 1);
    let published = fresh.installed_packages();
    let material = published.persona(&head.pin.name).unwrap();
    let pin = material.revision().payload.catalog_pin.as_ref().unwrap();
    assert_eq!(pin.head.name, head.pin.name);
    assert_eq!(pin.chain[0].name, base.pin.name);
    assert!(published.persona(&base.pin.name).is_none());
    let cold_root = self::root();
    answer_install(&wire, 1, Value::Null, vec![generation]);
    let cold = reader(cold_root.path(), wire);
    cold.read_install_target().await.unwrap();
    assert_eq!(
        cold.installed_packages()
            .persona(&head.pin.name)
            .unwrap()
            .material_key(),
        material.material_key()
    );
}

#[tokio::test]
async fn install_worker_delegates_follow_effective_layers_and_survive_failed_reads() {
    use crate::catalog_generation::{PinState, PinnedStatus};
    use crate::persona::role::contract::workers::worker_contract;
    use crate::persona::role::launch::WorkerRoleSource;

    let contract = worker_contract("prefrontal/worker.swe@1").unwrap();
    let role = |name| {
        pack(
            PackageKind::Role,
            name,
            json!({"prompt": PROMPT, "implements": contract.id, "capabilities": ["code.read/v1", "code.edit/v1"]}),
            &[(PROMPT, b"Catalog marker {{ agent.name }}")],
        )
    };
    let a = role("@example/role-a");
    let b = role("@example/role-b");
    let base = persona_with(
        "@example/base",
        json!({"extends":a.pin.name,"delegates_to": {(contract.id): a.pin.name}}),
        b"Base persona.",
    );
    let child = |name, delegate| {
        persona_with(
            name,
            json!({"extends": base.pin.name, "delegates_to": {(contract.id): delegate}}),
            b"Child persona.",
        )
    };
    let fork = child("@example/fork", json!(b.pin.name));
    let cleared = child("@example/clear", Value::Null);
    let root = root();
    let store = Arc::new(store(root.path()));
    let wire = wire(&[&a, &b, &base, &fork, &cleared]);
    let consumer = reader(root.path(), wire.clone());
    consumer.attach_install_store(Arc::clone(&store));
    let agent = "agent_fixture";
    let other = "agent_other";
    let select_persona = |persona: &TestPackage| {
        store.with_board_write_for_test(|conn| conn.execute(
            "INSERT INTO agent_configuration(agent_id,persona_id,persona_incarnation,revision,updated_at_ms,updated_by)
             VALUES (?1,?2,?3,1,1,'person') ON CONFLICT(agent_id) DO UPDATE SET
               persona_id=excluded.persona_id,persona_incarnation=excluded.persona_incarnation,revision=revision+1",
            [agent, persona.pin.name.as_str(), INSTALL_INCARNATION],
        )).unwrap();
    };
    select_persona(&base);

    assert!(consumer.persona_effective_role_delegates(agent).is_none());
    answer_install(
        &wire,
        1,
        install_generation("base", "active", &[&a, &base], &[&base.pin.name]),
        vec![],
    );
    consumer.read_install_target().await.unwrap();
    assert_eq!(
        consumer
            .persona_effective_role_delegates(agent)
            .unwrap()
            .get(contract.id),
        Some(&install_pin(&a, &[]))
    );
    let installed = consumer.installed_packages();
    let prior = consumer
        .select_worker_role(contract, &installed, Some(agent), None)
        .unwrap();
    assert_eq!(prior.choice.source, WorkerRoleSource::Persona);
    let cross_owner = consumer
        .select_worker_role(contract, &installed, Some(other), Some(&prior.choice))
        .unwrap();
    assert_eq!(cross_owner.choice, prior.choice);
    assert!(!cross_owner.reselected);

    let restarted = reader(root.path(), wire.clone());
    restarted.attach_install_store(Arc::clone(&store));
    let unread = restarted
        .select_worker_role(contract, &installed, Some(other), Some(&prior.choice))
        .unwrap_err();
    assert_eq!(unread.code, "catalog_roles_unavailable");
    assert!(unread.retryable);
    assert_eq!(unread.details["retry_after_ms"], 5000);
    let launch = consumer.catalog_role_launch(&prior).unwrap().unwrap();
    assert_eq!(launch.capabilities(), ["code.read/v1", "code.edit/v1"]);
    assert!(launch
        .render(
            "mason",
            crate::persona::role::contract::workers::ResultChannel::Text,
            &json!({"agent":{"name":"current worker"}}),
            None,
            |_| vec![("status".into(), ())],
            |_| (),
        )
        .unwrap()
        .material
        .fixed_prefix()
        .starts_with("Catalog marker current worker\n\n"));

    let chosen = |frozen| {
        consumer
            .select_worker_role(
                contract,
                &consumer.installed_packages(),
                Some(agent),
                frozen,
            )
            .unwrap()
    };
    select_persona(&fork);
    answer_install(
        &wire,
        2,
        install_generation(
            "overridden",
            "active",
            &[&a, &b, &base, &fork],
            &[&fork.pin.name],
        ),
        vec![],
    );
    consumer.read_install_target().await.unwrap();
    let replaced = chosen(Some(&prior.choice));
    assert!(replaced.reselected);
    assert_eq!(replaced.choice.id, "@example/role-b@1.2.3");

    wire.offline.store(true, Ordering::SeqCst);
    assert_eq!(
        consumer.read_install_target().await.unwrap_err().code,
        "catalog_unavailable"
    );
    assert_eq!(chosen(None).choice, replaced.choice);
    wire.offline.store(false, Ordering::SeqCst);

    let mut revoked = install_generation(
        "revoked",
        "degraded",
        &[&a, &b, &base, &fork],
        &[&fork.pin.name],
    );
    revoked["pinned_status"] = json!([PinnedStatus {
        name: b.pin.name.clone(),
        version: b.pin.version.clone(),
        state: PinState::Revoked,
        reason: None,
        stale_since_ms: None,
    }]);
    for (journal, generation, persona) in [
        (3, revoked, &fork),
        (
            4,
            install_generation("removed", "active", &[&a, &base, &fork], &[&fork.pin.name]),
            &fork,
        ),
        (
            5,
            install_generation(
                "cleared",
                "active",
                &[&a, &base, &cleared],
                &[&cleared.pin.name],
            ),
            &cleared,
        ),
    ] {
        select_persona(persona);
        answer_install(&wire, journal, generation, vec![]);
        consumer.read_install_target().await.unwrap();
        let delegates = consumer
            .persona_effective_role_delegates(agent)
            .unwrap_or_else(|| panic!("generation {journal} should still be authoritative"));
        assert!(
            delegates.is_empty(),
            "generation {journal} must not inherit the base delegate"
        );
        let selection = chosen(Some(&replaced.choice));
        assert_eq!(selection.choice.source, WorkerRoleSource::Builtin);
        assert!(selection.reselected);
    }
}

#[tokio::test]
async fn install_target_does_not_ack_or_publish_corrupt_or_revoked_personas() {
    let root = root();
    let store = Arc::new(store(root.path()));
    let head = root_persona("@example/fork");
    let wire = wire(&[&head]);
    let consumer = reader(root.path(), wire.clone());
    consumer.attach_install_store(Arc::clone(&store));
    let roots = [head.pin.name.as_str()];
    prefetch(&consumer, &[&head], &roots).await.unwrap();
    std::fs::write(
        root.path().join("blobs").join(&head.pin.archive_sha256),
        b"corrupt",
    )
    .unwrap();
    let mut generation = install_generation("gen:bad", "ready", &[&head], &roots);
    answer_install(&wire, 1, Value::Null, vec![generation.clone()]);
    // The read applies the lock even though local verification cannot publish it.
    assert_eq!(consumer.read_install_target().await.unwrap().generation, 1);
    assert!(consumer
        .installed_packages()
        .persona(&head.pin.name)
        .is_none());
    assert_eq!(wire.acks.load(Ordering::SeqCst), 0);

    std::fs::write(
        root.path().join("blobs").join(&head.pin.archive_sha256),
        &head.blobs[&head.pin.archive_sha256],
    )
    .unwrap();
    generation["pinned_status"] = json!([{
        "name": head.pin.name, "version": head.pin.version, "state": "revoked",
    }]);
    answer_install(&wire, 2, Value::Null, vec![generation]);
    assert_eq!(consumer.read_install_target().await.unwrap().generation, 2);
    assert!(consumer
        .installed_packages()
        .persona(&head.pin.name)
        .is_none());
    assert_eq!(wire.acks.load(Ordering::SeqCst), 0);
    assert_eq!(
        store
            .active_persona_revision("agent:agent_fixture")
            .unwrap(),
        None
    );
    assert!(store
        .catalog_blocked_pin(&head.pin.archive_sha256)
        .unwrap()
        .is_some());
}

#[tokio::test]
async fn install_prefetch_checks_the_full_persona_closure() {
    let root = root();
    let invalid = persona("@example/invalid", "@example/missing-base");
    let wire = wire(&[&invalid]);
    let consumer = reader(root.path(), wire);
    let refusal = prefetch(&consumer, &[&invalid], &[invalid.pin.name.as_str()])
        .await
        .unwrap_err();
    assert_eq!(refusal.code, "persona_base_unknown");
    assert!(consumer
        .installed_packages()
        .persona(&invalid.pin.name)
        .is_none());
}

fn cached_objects(consumer: &CatalogConsumer, package: &TestPackage) -> Vec<bool> {
    package
        .blobs
        .keys()
        .map(|digest| consumer.cache.read(digest).unwrap().is_some())
        .collect()
}

#[tokio::test]
async fn install_cleanup_preserves_objects_shared_by_published_roots_and_unrelated_blobs() {
    let root = root();
    let store = Arc::new(store(root.path()));
    let shared = root_persona("@example/shared");
    let left = persona("@example/left", &shared.pin.name);
    let right = persona("@example/right", &shared.pin.name);
    let prefetched = root_persona("@example/prefetched");
    let skill = skill("@example/skill");
    let flow = flow();
    let wire = wire(&[&shared, &left, &right, &prefetched, &skill, &flow]);
    let consumer = reader(root.path(), wire.clone());
    consumer.attach_install_store(store);
    prefetch(
        &consumer,
        &[&prefetched, &skill],
        &[&prefetched.pin.name, &skill.pin.name],
    )
    .await
    .unwrap();
    for (digest, bytes) in &flow.blobs {
        consumer.cache.store(digest, bytes).unwrap();
    }

    answer_install(
        &wire,
        1,
        install_generation(
            "both",
            "active",
            &[&shared, &left, &right],
            &[&left.pin.name, &right.pin.name],
        ),
        vec![],
    );
    consumer.read_install_target().await.unwrap();
    assert!(consumer
        .installed_packages()
        .persona(&left.pin.name)
        .is_some());
    assert!(consumer
        .installed_packages()
        .persona(&right.pin.name)
        .is_some());
    assert_eq!(cached_objects(&consumer, &shared), vec![true; 2]);

    answer_install(
        &wire,
        2,
        install_generation("right", "active", &[&shared, &right], &[&right.pin.name]),
        vec![],
    );
    consumer.read_install_target().await.unwrap();
    assert!(consumer
        .installed_packages()
        .persona(&right.pin.name)
        .is_some());
    assert_eq!(cached_objects(&consumer, &left), vec![false; 2]);
    assert_eq!(cached_objects(&consumer, &shared), vec![true; 2]);

    answer_install(&wire, 3, Value::Null, vec![]);
    consumer.read_install_target().await.unwrap();
    for package in [&shared, &right] {
        assert_eq!(cached_objects(&consumer, package), vec![false; 2]);
    }
    for package in [&prefetched, &skill, &flow] {
        assert_eq!(cached_objects(&consumer, package), vec![true; 2]);
    }
}
