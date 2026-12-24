use std::sync::atomic::{AtomicUsize, Ordering};

use prefrontal_core_store::agent_registry::{
    AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
};
use prefrontal_core_store::catalog_use::{PackageUse, Uses};
use prefrontal_core_store::entorhinal_residence::EntorhinalResidence;
use prefrontal_test_support::ScratchDir;

use super::*;
use crate::bus::entorhinal_changes::Refresh;
use crate::catalog_blob::BlobCache;
use crate::catalog_install::INSTALL_GENERATION_OP;

const AGENT: &str = "agent_0000000000000042";

fn package() -> PackageUse {
    PackageUse {
        package: "@example/catalog-use".into(),
        incarnation: "initial".into(),
    }
}

#[test]
fn catalog_use_wire_matches_tagged_delta_and_sync_shapes() {
    for (operation, expected) in [
        (
            Operation::Set {
                user: AGENT.into(),
                package: package(),
            },
            include_str!("../../../../test-vectors/catalog-use-v1/use-set.json"),
        ),
        (
            Operation::Clear {
                user: AGENT.into(),
                package: package(),
            },
            include_str!("../../../../test-vectors/catalog-use-v1/use-clear.json"),
        ),
        (
            Operation::Sync {
                users: BTreeMap::from([(
                    AGENT.into(),
                    Uses {
                        persona: Some(package()),
                        skills: BTreeSet::new(),
                    },
                )]),
                seen: vec![package()],
            },
            include_str!("../../../../test-vectors/catalog-use-v1/use-sync.json"),
        ),
    ] {
        let (method, params) = encode(&Request {
            key: "fixture".into(),
            operation,
        });
        assert_eq!(
            json!({"method":method,"params":params}),
            serde_json::from_str::<Value>(expected).unwrap()
        );
        if method != "catalog.use_sync" {
            assert!(params.get("users").is_none());
            assert!(params.get("seen").is_none());
            assert!(params.get("uses").is_none());
        }
    }
}

struct RefusingWire(CatalogRefusal);

#[async_trait::async_trait]
impl CatalogWire for RefusingWire {
    async fn call(&self, _: &str, _: Value) -> Result<Vec<u8>, CatalogRefusal> {
        Err(self.0.clone())
    }
}

#[tokio::test]
async fn catalog_use_only_transport_and_old_peer_retry_the_same_request() {
    let request = Request {
        key: "fixture".into(),
        operation: Operation::Clear {
            user: AGENT.into(),
            package: package(),
        },
    };
    let users = json!({"users": [agent(AGENT)]});
    for (code, detail, expected) in [
        ("catalog_unavailable", Value::Null, Outcome::Retry),
        ("peer_build_too_old", Value::Null, Outcome::Retry),
        (
            "package_not_installed",
            json!({"packages":[package().package]}),
            Outcome::ReadAgain,
        ),
        (
            "use_stale",
            json!({"packages": [package()]}),
            Outcome::ReadAgain,
        ),
        (
            "use_user_not_resident",
            users.clone(),
            Outcome::NotResident(BTreeSet::from([AGENT.into()])),
        ),
        (
            "user_not_found",
            users,
            Outcome::Missing(BTreeSet::from([AGENT.into()])),
        ),
        ("use_conflict", Value::Null, Outcome::Refused),
        ("owner_mismatch", Value::Null, Outcome::Refused),
    ] {
        let wire = RefusingWire(CatalogRefusal::named(code, detail));
        assert_eq!(send(&wire, &request).await, expected, "{code}");
    }
}

struct InstallWire {
    journal: AtomicUsize,
    reads: AtomicUsize,
    sends: AtomicUsize,
    refusal: &'static str,
}

#[async_trait::async_trait]
impl CatalogWire for InstallWire {
    async fn call(&self, method: &str, _: Value) -> Result<Vec<u8>, CatalogRefusal> {
        if method == INSTALL_GENERATION_OP {
            self.reads.fetch_add(1, Ordering::SeqCst);
            let package = package();
            Ok(serde_json::to_vec(&json!({"result": {
                "generation": self.journal.load(Ordering::SeqCst),
                "locked": [{"name":package.package,"incarnation":package.incarnation}],
                "active": null, "ready": []
            }}))
            .unwrap())
        } else {
            assert_eq!(method, "catalog.use_sync");
            self.sends.fetch_add(1, Ordering::SeqCst);
            Err(CatalogRefusal::named(self.refusal, Value::Null))
        }
    }
}

fn install_fixture(
    root: &ScratchDir,
    refusal: &'static str,
) -> (CatalogConsumer, Arc<AlfonsoCoreStore>, Arc<InstallWire>) {
    let store = Arc::new(
        prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
            "catalog-use-install-read",
            root.path().join("core.sqlite").to_string_lossy(),
        ))
        .unwrap(),
    );
    let machine = store.ensure_local_machine_binding().unwrap();
    let head = store
        .create_agent_row(&CreateAgentRow {
            name: "catalog-use".into(),
            tag: "fixture".into(),
            role: AgentRole::Head,
            project_id: Some("fixture".into()),
            workspace_id: None,
            persona_ref: None,
            residence: AgentResidence {
                machine_id: machine.machine_id,
                harness: ResidenceHarness::OpenCode2,
                address_json: json!({"session":"ses_catalog"}).to_string(),
                epoch: 0,
                state: ResidenceState::Live,
            },
            created_at_ms: 1,
        })
        .unwrap();
    store
        .record_entorhinal_residence_with_move_state(
            &EntorhinalResidence {
                agent_id: head.agent_id,
                status: "held_here".into(),
                holder: Some("fixture".into()),
                holder_box: None,
                holder_name: None,
                epoch: 1,
                observed_at_ms: 1,
            },
            Some(false),
        )
        .unwrap();
    let wire = Arc::new(InstallWire {
        journal: AtomicUsize::new(7),
        reads: AtomicUsize::new(0),
        sends: AtomicUsize::new(0),
        refusal,
    });
    let catalog = CatalogConsumer::new(wire.clone(), BlobCache::new(root.path().join("blobs")));
    catalog.attach_install_store(Arc::clone(&store));
    (catalog, store, wire)
}

fn use_candidate(store: &AlfonsoCoreStore, agent: &str) -> Option<Candidate> {
    Some(Candidate {
        agent_id: agent.into(),
        inputs: store.catalog_plan_inputs(agent).unwrap(),
        uses: Uses {
            skills: BTreeSet::from([package()]),
            ..Uses::default()
        },
    })
}

#[tokio::test]
async fn catalog_use_identical_install_reads_do_not_resend_refusal() {
    let root = ScratchDir::new("catalog-use-refused-install-read");
    let (catalog, store, wire) = install_fixture(&root, "use_conflict");
    let resolve =
        |_: &InstalledPackages, _: &BTreeMap<String, String>, id: &str| use_candidate(&store, id);
    let reread = || panic!("a permanent refusal does not require an install read");
    catalog.read_install_target().await.unwrap();
    pass(&catalog, &store, &resolve, &reread).await.unwrap();
    assert_eq!(wire.sends.load(Ordering::SeqCst), 1);

    for _ in 0..12 {
        catalog.read_install_target().await.unwrap();
        // Even independently woken planning must still recognize the refusal.
        pass(&catalog, &store, &resolve, &reread).await.unwrap();
        assert_eq!(wire.sends.load(Ordering::SeqCst), 1);
    }

    wire.journal.fetch_add(1, Ordering::SeqCst);
    catalog.read_install_target().await.unwrap();
    pass(&catalog, &store, &resolve, &reread).await.unwrap();
    assert_eq!(wire.sends.load(Ordering::SeqCst), 2);
}

#[tokio::test(start_paused = true)]
async fn catalog_use_stale_reply_retries_after_identical_install_read() {
    let root = ScratchDir::new("catalog-use-stale-install-read");
    let (catalog, store, wire) = install_fixture(&root, "use_stale");
    let wake = Refresh::default();
    let mut install = Box::pin(catalog.follow_install_roles(&wake));
    assert!(futures_util::poll!(&mut install).is_pending());
    let projection = store.catalog_projection_version();
    let resolve =
        |_: &InstalledPackages, _: &BTreeMap<String, String>, id: &str| use_candidate(&store, id);
    let mut uses = Box::pin(catalog.follow_catalog_uses(&store, resolve));
    assert!(futures_util::poll!(&mut uses).is_pending());
    assert_eq!(wire.sends.load(Ordering::SeqCst), 1);
    assert!(store.catalog_use_read_due().unwrap());

    assert!(futures_util::poll!(&mut install).is_pending());
    assert_eq!(wire.reads.load(Ordering::SeqCst), 2);
    assert!(!store.catalog_use_read_due().unwrap());
    assert_eq!(store.catalog_projection_version(), projection);
    assert!(futures_util::poll!(&mut uses).is_pending());
    assert_eq!(wire.sends.load(Ordering::SeqCst), 2);
}
