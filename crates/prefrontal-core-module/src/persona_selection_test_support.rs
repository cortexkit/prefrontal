use serde_json::{json, Value};
use std::{
    path::Path,
    sync::{Arc, Mutex},
};

use prefrontal_base::catalog_consumer::CatalogConsumer;

use super::manager_runtime::ManagerRuntime;

#[derive(Default)]
struct PersonaInstallWire {
    generation: Mutex<Value>,
    /// Flow rows given by a test, and the flows among the packages it published.
    listed: Mutex<Vec<Value>>,
    flow_pins: Mutex<Vec<Value>>,
}

impl PersonaInstallWire {
    fn installed(&self) -> Value {
        let mut rows = self.listed.lock().unwrap().clone();
        for flow in self.flow_pins.lock().unwrap().iter() {
            if !rows.iter().any(|row| row["name"] == flow["name"]) {
                rows.push(json!({"name":flow["name"],"version":flow["version"],
                    "kind":"flow","here":"active"}));
            }
        }
        json!({"result":{"packages":rows}})
    }
}

#[subc_client_rs::async_trait]
impl prefrontal_base::catalog_blob::CatalogWire for PersonaInstallWire {
    async fn call(
        &self,
        method: &str,
        _: Value,
    ) -> Result<Vec<u8>, prefrontal_base::catalog_generation::CatalogRefusal> {
        let reply = match method {
            "catalog.install_generation" => self.generation.lock().unwrap().clone(),
            prefrontal_base::catalog_consumer::INSTALLED_OP => self.installed(),
            other => panic!("unexpected catalog method {other}"),
        };
        Ok(serde_json::to_vec(&reply).unwrap())
    }
}

pub async fn publish_picker_catalog(manager: &ManagerRuntime, root: &Path) -> CatalogFixture {
    let fixture = catalog_fixture(manager, root);
    fixture.publish(3, &picker_catalog_pins(root)).await;
    assert!(fixture
        .consumer
        .installed_packages()
        .persona_pin("@example/persona")
        .is_some());
    fixture
}

pub fn picker_catalog_pins(root: &Path) -> [Value; 3] {
    [
        default_persona_pin(root),
        picker_pin(
            root,
            "@example/persona",
            "Catalog persona.\nSecond line.",
            None,
            Some("@example/base"),
            true,
        ),
        picker_pin(root, "@example/base", "Catalog base.", None, None, false),
    ]
}

pub fn default_persona_pin(root: &Path) -> Value {
    picker_pin(
        root,
        prefrontal_base::persona::catalog::loader::DEFAULT_HEAD_PERSONA,
        "Default catalog test persona.",
        Some("SWE head"),
        None,
        true,
    )
}

/// Seed the revision and signature left by an applied plan. Serve-only tests
/// do not need a live install reader or a runner to fetch this stored material.
pub fn seed_applied_head_persona(store: &prefrontal_core_store::AlfonsoCoreStore, agent: &str) {
    use prefrontal_base::{
        catalog_install::InstalledPackages, persona::catalog::loader::DEFAULT_HEAD_PERSONA,
    };
    use prefrontal_core_store::{
        catalog_plan::Signature, PersonaActivationInput, PersonaPointerWrite, PersonaRevisionWrite,
    };

    let installed = InstalledPackages::from_test_head_manifest(include_str!(
        "agent_configuration/configuration-fixture.md"
    ));
    let persona = installed.persona(DEFAULT_HEAD_PERSONA).unwrap();
    let revision = persona.revision();
    let target = format!("agent:{agent}");
    store
        .commit_persona_activation(&PersonaActivationInput {
            actor_subject: "operator".into(),
            actor_id: "test".into(),
            selector: target.clone(),
            reason: "apply fixture persona".into(),
            created_at: 1,
            changes: vec![PersonaPointerWrite {
                target,
                role: revision.payload.role.clone(),
                source_revision_hash: revision.source_revision_hash.clone(),
            }],
            expected_active: None,
            revisions: vec![PersonaRevisionWrite {
                role: revision.payload.role.clone(),
                source_revision_hash: revision.source_revision_hash.clone(),
                payload_json: revision.payload.canonical_json(),
                template_bundle_json: revision.template_bundle_json(),
                created_at: 1,
            }],
            renders: vec![],
            fail_after_pointer_writes: None,
        })
        .unwrap();
    let signature = serde_json::to_string(&Signature {
        persona: DEFAULT_HEAD_PERSONA.into(),
        material_key: Some(persona.material_key().into()),
        pins: Default::default(),
        plugin_pins: Default::default(),
    })
    .unwrap();
    store
        .with_board_write_for_test(|db| {
            db.execute(
                "INSERT INTO catalog_plan_applied VALUES (?1,?2)",
                [agent, &signature],
            )
        })
        .unwrap();
}

pub const PRIVATE_PARENT: &str = "@example/persona-parent";
pub const INHERITED_FLOW: &str = "@example/flow-inherited";
pub const PRIVATE_DEP_VERSION: &str = "1.2.3";

pub fn private_parent_flow_pins(root: &Path) -> [Value; 2] {
    let parent = package_pin(
        root,
        json!({
            "schema":"ck-package/v1", "name":PRIVATE_PARENT, "version":PRIVATE_DEP_VERSION,
            "kind":"persona", "summary":"Ancestor", "license":"MIT", "source":"https://example.test/",
            "requires":{"capabilities":[],"packages":{(INHERITED_FLOW):"=1.2.3"}},
            "body":{"prompt":"PROMPT.md","capabilities":[],"skills":[],
                    "flows":[{"flow":INHERITED_FLOW,"need":"optional"}]},
        }),
        None,
        "Inherited instructions.\n",
        false,
    );
    let flow = json!({"name":INHERITED_FLOW,"kind":"flow","version":PRIVATE_DEP_VERSION,
        "root":false,"incarnation":"42".repeat(16),"manifest_sha256":"11".repeat(32),
        "archive_sha256":"22".repeat(32),"publisher_fingerprint":"03".repeat(32)});
    [parent, flow]
}

pub fn private_persona_layer(
    prompt: &str,
    extends: Option<&str>,
) -> prefrontal_base::persona::private::AuthoredLayer {
    let mut body = json!({"prompt":"PROMPT.md","capabilities":[],"skills":[],"flows":[]});
    if let Some(extends) = extends {
        body["extends"] = json!(extends);
    }
    prefrontal_base::persona::private::AuthoredLayer {
        slug: "private-fixture".into(),
        title: "Private fixture".into(),
        summary: "Private dependency fixture".into(),
        prompt: prompt.into(),
        body,
        requires: None,
    }
}

fn picker_pin(
    root: &Path,
    name: &str,
    summary: &str,
    title: Option<&str>,
    extends: Option<&str>,
    direct: bool,
) -> Value {
    let mut manifest = json!({
        "schema":"ck-package/v1", "name": name, "version":"1.2.3", "kind":"persona",
        "summary":summary, "license":"MIT", "source":"https://example.test/personas",
        "requires":{"capabilities":[],"packages":extends.map(|base| std::collections::BTreeMap::from([(base,"^1")])).unwrap_or_default()},
        "body":{"prompt":"prompt.jinja","capabilities":[],"skills":[],"flows":[]},
    });
    if let Some(title) = title {
        manifest["title"] = json!(title);
    }
    package_pin(root, manifest, extends, "Catalog picker fixture.", direct)
}

pub fn package_pin(
    root: &Path,
    mut manifest: Value,
    extends: Option<&str>,
    prompt: &str,
    direct: bool,
) -> Value {
    if let Some(base) = extends {
        manifest["body"]["extends"] = json!(base);
    }
    let file = manifest["body"]["prompt"].as_str().unwrap().to_owned();
    manifest["files"] = json!([{"path":file,"sha256":prefrontal_base::catalog_blob::digest(prompt.as_bytes()),"bytes":prompt.len()}]);
    package_pin_from_bytes(
        root,
        &serde_json::to_vec(&manifest).unwrap(),
        prompt.as_bytes(),
        direct,
    )
}

pub fn package_pin_from_bytes(root: &Path, manifest: &[u8], prompt: &[u8], direct: bool) -> Value {
    use prefrontal_base::catalog_blob::digest;

    let dir = root.join("store.catalog-blobs");
    std::fs::create_dir_all(&dir).unwrap();
    let package: Value = serde_json::from_slice(manifest).unwrap();
    let file = package["body"]["prompt"]
        .as_str()
        .or_else(|| package["body"]["entry"].as_str())
        .unwrap();
    let mut archive = Vec::new();
    for (path, bytes) in [("ck.json", manifest), (file, prompt)] {
        let mut header = [0u8; 512];
        header[..path.len()].copy_from_slice(path.as_bytes());
        header[124..136].copy_from_slice(format!("{:011o}\0", bytes.len()).as_bytes());
        header[156] = b'0';
        header[257..265].copy_from_slice(b"ustar\x0000");
        header[148..156].fill(b' ');
        let sum: usize = header.iter().map(|b| usize::from(*b)).sum();
        header[148..156].copy_from_slice(format!("{sum:06o}\0 ").as_bytes());
        archive.extend(header);
        archive.extend_from_slice(bytes);
        archive.resize(archive.len().div_ceil(512) * 512, 0);
    }
    archive.resize(archive.len() + 1024, 0);
    let manifest_sha256 = digest(manifest);
    let archive_sha256 = digest(&archive);
    std::fs::write(dir.join(&manifest_sha256), manifest).unwrap();
    std::fs::write(dir.join(&archive_sha256), archive).unwrap();
    json!({"name":package["name"],"kind":package["kind"],"version":package["version"],"incarnation":"41".repeat(16),
            "root":direct,"manifest_sha256":manifest_sha256,"archive_sha256":archive_sha256,
            "publisher_fingerprint":"03".repeat(32)})
}

pub async fn publish_catalog(
    manager: &ManagerRuntime,
    root: &Path,
    pins: &[Value],
) -> Arc<CatalogConsumer> {
    let fixture = catalog_fixture(manager, root);
    fixture.publish(3, pins).await;
    fixture.consumer
}

pub struct CatalogFixture {
    pub consumer: Arc<CatalogConsumer>,
    wire: Arc<PersonaInstallWire>,
}

pub fn catalog_fixture(manager: &ManagerRuntime, root: &Path) -> CatalogFixture {
    use prefrontal_base::catalog_blob::BlobCache;
    let wire = Arc::new(PersonaInstallWire::default());
    let consumer = manager
        .persona
        .attach_catalog_consumer(Arc::new(CatalogConsumer::new(
            wire.clone(),
            BlobCache::new(root.join("store.catalog-blobs")),
        )));
    CatalogFixture { consumer, wire }
}

fn locks(pins: &[Value]) -> Vec<Value> {
    pins.iter()
        .filter(|pin| pin["kind"] != "flow")
        .filter_map(|pin| {
            pin["incarnation"]
                .as_str()
                .map(|incarnation| json!({"name":pin["name"],"incarnation":incarnation}))
        })
        .collect()
}

impl CatalogFixture {
    pub async fn publish_installed_flows(&self, packages: &[Value]) {
        *self.wire.listed.lock().unwrap() = packages.to_vec();
        self.consumer.read_installed_flows().await.unwrap();
    }

    pub async fn publish(&self, generation: i64, pins: &[Value]) {
        self.publish_locked(generation, pins, locks(pins)).await;
    }

    /// Publish the same install generation with one more locked package that
    /// is not installed, as after another Fonso reports a use of it.
    pub async fn publish_with_extra_lock(&self, generation: i64, pins: &[Value]) {
        let mut locked = locks(pins);
        locked.push(json!({"name": "@example/flow-elsewhere", "incarnation": "42".repeat(16)}));
        self.publish_locked(generation, pins, locked).await;
    }

    /// Answers as Entorhinal does: the install generation holds only the kinds
    /// that Prefrontal consumes, and flows are listed by `catalog.installed`.
    async fn publish_locked(&self, generation: i64, pins: &[Value], locked: Vec<Value>) {
        self.answer(generation, pins, locked);
        self.consumer.read_installed_flows().await.unwrap();
        self.consumer.read_install_target().await.unwrap();
    }

    /// Publish the install generation while the flow list isn't read yet, as
    /// can happen after a start.
    pub async fn publish_before_flows(&self, generation: i64, pins: &[Value]) {
        self.answer(generation, pins, locks(pins));
        self.consumer.read_install_target().await.unwrap();
    }

    fn answer(&self, generation: i64, pins: &[Value], locked: Vec<Value>) {
        let (flows, pins): (Vec<_>, Vec<_>) =
            pins.iter().cloned().partition(|pin| pin["kind"] == "flow");
        *self.wire.flow_pins.lock().unwrap() = flows;
        *self.wire.generation.lock().unwrap() = json!({"result":{
            "generation":generation,"locked":locked,"ready":[],"active":{
                "generation_id":format!("gen:persona-picker:{generation}"),"target":"install","state":"active","closure":pins,
                "pin_digest":format!("{generation:064x}"),"created_at_ms":1,"activated_at_ms":2
            }
        }});
    }
}
