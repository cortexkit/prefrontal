use base64::{engine::general_purpose::STANDARD, Engine as _};
use prefrontal_base::catalog_blob::{digest, BlobCache, CatalogWire};
use prefrontal_base::catalog_consumer::{CatalogConsumer, INSTALLED_OP};
use prefrontal_base::catalog_generation::{CatalogRefusal, ACK_ACTIVATION_OP};
use prefrontal_base::catalog_install::INSTALL_GENERATION_OP;

use super::*;

const PROMPT_PATH: &str = "prompt.jinja";
const PROMPT: &[u8] = b"A catalog persona from the approved generation.\n";

pub(super) async fn attach(f: &Fixture) -> Value {
    attach_with_projection(f, true).await
}

pub(super) async fn attach_with_projection(f: &Fixture, publish: bool) -> Value {
    attach_switchable(f, Arc::new(std::sync::atomic::AtomicBool::new(publish))).await
}

/// Attach a catalog whose install target publishes the persona only once `publish` is set.
pub(super) async fn attach_switchable(
    f: &Fixture,
    publish: Arc<std::sync::atomic::AtomicBool>,
) -> Value {
    let installed = response("create_installed");
    attach_named(f, PACKAGE, publish).await;
    installed
}

pub(super) async fn attach_named(
    f: &Fixture,
    name: &str,
    publish: Arc<std::sync::atomic::AtomicBool>,
) {
    attach_named_extending(f, name, None, publish).await;
}

pub(super) async fn attach_named_extending(
    f: &Fixture,
    name: &str,
    extends: Option<&str>,
    publish: Arc<std::sync::atomic::AtomicBool>,
) {
    attach_named_with_lock(f, name, extends, publish, true, false).await;
}

pub(super) async fn attach_uninstalled(f: &Fixture, publish: Arc<std::sync::atomic::AtomicBool>) {
    attach_named_with_lock(f, WORKSPACE_PACKAGE, None, publish, false, false).await;
}

pub(super) const REVIEW_SKILL: &str = "@cortexkit/review-skill";
pub(super) const REVIEW_FLOW: &str = "@cortexkit/review-flow";
pub(super) const MANDATORY_FLOW: &str = "@cortexkit/mandatory-flow";

pub(super) struct ReviewedCatalog {
    pub(super) consumer: Arc<CatalogConsumer>,
    pins: Vec<Value>,
    publish: Arc<AtomicBool>,
}

impl ReviewedCatalog {
    pub(super) fn attach(f: &Fixture) -> Self {
        use prefrontal_core_module::agent_configuration::test_support::MEDIA_CAPABILITY;

        let mut blobs = BTreeMap::new();
        let mut package = |name, kind, body, path, bytes: &[u8], requires, root| {
            let manifest = serde_json::to_vec(&json!({
                "schema":"ck-package/v1", "name":name, "version":"1.0.0", "kind":kind,
                "summary":"Fixture package", "license":"MIT", "source":"https://example.test/claimed",
                "requires":{"capabilities":[],"packages":requires},
                "files":[{"path":path,"sha256":digest(bytes),"bytes":bytes.len()}], "body":body,
            })).unwrap();
            let archive = tar(&[("ck.json", &manifest), (path, bytes)]);
            let manifest_sha256 = digest(&manifest);
            let archive_sha256 = digest(&archive);
            blobs.insert(manifest_sha256.clone(), manifest);
            blobs.insert(archive_sha256.clone(), archive);
            json!({"name":name, "kind":kind, "version":"1.0.0", "root":root,
                "manifest_sha256":manifest_sha256, "archive_sha256":archive_sha256,
                "publisher_fingerprint": response("prepare")["publisher"]["fingerprint"],
                "incarnation":"fixture-incarnation"})
        };
        let pins = vec![
            package(
                PACKAGE,
                "persona",
                json!({"prompt":PROMPT_PATH,
                    "capabilities":[
                        {"capability":MEDIA_CAPABILITY,"need":"recommended","delivery":"direct"},
                        {"capability":"shell.exec/v1","need":"optional","delivery":"direct"}
                    ],
                    "skills":[{"skill":REVIEW_SKILL,"need":"optional","delivery":"search"}],
                    "flows":[{"flow":REVIEW_FLOW,"need":"recommended"},{"flow":MANDATORY_FLOW,"need":"mandatory"}],
                }),
                PROMPT_PATH,
                PROMPT,
                json!({(REVIEW_SKILL):"^1"}),
                true,
            ),
            package(
                REVIEW_SKILL,
                "skill",
                json!({"entry":"SKILL.md", "audience":"developer", "scripts":[]}),
                "SKILL.md",
                b"Review skill",
                json!({}),
                false,
            ),
        ];
        let publish = Arc::new(AtomicBool::new(false));
        let consumer = f
            .manager()
            .persona
            .attach_catalog_consumer(Arc::new(CatalogConsumer::new(
                Arc::new(Wire {
                    generation: json!({
                        "target":"install","generation_id":"generation:sample-hire",
                        "card_id":response("prepare_reused_agent_id")["review_id"],"state":"ready",
                        "closure":pins,"pin_digest":"4".repeat(64),
                        "created_at_ms":AT,"activated_at_ms":null,"error":null,
                    }),
                    publish: Arc::clone(&publish),
                    blobs,
                    packages: vec![PACKAGE.into(), REVIEW_SKILL.into()],
                    lock_before_publish: false,
                    installed_flow: Some(REVIEW_FLOW.into()),
                }),
                BlobCache::new(f.root.join("catalog-blobs")),
            )));
        Self {
            consumer,
            pins,
            publish,
        }
    }

    pub(super) async fn check(&self) {
        let checked = self
            .consumer
            .internal(
                Some(&Principal::Reserved {
                    module_id: "entorhinal".into(),
                }),
                prefrontal_base::catalog_consumer::CHECK_OP,
                json!({"plan_id":"checked-hire", "packages":self.pins}),
            )
            .await
            .unwrap();
        assert_eq!(checked["ok"], true, "{checked}");
    }

    pub(super) fn publish(&self) {
        self.publish
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }
}

pub(super) async fn attach_with_default(f: &Fixture) {
    attach_named_with_lock(
        f,
        PACKAGE,
        None,
        Arc::new(std::sync::atomic::AtomicBool::new(true)),
        true,
        true,
    )
    .await;
}

async fn attach_named_with_lock(
    f: &Fixture,
    name: &str,
    extends: Option<&str>,
    publish: Arc<std::sync::atomic::AtomicBool>,
    lock_before_publish: bool,
    include_default: bool,
) {
    let version = response("create_installed")["install"]["version"].clone();
    let package = |name, parent: Option<&str>, root| {
        let mut manifest = json!({
        "schema":"ck-package/v1", "name": name, "version":version, "kind":"persona",
        "summary":"Fixture persona", "license":"MIT", "source":"https://example.test/claimed",
        "requires":{"capabilities":[],"packages":{}},
        "files":[{"path":PROMPT_PATH,"sha256":digest(PROMPT),"bytes":PROMPT.len()}],
        "body":{"prompt":PROMPT_PATH,"capabilities":[],"flows":[],"skills":[]},
        });
        if let Some(parent) = parent {
            manifest["body"]["extends"] = json!(parent);
            manifest["requires"]["packages"][parent] = version.clone();
        }
        let manifest = serde_json::to_vec(&manifest).unwrap();
        let archive = tar(&[("ck.json", manifest.as_slice()), (PROMPT_PATH, PROMPT)]);
        let manifest_sha256 = digest(&manifest);
        let archive_sha256 = digest(&archive);
        let pin = json!({"name":name,"version":version,"kind":"persona","manifest_sha256":manifest_sha256,
            "archive_sha256":archive_sha256,"publisher_fingerprint": response("prepare")["publisher"]["fingerprint"],
            "root":root,"incarnation":"fixture-incarnation"});
        (
            pin,
            [(manifest_sha256, manifest), (archive_sha256, archive)],
        )
    };
    let (head, bytes) = package(name, extends, true);
    let mut closure = vec![head];
    let mut blobs = BTreeMap::from(bytes);
    let mut packages = vec![name.into()];
    if let Some(base) = extends {
        let (pin, bytes) = package(base, None, false);
        closure.push(pin);
        blobs.extend(bytes);
        packages.push(base.into());
    }
    if include_default {
        let (pin, bytes) = package(DEFAULT_HEAD_PERSONA, None, true);
        closure.push(pin);
        blobs.extend(bytes);
        packages.push(DEFAULT_HEAD_PERSONA.into());
    }
    let cache = BlobCache::new(f.root.join("catalog-blobs"));
    let generation = json!({
        "target":"install","generation_id":"generation:sample-hire",
        "card_id":response("prepare_reused_agent_id")["review_id"],"state":"ready",
        "closure":closure,
        "pin_digest":"4".repeat(64),"created_at_ms":AT,"activated_at_ms":null,"error":null,
    });
    let catalog = f
        .manager()
        .persona
        .attach_catalog_consumer(Arc::new(CatalogConsumer::new(
            Arc::new(Wire {
                generation: generation.clone(),
                publish: Arc::clone(&publish),
                blobs,
                packages,
                lock_before_publish,
                installed_flow: None,
            }),
            cache,
        )));
    catalog.read_install_target().await.unwrap();
    assert_eq!(
        catalog.installed_packages().persona(name).is_some(),
        publish.load(std::sync::atomic::Ordering::SeqCst)
    );
}

pub(crate) const CONFIGURATION_PERSONAS: [(&str, &str, &str, &str); 3] = [
    (
        "catalog_persona_checked_served",
        PREVIEW_PERSONA,
        "code.read/v1",
        "recommended",
    ),
    (
        "catalog_persona_catalog_unavailable",
        "@example/configuration-checked-unavailable",
        prefrontal_core_module::agent_configuration::test_support::CATALOG_UNAVAILABLE_CAPABILITY,
        "recommended",
    ),
    (
        "catalog_persona_optional_served",
        "@example/configuration-optional-served",
        "code.search/v1",
        "optional",
    ),
];

pub(crate) const PREVIEW_TITLE: &str = "Engineering lead";
pub(crate) const PREVIEW_PERSONA: &str = "@example/configuration-checked-served";

pub(crate) const EXISTING_ALFONSO_PERSONA: (&str, &str, &str, &str) = (
    "existing_alfonso_catalog_unavailable",
    "@example/existing-catalog-unavailable",
    prefrontal_core_module::agent_configuration::test_support::EXISTING_CATALOG_UNAVAILABLE_CAPABILITY,
    "recommended",
);

pub(crate) async fn attach_configuration_previews(f: &Fixture, flow_package: &str) {
    let mut blobs = BTreeMap::new();
    let mut closure = Vec::new();
    let mut packages = Vec::new();
    for (_, package, capability, need) in CONFIGURATION_PERSONAS
        .into_iter()
        .chain([EXISTING_ALFONSO_PERSONA])
    {
        let mut manifest = json!({
            "schema":"ck-package/v1", "name":package, "version":"1.0.0", "kind":"persona",
            "summary":"Fixture persona", "license":"MIT", "source":"https://example.test/claimed",
            "requires":{"capabilities":[],"packages":{}},
            "files":[{"path":PROMPT_PATH,"sha256":digest(PROMPT),"bytes":PROMPT.len()}],
            "body":{"prompt":PROMPT_PATH,"capabilities":[{
                "capability":capability,"need":need,"delivery":"direct"
            }],"flows":[],"skills":[]},
        });
        if package == PREVIEW_PERSONA {
            use prefrontal_core_module::agent_configuration::test_support::MEDIA_CAPABILITY;

            manifest["title"] = json!(PREVIEW_TITLE);
            manifest["body"]["capabilities"].as_array_mut().unwrap().extend([
                json!({"capability":MEDIA_CAPABILITY,"need":"recommended","delivery":"direct"}),
                json!({"capability":prefrontal_base::inbox::tools::CAPABILITY,"need":"recommended","delivery":"direct"}),
            ]);
        }
        let manifest = serde_json::to_vec(&manifest).unwrap();
        let archive = tar(&[("ck.json", manifest.as_slice()), (PROMPT_PATH, PROMPT)]);
        let manifest_sha256 = digest(&manifest);
        let archive_sha256 = digest(&archive);
        closure.push(json!({
            "name":package,"version":"1.0.0","kind":"persona",
            "manifest_sha256":manifest_sha256,"archive_sha256":archive_sha256,
            "publisher_fingerprint":response("prepare")["publisher"]["fingerprint"],
            "root":true,"incarnation":"fixture-incarnation",
        }));
        blobs.insert(manifest_sha256, manifest);
        blobs.insert(archive_sha256, archive);
        packages.push(package.to_owned());
    }
    let generation = json!({
        "target":"install","generation_id":"generation:configuration-previews",
        "card_id":response("prepare_reused_agent_id")["review_id"],"state":"ready",
        "closure":closure,"pin_digest":"5".repeat(64),
        "created_at_ms":AT,"activated_at_ms":null,"error":null,
    });
    let catalog = f
        .manager()
        .persona
        .attach_catalog_consumer(Arc::new(CatalogConsumer::new(
            Arc::new(Wire {
                generation,
                publish: Arc::new(std::sync::atomic::AtomicBool::new(true)),
                blobs,
                packages: packages.clone(),
                lock_before_publish: true,
                installed_flow: Some(flow_package.to_owned()),
            }),
            // The store's own cache: a new persona on one of them is read from there.
            BlobCache::for_database(&f.manager().core_ctx.sqlite_path),
        )));
    catalog.read_install_target().await.unwrap();
    catalog.read_installed_flows().await.unwrap();
    for package in packages {
        let installed = catalog.installed_packages();
        assert!(
            installed.persona(&package).is_some(),
            "catalog persona {package} was not served: {installed:#?}"
        );
    }
}

struct Wire {
    generation: Value,
    publish: Arc<std::sync::atomic::AtomicBool>,
    blobs: BTreeMap<String, Vec<u8>>,
    packages: Vec<String>,
    lock_before_publish: bool,
    installed_flow: Option<String>,
}

#[subc_client_rs::async_trait]
impl CatalogWire for Wire {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, CatalogRefusal> {
        assert!(
            !is_retired(method, &params),
            "sent retired request: {method} {params}"
        );
        let result = match method {
            INSTALLED_OP => {
                assert_eq!(params, json!({}));
                let packages: Vec<_> = self
                    .installed_flow
                    .iter()
                    .map(
                        |name| json!({"name":name,"version":"2.0.0","kind":"flow","here":"active"}),
                    )
                    .collect();
                json!({"packages": packages})
            }
            INSTALL_GENERATION_OP => {
                assert_eq!(params, json!({}));
                let publish = self.publish.load(std::sync::atomic::Ordering::SeqCst);
                let ready = if publish {
                    vec![self.generation.clone()]
                } else {
                    Vec::new()
                };
                let pending = (!publish).then(|| json!({"code":"fixture_not_staged"}));
                let locked = self
                    .packages
                    .iter()
                    .filter(|_| publish || self.lock_before_publish)
                    .map(|name| json!({"name":name,"incarnation":"fixture-incarnation"}))
                    .collect::<Vec<_>>();
                // An uninstalled package is read before the create operation
                // advances Entorhinal's journal to the recorded generation.
                let generation = if publish || self.lock_before_publish {
                    12
                } else {
                    1
                };
                json!({"generation":generation,"locked":locked,"active":null,"ready":ready,"pending_error":pending})
            }
            ACK_ACTIVATION_OP => {
                assert_eq!(params["target"], "install");
                assert_eq!(params["generation"], self.generation["generation_id"]);
                let mut active = self.generation.clone();
                active["state"] = json!("active");
                active["activated_at_ms"] = json!(AT + 2);
                json!({"generation":active})
            }
            "catalog.read_blob" => {
                let bytes = &self.blobs[params["sha256"].as_str().unwrap()];
                let start = params["offset"].as_u64().unwrap() as usize;
                let length = params["length"].as_u64().unwrap() as usize;
                json!({"bytes":STANDARD.encode(&bytes[start..bytes.len().min(start + length)]),"offset":start,"total":bytes.len()})
            }
            method => panic!("unexpected call while activating catalog persona: {method}"),
        };
        Ok(serde_json::to_vec(&json!({"result":result})).unwrap())
    }
}

fn tar(members: &[(&str, &[u8])]) -> Vec<u8> {
    let mut archive = Vec::new();
    for (name, bytes) in members {
        let mut header = [0u8; 512];
        header[..name.len()].copy_from_slice(name.as_bytes());
        header[124..136].copy_from_slice(format!("{:011o}\0", bytes.len()).as_bytes());
        header[156] = b'0';
        header[257..265].copy_from_slice(b"ustar\x0000");
        header[148..156].fill(b' ');
        let sum: usize = header.iter().map(|byte| *byte as usize).sum();
        header[148..156].copy_from_slice(format!("{sum:06o}\0 ").as_bytes());
        archive.extend(header);
        archive.extend_from_slice(bytes);
        archive.resize(archive.len().div_ceil(512) * 512, 0);
    }
    archive.resize(archive.len() + 1024, 0);
    archive
}
