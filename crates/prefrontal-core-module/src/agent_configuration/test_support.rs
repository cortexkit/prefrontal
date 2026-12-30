use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet};
use std::marker::PhantomData;
use std::path::Path;
use std::rc::Rc;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};

use prefrontal_base::catalog_blob::{BlobCache, CatalogWire};
use prefrontal_base::catalog_consumer::{CatalogConsumer, InstalledFlows, INSTALLED_OP};
use prefrontal_base::catalog_generation::CatalogRefusal;
use prefrontal_base::catalog_install::InstalledPackages;
use prefrontal_base::flow_relay::HeadScope;
use prefrontal_base::head_tools::{CallFailure, HeadTools, Port, RouteLease};
use prefrontal_base::persona::catalog::loader::DEFAULT_HEAD_PERSONA;
use prefrontal_base::skill_inventory::{
    PackageInstallation, PackageMember, PackagePin, PackageRevision, SkillMetadata, VerifiedDisplay,
};
use prefrontal_base::BoxFuture;
use prefrontal_core_store::relay_record::RelayContext;
use subc_protocol::ErrorBody;

use super::inventory::{add_catalogue, add_flows};
use super::model::{Candidate, FlowInfo, Inventory, State, Tool};
use super::{ManagerRuntime, PersonaLists};
use prefrontal_base::fetch_plan::preflight::manifest_from_answer;
use serde_json::json;
use serde_json::Value;

type PluginFixture = Box<dyn FnMut(&Value) -> Result<Value, String>>;

pub async fn publish_flow_fixture(
    runtime: &ManagerRuntime,
    package: &str,
    summary: Option<&str>,
) -> Arc<InstalledFlows> {
    struct Wire(Value);

    #[async_trait::async_trait]
    impl CatalogWire for Wire {
        async fn call(&self, method: &str, _: Value) -> Result<Vec<u8>, CatalogRefusal> {
            assert_eq!(method, INSTALLED_OP);
            Ok(json!({"result": self.0}).to_string().into_bytes())
        }
    }

    let sqlite = &runtime.core_ctx.sqlite_path;
    let wire = Wire(json!({
        "packages": [{
            "name": package, "version": "2.0.0", "kind": "flow", "here": "active", "summary": summary,
        }],
    }));
    let catalog = runtime
        .persona
        .attach_catalog_consumer(Arc::new(CatalogConsumer::new(
            Arc::new(wire),
            BlobCache::for_database(sqlite),
        )));
    catalog.read_installed_flows().await.unwrap();
    let installed = catalog.installed_flows();
    assert!(installed.contains_key(package));
    installed
}

thread_local! {
    static FIXTURE: Cell<Option<(bool, &'static str, bool)>> = const { Cell::new(None) };
    static PLUGINS: RefCell<Option<PluginFixture>> = const { RefCell::new(None) };
    static SKILL_PACKAGES: RefCell<Vec<PackagePin>> = const { RefCell::new(Vec::new()) };
}

/// Adds synthetic entries to the installed projection for a handler fixture.
pub fn use_skill_package_fixture(packages: Vec<PackagePin>) -> impl Drop {
    struct Reset(Vec<PackagePin>, PhantomData<Rc<()>>);
    impl Drop for Reset {
        fn drop(&mut self) {
            SKILL_PACKAGES.replace(std::mem::take(&mut self.0));
        }
    }
    Reset(SKILL_PACKAGES.replace(packages), PhantomData)
}

pub(super) fn skill_package_pins() -> Vec<PackagePin> {
    SKILL_PACKAGES.with(|pins| pins.borrow().clone())
}

pub fn installed_skill_fixture(package: &str, title: &str) -> PackagePin {
    PackagePin::Member {
        member: PackageMember {
            package: package.into(),
            member_key: "skill".into(),
        },
        installation: PackageInstallation::Installed {
            revision: PackageRevision {
                version: "1.2.3".into(),
                manifest_sha256: "11".repeat(32),
                archive_sha256: "22".repeat(32),
            },
            metadata: SkillMetadata {
                readable_title: Some(title.into()),
                description: "An example package skill.".into(),
            },
            display: VerifiedDisplay::default(),
        },
    }
}

pub fn use_plugin_fixture(
    fixture: impl FnMut(&Value) -> Result<Value, String> + 'static,
) -> impl Drop {
    struct Reset(Option<PluginFixture>);
    impl Drop for Reset {
        fn drop(&mut self) {
            PLUGINS.replace(self.0.take());
        }
    }
    Reset(PLUGINS.replace(Some(Box::new(fixture))))
}

pub(crate) fn plugin_reply(request: &Value) -> Option<Result<Vec<u8>, String>> {
    PLUGINS.with_borrow_mut(|fixture| {
        fixture
            .as_mut()
            .map(|fixture| fixture(request).map(|reply| reply.to_string().into_bytes()))
    })
}

/// The `tool.catalog` exchange recorded from Plexus for a Fonso granted two
/// plugins (`plugin:alpha/v1`, `plugin:zeta/v1`): `request`, the `route` it
/// was read on, and the provider's `reply`. Checked against its SHA256SUMS.
pub fn plexus_plugin_catalog_sample() -> Value {
    use sha2::{Digest, Sha256};

    let bytes = include_bytes!(
        "../../../../test-vectors/plexus-reader-checks/plugin-codemode-v1/catalog.json"
    );
    let sums =
        include_str!("../../../../test-vectors/plexus-reader-checks/plugin-codemode-v1/SHA256SUMS");
    assert_eq!(
        sums.trim_end(),
        format!("{:x}  catalog.json", Sha256::digest(bytes))
    );
    serde_json::from_slice(bytes).unwrap()
}

/// A Plexus that answers each catalog read made on a scoped program-catalog
/// route with `reply`, and records the request and the agent id the route's
/// scope was stamped with. An unscoped read panics: Plexus would answer it
/// without any Fonso's plugins.
pub struct PlexusPluginCatalog {
    reply: Value,
    pub reads: Mutex<Vec<(Value, Option<String>)>>,
}

impl PlexusPluginCatalog {
    pub fn new(reply: Value) -> Arc<Self> {
        Arc::new(Self {
            reply,
            reads: Mutex::default(),
        })
    }
}

impl Port for PlexusPluginCatalog {
    fn ensure_head_route<'a>(
        &'a self,
        _: &'a str,
        _: &'a RelayContext,
    ) -> BoxFuture<'a, Result<RouteLease, ErrorBody>> {
        panic!("the plugin catalog fixture serves only catalog reads")
    }

    fn modules(&self) -> BoxFuture<'_, Result<Vec<Value>, String>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    fn catalog<'a>(
        &'a self,
        _: &'a str,
        _: &'a Path,
        _: Value,
    ) -> BoxFuture<'a, Result<Value, String>> {
        panic!("a plugin catalog read must be stamped with the Fonso's scope")
    }

    fn scoped_run_catalog<'a>(
        &'a self,
        module: &'a str,
        _: &'a Path,
        request: Value,
        scope: &'a HeadScope,
    ) -> BoxFuture<'a, Result<Value, ErrorBody>> {
        assert_eq!(module, "plexus");
        self.reads
            .lock()
            .unwrap()
            .push((request, scope.attributes.agent_id.clone()));
        let reply = self.reply.clone();
        Box::pin(async move { Ok(reply) })
    }

    fn call<'a>(
        &'a self,
        _: &'a str,
        _: &'a RelayContext,
        _: Vec<u8>,
        _: &'a AtomicBool,
    ) -> BoxFuture<'a, Result<Value, CallFailure>> {
        panic!("the plugin catalog fixture serves only catalog reads")
    }
}

/// Serve `runtime`'s provider catalog reads, the program catalog's among
/// them, from `port`.
pub fn use_head_tools_port(runtime: &mut ManagerRuntime, port: Arc<dyn Port>) {
    let store = Arc::clone(&runtime.store);
    runtime.update_core_context(|ctx| ctx.head_tools = Arc::new(HeadTools::with_port(store, port)));
}

pub const CATALOG_UNAVAILABLE_CAPABILITY: &str = "fixture:catalog.unavailable/v1";
pub const EXISTING_CATALOG_UNAVAILABLE_CAPABILITY: &str = "fixture:existing.catalog.unavailable/v1";
pub const EXISTING_CATALOG_UNAVAILABLE_TOOL: &str = "cached_read";
pub const MEDIA_CAPABILITY: &str = "colliculus:media/v1";

pub fn use_configuration_fixture(codemode: bool) -> impl Drop {
    use_fixture(codemode, include_str!("configuration-fixture.md"), false)
}

pub fn use_configuration_flow_fixture() -> impl Drop {
    use_fixture(true, include_str!("configuration-flow-fixture.md"), false)
}

pub fn use_configuration_unavailable_flow_fixture() -> impl Drop {
    use_fixture(true, include_str!("configuration-fixture.md"), true)
}

fn use_fixture(codemode: bool, manifest: &'static str, unavailable_flow: bool) -> impl Drop {
    struct Reset(Option<(bool, &'static str, bool)>, PhantomData<Rc<()>>);
    impl Drop for Reset {
        fn drop(&mut self) {
            FIXTURE.set(self.0);
        }
    }
    Reset(
        FIXTURE.replace(Some((codemode, manifest, unavailable_flow))),
        PhantomData,
    )
}

pub(super) fn installed_packages() -> Option<Arc<InstalledPackages>> {
    let (_, manifest, _) = FIXTURE.get()?;
    Some(Arc::new(InstalledPackages::from_test_head_manifest(
        manifest,
    )))
}

pub(super) fn inventory(lists: &PersonaLists) -> Option<Inventory> {
    let mut inventory = Inventory {
        codemode: FIXTURE.get()?.0,
        ..Inventory::default()
    };
    let installed = installed_packages()?;
    let fixture_lists = super::persona::catalog(DEFAULT_HEAD_PERSONA, &installed)
        .ok()??
        .lists;
    let fixture_lists = &fixture_lists;
    let rows = [
        ("code.read/v1", "fixture-read", "read", true),
        ("code.read/v1", "fixture-conflict", "web", true),
        ("code.read/v1", "fixture-read", "outline", true),
        ("shell.exec/v1", "fixture-shell", "shell", false),
        ("web.search/v1", "fixture-web", "web", true),
        ("code.search/v1", "fixture-search", "search", true),
    ];
    for (tag, module, name, codemode) in rows {
        if !fixture_lists.embedded_capability_defaults.is_empty()
            && matches!(
                module,
                "fixture-read" | "fixture-conflict" | "fixture-shell" | "fixture-search"
            )
        {
            continue;
        }
        let mut tool = json!({"name": name, "capabilities": [tag]});
        if codemode {
            tool["modes"] = json!(["classic", "codemode"]);
        }
        let manifest = manifest_from_answer(module, &json!({"tools":[tool]})).unwrap();
        add_catalogue(&mut inventory, module, &manifest, State::Served, true);
    }
    if fixture_lists.embedded_capability_defaults.is_empty() {
        // A second web search module whose catalog gave no tools, so a read
        // shows a candidate that `candidate_tools` leaves out.
        inventory
            .capabilities
            .entry("web.search/v1".into())
            .or_default()
            .insert(
                "fixture-web-unreadable".into(),
                Candidate {
                    tools: vec![],
                    state: State::CatalogUnavailable,
                    can_defer: false,
                    guide: None,
                },
            );
    }
    if lists
        .capabilities
        .iter()
        .any(|item| item.capability == MEDIA_CAPABILITY)
    {
        let provider = "colliculus";
        let image = "colliculus:image.generate/v1";
        let guide = json!({"title":"Make media", "summary":"Make images or video.", "guide":"Generate images or video."});
        let media = manifest_from_answer(
            provider,
            &json!({"tools":[
            {"name":"generate_image","capabilities":[MEDIA_CAPABILITY,image]},
            {"name":"generate_video","capabilities":[MEDIA_CAPABILITY]},
        ],"capability_guides":{(MEDIA_CAPABILITY):guide,(image):guide}}),
        )
        .unwrap();
        add_catalogue(&mut inventory, provider, &media, State::Served, false);

        let core = prefrontal_core::MODULE_ID;
        let manifest = manifest_from_answer(core, &json!({"tools":[
            {"name":"sidekick","capabilities":[prefrontal_base::worker_tools::SIDEKICK_CAPABILITY]},
            {"name":"inbox","capabilities":[prefrontal_base::inbox::tools::CAPABILITY]},
        ]})).unwrap();
        add_catalogue(&mut inventory, core, &manifest, State::Served, false);
    }
    if lists
        .capabilities
        .iter()
        .any(|item| item.capability == CATALOG_UNAVAILABLE_CAPABILITY)
    {
        inventory.preferred.insert(
            CATALOG_UNAVAILABLE_CAPABILITY.into(),
            "fixture-catalog-unavailable".into(),
        );
        inventory.capabilities.insert(
            CATALOG_UNAVAILABLE_CAPABILITY.into(),
            BTreeMap::from([(
                "fixture-catalog-unavailable".into(),
                Candidate {
                    tools: vec![],
                    state: State::CatalogUnavailable,
                    can_defer: false,
                    guide: None,
                },
            )]),
        );
    }
    if lists
        .capabilities
        .iter()
        .any(|item| item.capability == EXISTING_CATALOG_UNAVAILABLE_CAPABILITY)
    {
        inventory.preferred.insert(
            EXISTING_CATALOG_UNAVAILABLE_CAPABILITY.into(),
            "fixture-existing-unavailable".into(),
        );
        inventory.capabilities.insert(
            EXISTING_CATALOG_UNAVAILABLE_CAPABILITY.into(),
            BTreeMap::from([(
                "fixture-existing-unavailable".into(),
                Candidate {
                    tools: vec![Tool {
                        name: EXISTING_CATALOG_UNAVAILABLE_TOOL.into(),
                        codemode: true,
                        classic: true,
                    }],
                    state: State::CatalogUnavailable,
                    can_defer: true,
                    guide: None,
                },
            )]),
        );
    }
    inventory
        .preferred
        .insert("code.read/v1".into(), "fixture-read".into());
    if !fixture_lists.embedded_capability_defaults.is_empty() {
        let capture: Value = serde_json::from_str(include_str!(
            "../../../../test-vectors/aft-catalog-tp2-batch24/head-gpt.catalog.json"
        ))
        .unwrap();
        let manifest = manifest_from_answer("aft", &capture).unwrap();
        add_catalogue(&mut inventory, "aft", &manifest, State::Served, false);
        inventory
            .preferred
            .insert("code.read/v1".into(), "aft".into());
        let browser: Value = serde_json::from_str(include_str!(
            "../../../../test-vectors/core-forwarding-catalog-v1/cerebellum-catalog-fb45c179/served-browser_use.json"
        ))
        .unwrap();
        let computer: Value = serde_json::from_str(include_str!(
            "../../../../test-vectors/core-forwarding-catalog-v1/cerebellum-catalog-fb45c179/served-computer_use.json"
        ))
        .unwrap();
        let manifest =
            manifest_from_answer("cerebellum", &json!({"tools":[browser, computer]})).unwrap();
        add_catalogue(
            &mut inventory,
            "cerebellum",
            &manifest,
            State::Served,
            false,
        );
        let core = prefrontal_core::MODULE_ID;
        let manifest = manifest_from_answer(core, &json!({"tools":[{
            "name":"sidekick","capabilities":[prefrontal_base::worker_tools::SIDEKICK_CAPABILITY]
        }]})).unwrap();
        add_catalogue(&mut inventory, core, &manifest, State::Served, false);
    }
    let mut flows = vec![json!({
        "name": "phone-template", "version": 2, "title": "Fixture flow",
        "requires": {"modules": ["mock", "plexus"]},
        "params": [{"name": "tone", "required": true}],
        "made_by": {"agents": true},
    })];
    if fixture_lists
        .flows
        .iter()
        .any(|flow| flow.package == "board-tidy")
    {
        flows.extend([
            json!({
                "name": "board-tidy", "version": 9,
                "requires": {"modules": []}, "params": [],
                "made_by": {"personas": ["swe-head"]},
            }),
            json!({
                "name": "docs-proposals", "version": 3,
                "requires": {"modules": []},
                "params": [{"name": "project_id", "required": true}],
                "made_by": {"agents": true, "personas": ["swe-head"]},
            }),
            json!({
                "name": "watch-file", "version": 5,
                "requires": {"modules": []},
                "params": [{"name": "path", "required": true}],
                "made_by": {"agents": true, "personas": ["swe-head"]},
            }),
        ]);
    }
    add_flows(
        &mut inventory,
        Some(serde_json::from_value(json!({"templates": flows})).unwrap()),
        fixture_lists,
        &BTreeSet::from(["mock", "plexus"]),
        &BTreeSet::new(),
        State::ProviderMissing,
    );
    if FIXTURE.get()?.2 {
        inventory.flows.insert(
            "board-tidy".into(),
            FlowInfo {
                title: None,
                summary: None,
                modules: vec![],
                runs: None,
                template: false,
                state: State::ProviderMissing,
            },
        );
    }
    inventory
        .skills
        .insert("fixture-extra".into(), Some("Extra fixture skill".into()));
    Some(inventory)
}
#[cfg(test)]
pub(super) fn apple_mail_recording(case: &str) -> serde_json::Value {
    let pairs: Vec<serde_json::Value> = serde_json::from_str(include_str!(
        "../../../../test-vectors/cerebellum-mail-catalog-v1/catalog.json"
    ))
    .unwrap();
    pairs.into_iter().find(|pair| pair["case"] == case).unwrap()
}

#[cfg(test)]
pub(super) fn gmail_recording(case: &str) -> serde_json::Value {
    let pairs: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../test-vectors/plexus-mail-catalog-v1/catalog.json"
    ))
    .unwrap();
    pairs[case].clone()
}
