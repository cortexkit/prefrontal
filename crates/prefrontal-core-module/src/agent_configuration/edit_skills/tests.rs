use std::{fs, path::Path, sync::Arc};

use prefrontal_core_store::agent_configuration::{AgentConfiguration, ConfigurationDelivery};
use prefrontal_test_support::ScratchDir;
use serde_json::{json, Value};

use super::super::{test_support, tests::seed_head_at, ManagerRuntime, ReadRequest};
use super::*;

fn file(project: &Path, legacy_folder: bool, name: &str, title: &str) {
    let root = if legacy_folder {
        ".cortexkit/skills"
    } else {
        ".agents/skills"
    };
    let bundle = project.join(root).join(name);
    fs::create_dir_all(&bundle).unwrap();
    fs::write(
        bundle.join("SKILL.md"),
        format!("---\nname: {name}\ntitle: {title}\ndescription: A sample skill\n---\n"),
    )
    .unwrap();
}

struct Setup {
    runtime: Arc<ManagerRuntime>,
    project: ScratchDir,
    agent: String,
}

impl Setup {
    fn new() -> Self {
        let runtime = crate::manager_runtime::tests::runtime();
        let project = ScratchDir::new("edit-skills");
        let agent = seed_head_at(&runtime, Some(project.path()));
        file(project.path(), false, "fixture-alpha", "Alpha");
        file(project.path(), false, "fixture-skill", "Mandatory");
        Self {
            runtime,
            project,
            agent,
        }
    }

    async fn read(&self) -> Value {
        self.runtime
            .read_agent_configuration(ReadRequest {
                agent_id: self.agent.clone(),
            })
            .await
            .unwrap()
    }

    async fn write(&self, request: Value) -> Result<Value, ErrorBody> {
        self.runtime
            .configure_agent(serde_json::from_value(request).unwrap())
            .await
            .map(|outcome| json!(outcome))
    }

    fn request(&self, key: &str, revision: i64, changes: Value) -> Value {
        json!({"agentId":self.agent, "expectedRevision":revision, "requestKey":key, "changes":changes})
    }

    fn saved(&self) -> Option<AgentConfiguration> {
        self.runtime.store.agent_configuration(&self.agent).unwrap()
    }
}

fn row<'a>(page: &'a Value, title: &str) -> &'a Value {
    page["skillInventory"]["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["title"] == title)
        .unwrap_or_else(|| panic!("missing {title}: {page}"))
}

fn option() -> Value {
    json!({"kind":"option","id":"reply_style","value":"end_of_turn"})
}

fn tick(checked: bool) -> Value {
    json!({"kind":"skill","id":"fixture-alpha","checked":checked})
}

fn canonical(row: &Value, delivery: &str) -> Value {
    json!({"kind":"skill","id":row["id"],"delivery":delivery})
}

#[tokio::test]
async fn bare_tick_on_saves_search_for_the_current_unique_source() {
    let _catalog = test_support::use_configuration_fixture(true);
    let config = Setup::new();
    let before = config.read().await;
    let id = &row(&before, "Alpha")["id"];
    assert_eq!(row(&before, "Alpha")["override"], Value::Null);
    assert!(config.saved().is_none());
    let request = config.request("tick-on", 0, json!([tick(true)]));
    assert_eq!(
        config.write(request.clone()).await.unwrap(),
        json!({"revision":1})
    );
    let saved = config.saved().unwrap();
    assert_eq!(saved.items.len(), 1);
    assert_eq!(saved.items[0].item_id, id.as_str().unwrap());
    assert_eq!(saved.items[0].delivery, Some(ConfigurationDelivery::Search));
    let page = config.read().await;
    assert!(page["other"]["skills"]
        .as_array()
        .unwrap()
        .iter()
        .any(|row| row["id"] == "fixture-alpha" && row["checked"] == true));

    file(config.project.path(), true, "fixture-alpha", "Alpha Shadow");
    assert_eq!(config.write(request).await.unwrap(), json!({"revision":1}));
    let page = config.read().await;
    assert_eq!(&row(&page, "Alpha")["id"], id);
    assert_eq!(row(&page, "Alpha")["override"], "search");
    assert_eq!(row(&page, "Alpha Shadow")["override"], Value::Null);
    let attempt = config.request("ambiguous", 1, json!([tick(false), option()]));
    assert_eq!(
        config.write(attempt).await.unwrap_err().code,
        "skill_legacy_file_id"
    );
    assert_eq!(config.saved().unwrap().revision, 1);
    assert_eq!(config.saved().unwrap().items, saved.items);
    assert!(config
        .runtime
        .store
        .agent_configuration_with_options(&config.agent)
        .unwrap()
        .1
        .is_empty());
}

#[tokio::test]
async fn bare_tick_off_saves_off_on_an_untouched_non_persona_skill() {
    let _catalog = test_support::use_configuration_fixture(true);
    let config = Setup::new();
    let page = config.read().await;
    let alpha = row(&page, "Alpha");
    assert_eq!(alpha["personaNeed"], Value::Null);
    assert_eq!(alpha["effective"], "search");
    let request = config.request("tick-off", 0, json!([tick(false)]));
    assert_eq!(config.write(request).await.unwrap(), json!({"revision":1}));
    let saved = config.saved().unwrap();
    assert_eq!(saved.items.len(), 1);
    assert_eq!(saved.items[0].item_id, alpha["id"].as_str().unwrap());
    assert!(!saved.items[0].checked);
    assert_eq!(saved.items[0].delivery, None);
    assert_eq!(row(&config.read().await, "Alpha")["effective"], "off");
}

#[tokio::test]
async fn bare_tick_on_keeps_a_skill_pinned() {
    let _catalog = test_support::use_configuration_fixture(true);
    let config = Setup::new();
    let page = config.read().await;
    let mut request = config.request("pin", 0, json!([canonical(row(&page, "Alpha"), "pinned")]));
    request["skillInventoryRevision"] = page["skillInventory"]["revision"].clone();
    assert_eq!(config.write(request).await.unwrap(), json!({"revision":1}));
    let request = config.request("tick-pinned", 1, json!([tick(true)]));
    config.write(request).await.unwrap();
    assert_eq!(row(&config.read().await, "Alpha")["effective"], "pinned");
}

#[tokio::test]
async fn format_and_duplicate_checks_refuse_entire_batch_before_writing() {
    let _catalog = test_support::use_configuration_fixture(true);
    let config = Setup::new();
    let page = config.read().await;
    let alpha = row(&page, "Alpha");
    let request = config.request(
        "missing-token",
        0,
        json!([option(), canonical(alpha, "off")]),
    );
    assert_eq!(
        config.write(request).await.unwrap_err().code,
        "skill_inventory_stale"
    );
    for (reverse, first, second, code) in [
        (
            false,
            tick(true),
            canonical(alpha, "off"),
            "skill_inventory_stale",
        ),
        (
            true,
            tick(true),
            canonical(alpha, "off"),
            "skill_inventory_stale",
        ),
        (
            false,
            canonical(alpha, "default"),
            canonical(alpha, "off"),
            "invalid_params",
        ),
        (
            true,
            canonical(alpha, "default"),
            canonical(alpha, "off"),
            "invalid_params",
        ),
    ] {
        let changes = if reverse {
            json!([option(), second, first])
        } else {
            json!([first, second, option()])
        };
        let mut request = config.request("refused", 0, changes);
        request["skillInventoryRevision"] = page["skillInventory"]["revision"].clone();
        assert_eq!(config.write(request).await.unwrap_err().code, code);
        assert!(config.saved().is_none());
    }
    let mut request = config.request(
        "mandatory-off",
        0,
        json!([canonical(row(&page, "Mandatory"), "off"), option()]),
    );
    request["skillInventoryRevision"] = page["skillInventory"]["revision"].clone();
    assert_eq!(
        config.write(request).await.unwrap_err().code,
        "delivery_not_allowed"
    );
    assert!(config.saved().is_none());
    assert!(config
        .runtime
        .store
        .agent_configuration_with_options(&config.agent)
        .unwrap()
        .1
        .is_empty());
    let request = config.request("option-alone", 0, json!([option()]));
    assert_eq!(config.write(request).await.unwrap(), json!({"revision": 1}));
}

#[tokio::test]
async fn zero_revision_reset_has_no_receipt_but_later_real_change_fences_the_retry() {
    let _catalog = test_support::use_configuration_fixture(true);
    let config = Setup::new();
    let page = config.read().await;
    let mut reset = config.request(
        "zero-reset",
        0,
        json!([canonical(row(&page, "Alpha"), "default")]),
    );
    reset["skillInventoryRevision"] = page["skillInventory"]["revision"].clone();
    assert_eq!(
        config.write(reset.clone()).await.unwrap(),
        json!({"revision":0})
    );
    assert!(config.saved().is_none());
    assert!(config
        .runtime
        .store
        .agent_configuration_outcome(&config.agent, "zero-reset")
        .unwrap()
        .is_none());
    assert_eq!(
        config
            .write(config.request("real-change", 0, json!([tick(false)])))
            .await
            .unwrap(),
        json!({"revision":1})
    );
    assert_eq!(
        config.write(reset).await.unwrap_err().code,
        "configuration_changed"
    );
    let saved = config.saved().unwrap();
    assert_eq!(saved.revision, 1);
    assert_eq!(saved.items.len(), 1);
    assert!(!saved.items[0].checked);
}

#[tokio::test]
async fn configured_reset_replays_original_revision_and_rejects_cross_path_key_reuse() {
    let _catalog = test_support::use_configuration_fixture(true);
    let config = Setup::new();
    for rev in 0..4 {
        let request = config.request(&format!("option-{rev}"), rev, json!([option()]));
        assert_eq!(
            config.write(request).await.unwrap(),
            json!({"revision":rev+1})
        );
    }
    let page = config.read().await;
    let alpha = row(&page, "Alpha");
    let mut reset = config.request("recorded-reset", 4, json!([canonical(alpha, "default")]));
    reset["skillInventoryRevision"] = page["skillInventory"]["revision"].clone();
    assert_eq!(
        config.write(reset.clone()).await.unwrap(),
        json!({"revision":4})
    );
    assert!(config.saved().unwrap().items.is_empty());

    let unbound = config.request("recorded-reset", 4, json!([option()]));
    let autonomy = config.request(
        "recorded-reset",
        4,
        json!([{"kind":"autonomy","level":0.7}]),
    );
    let mut changed_revision = reset.clone();
    changed_revision["expectedRevision"] = json!(5);
    let mut changed_delivery = reset.clone();
    changed_delivery["changes"][0]["delivery"] = json!("search");
    for request in [unbound, autonomy, changed_revision, changed_delivery] {
        assert_eq!(
            config.write(request).await.unwrap_err().code,
            "request_key_reused"
        );
    }
    let mut new = config.request("real-save", 4, json!([canonical(alpha, "off"), option()]));
    new["skillInventoryRevision"] = reset["skillInventoryRevision"].clone();
    assert_eq!(
        config.write(new.clone()).await.unwrap(),
        json!({"revision":5})
    );
    new["changes"].as_array_mut().unwrap().reverse();
    assert_eq!(
        config.write(new).await.unwrap_err().code,
        "request_key_reused"
    );
    fs::remove_dir_all(config.project.path().join(".agents/skills/fixture-alpha")).unwrap();

    let descriptor = prefrontal_core_store::dev_descriptor(
        "alfonso-mgr-test",
        config
            .runtime
            .core_ctx
            .sqlite_path
            .to_string_lossy()
            .to_string(),
    );
    let reopened = prefrontal_core_store::AlfonsoCoreStore::open_read_only(&descriptor).unwrap();
    let decoded: ChangeRequest = serde_json::from_value(reset.clone()).unwrap();
    let batch = Batch::new(&decoded);
    let fingerprint = batch.fingerprint(&config.agent).unwrap().unwrap();
    assert!(matches!(
        reopened.agent_configuration_replay(&config.agent, "recorded-reset", Some(batch.replay(&fingerprint))).unwrap(),
        Some(prefrontal_core_store::agent_configuration::ConfigurationReplayOutcome::Configuration(outcome)) if outcome.revision == 4
    ));
    assert_eq!(config.write(reset).await.unwrap(), json!({"revision":4}));
    let saved = config.saved().unwrap();
    assert_eq!(saved.revision, 5);
    assert_eq!(saved.items.len(), 1);
    assert!(!saved.items[0].checked);
}

#[tokio::test]
async fn scoped_legacy_ticks_keep_their_key_until_a_token_bearing_save() {
    const PACKAGE: &str = "@example/sample-agenda";
    let _catalog = test_support::use_configuration_fixture(true);
    let _packages =
        test_support::use_skill_package_fixture(vec![test_support::installed_skill_fixture(
            PACKAGE,
            "Sample Agenda",
        )]);
    let config = Setup::new();
    let legacy = |checked| json!({"kind":"skill","id":PACKAGE,"checked":checked});

    for (checked, effective) in [(false, "off"), (true, "search")] {
        // Either checkbox selection can be the first choice on a standalone package.
        let fresh = Setup::new();
        let page = fresh.read().await;
        let untouched = row(&page, "Sample Agenda");
        assert_eq!(untouched["personaNeed"], Value::Null);
        assert_eq!(untouched["override"], Value::Null);
        assert_eq!(untouched["effective"], "search");
        let write = fresh.request("first-tick", 0, json!([legacy(checked)]));
        assert_eq!(fresh.write(write).await.unwrap(), json!({"revision":1}));
        let saved = fresh.saved().unwrap();
        assert_eq!(saved.items.len(), 1);
        assert_eq!(saved.items[0].item_id, PACKAGE);
        assert_eq!(saved.items[0].checked, checked);
        assert_eq!(
            row(&fresh.read().await, "Sample Agenda")["effective"],
            effective
        );
    }

    let page = config.read().await;
    let alpha = row(&page, "Sample Agenda");
    for changes in [
        json!([legacy(true), canonical(alpha, "off"), option()]),
        json!([canonical(alpha, "off"), legacy(true), option()]),
    ] {
        let mut mixed = config.request("mixed", 0, changes);
        mixed["skillInventoryRevision"] = page["skillInventory"]["revision"].clone();
        assert_eq!(
            config.write(mixed).await.unwrap_err().code,
            "skill_inventory_stale"
        );
        assert!(config.saved().is_none());
    }
    for (rev, checked) in [(0, true), (1, false)] {
        let old = config.request(&format!("legacy-{rev}"), rev, json!([legacy(checked)]));
        assert_eq!(config.write(old).await.unwrap(), json!({"revision":rev+1}));
        let saved = config.saved().unwrap();
        assert_eq!(saved.items.len(), 1);
        assert_eq!(saved.items[0].item_id, PACKAGE);
        assert_eq!(saved.items[0].checked, checked);
    }
    let page = config.read().await;
    let alpha = row(&page, "Sample Agenda");
    let mut migrate = config.request("migrate", 2, json!([canonical(alpha, "off")]));
    migrate["skillInventoryRevision"] = page["skillInventory"]["revision"].clone();
    assert_eq!(config.write(migrate).await.unwrap(), json!({"revision":3}));
    let saved = config.saved().unwrap();
    assert_eq!(saved.items.len(), 1);
    assert_eq!(saved.items[0].item_id, alpha["id"].as_str().unwrap());
    assert!(!saved.items[0].checked);
    let old = config.request(
        "no-legacy-after-migration",
        3,
        json!([legacy(true), option()]),
    );
    assert_eq!(
        config.write(old).await.unwrap_err().code,
        "skill_inventory_stale"
    );
    assert_eq!(config.saved().unwrap().items, saved.items);
}

#[tokio::test]
async fn missing_package_wins_over_stale_inventory_but_partial_catalog_permits_local_edit() {
    use prefrontal_base::skill_inventory::{PackageInstallation, PackageMember, PackagePin};
    const PACKAGE: &str = "@example/sample-agenda";
    let _catalog = test_support::use_configuration_fixture(true);
    let _packages =
        test_support::use_skill_package_fixture(vec![test_support::installed_skill_fixture(
            PACKAGE,
            "Sample Agenda",
        )]);
    let config = Setup::new();
    let page = config.read().await;
    let source = row(&page, "Sample Agenda");
    let mut local = config.request(
        "local",
        0,
        json!([canonical(row(&page, "Alpha"), "search"), option()]),
    );
    local["skillInventoryRevision"] = page["skillInventory"]["revision"].clone();
    let mut package = config.request("package", 0, json!([canonical(source, "off"), option()]));
    package["skillInventoryRevision"] = local["skillInventoryRevision"].clone();
    let _unavailable = test_support::use_skill_package_fixture(vec![PackagePin::Member {
        member: PackageMember {
            package: PACKAGE.into(),
            member_key: "skill".into(),
        },
        installation: PackageInstallation::Unavailable,
    }]);
    let later = config.read().await;
    assert_ne!(
        later["skillInventory"]["revision"],
        page["skillInventory"]["revision"]
    );
    assert_eq!(
        config.write(package).await.unwrap_err().code,
        "skill_source_unavailable"
    );
    assert_eq!(
        config.write(local.clone()).await.unwrap_err().code,
        "skill_inventory_stale"
    );
    assert!(config.saved().is_none());
    local["skillInventoryRevision"] = later["skillInventory"]["revision"].clone();
    assert_eq!(config.write(local).await.unwrap(), json!({"revision":1}));
    assert_eq!(config.saved().unwrap().items.len(), 1);
}

#[test]
fn github_pin_aliases_resolve_to_one_edit_target_in_both_payload_orders() {
    use prefrontal_base::skill_inventory::{
        resolve, FileScope, FileSkill, GithubReference, InventoryInputs, MarkerVerdict, PackagePin,
        PluginListing, SkillMetadata,
    };
    const PACKAGE: &str = "@example/sample-agenda";
    const GITHUB: &str = "github:example/skills#sample-agenda";
    let scratch = ScratchDir::new("edit-skills-github-aliases");
    let reference = GithubReference::new(GITHUB).unwrap();
    let resolved = resolve(InventoryInputs {
        residence: "fixture".into(),
        files: vec![FileSkill {
            scope: FileScope::Shared {
                root: scratch.path().to_owned(),
            },
            relative_folder: "sample-agenda".into(),
            metadata: SkillMetadata::default(),
            marker: MarkerVerdict::Verified {
                reference: reference.clone(),
                commit: "1".repeat(40),
                content_sha256: "2".repeat(64),
                display: Default::default(),
            },
        }],
        packages: vec![PackagePin::Github {
            package: PACKAGE.into(),
            reference,
        }],
        plugins: PluginListing::Unavailable,
        guide_keys: vec![],
        persona: vec![],
        choices: Default::default(),
        unavailable_sources: Default::default(),
    });
    for (first, second) in [(PACKAGE, GITHUB), (GITHUB, PACKAGE)] {
        let changes = json!([
            {"kind":"skill","id":first,"delivery":"off"},
            {"kind":"skill","id":second,"delivery":"search"},
            option(),
        ]);
        let request: ChangeRequest = serde_json::from_value(json!({
            "agentId":"fixture", "requestKey":"duplicate", "expectedRevision":1, "changes":changes,
        }))
        .unwrap();
        let batch = Batch::new(&request);
        batch.check_format().unwrap();
        let Err(error) = batch.validate(&resolved) else {
            panic!("two aliases of one row were accepted")
        };
        assert_eq!(error.code, "invalid_params");
    }
}
