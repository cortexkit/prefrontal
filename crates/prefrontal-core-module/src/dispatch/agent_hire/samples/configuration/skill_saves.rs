use super::{
    skill_inventory::{mark_as_github_install, write_skill},
    *,
};
use prefrontal_base::skill_inventory::{PackageInstallation, PackageMember, PackagePin, PIN_LIMIT};
use prefrontal_core_module::agent_configuration::test_support::{
    installed_skill_fixture, use_plugin_fixture, use_skill_package_fixture,
};
use prefrontal_core_module::bus::event_readers::EventReader;
use prefrontal_core_store::agent_configuration::{
    AgentConfigurationItem, ApplyAgentConfiguration, ConfigurationActor, ConfigurationDelivery,
    ConfigurationItemChange, ConfigurationItemKind,
};
use prefrontal_core_store::entorhinal_residence::EntorhinalResidence;
use sha2::{Digest, Sha256};
use std::{cell::Cell, fs, rc::Rc};
use subc_protocol::FrameType;

const UPDATE: &str = "UPDATE_AGENT_CONFIGURATION_SAVE_VECTORS";
const TEST: &str = "skill_save_samples_match_real_handlers";
const AGENDA: &str = "@example/sample-agenda";
const PLUGIN: &str = "@example/plugin-sample-pages";
const HOLDER: &str = "11223344556677889900aabbccddeeff";

#[test]
fn skill_save_samples_match_real_handlers() {
    in_own_home(module_path!(), TEST, UPDATE, capture);
}

async fn hire(fixture: &Fixture, name: &'static str) -> String {
    let reply = hire_cases::capture(
        fixture,
        &mut Samples::new(),
        name,
        &hire_cases::route("ck-desktop", true, false),
        hire_params(name, json!({"project_id":PROJECT})),
        RunnerReply::Accept,
    )
    .await;
    reply["agent_id"]
        .as_str()
        .unwrap_or_else(|| panic!("could not hire configuration fixture {name}: {reply}"))
        .into()
}

fn request_for_row(agent: &str, page: &Value, title: &str, key: &str, delivery: &str) -> Value {
    let rows = page["result"]["skillInventory"]["items"]
        .as_array()
        .unwrap();
    let row = rows
        .iter()
        .find(|row| row["title"] == title)
        .unwrap_or_else(|| panic!("missing {title}"));
    let mut params = patch(
        agent,
        page["result"]["revision"].as_i64().unwrap(),
        key,
        json!([{"kind":"skill","id":row["id"],"delivery":delivery}]),
    );
    params["skillInventoryRevision"] = page["result"]["skillInventory"]["revision"].clone();
    params
}

fn seed_choices(fixture: &Fixture, agent: &str, changes: &[ConfigurationItemChange]) {
    let expected_revision = fixture
        .store()
        .agent_configuration(agent)
        .unwrap()
        .unwrap()
        .revision;
    fixture
        .store()
        .apply_agent_configuration(ApplyAgentConfiguration {
            agent_id: agent,
            persona_id: DEFAULT_HEAD_PERSONA,
            persona_incarnation: None,
            expected_revision,
            updated_at_ms: AT,
            updated_by: ConfigurationActor::Person,
            request_key: "fixture-skill-choices",
            changes,
        })
        .unwrap();
}

fn stored(key: &str, delivery: Option<ConfigurationDelivery>) -> ConfigurationItemChange {
    ConfigurationItemChange::Set(AgentConfigurationItem {
        kind: ConfigurationItemKind::Skill,
        item_id: key.into(),
        incarnation: None,
        checked: delivery.is_some(),
        delivery,
        served_by: None,
        unticked_tools: None,
        settings: None,
    })
}

fn unavailable(package: &str, installation: PackageInstallation) -> PackagePin {
    PackagePin::Member {
        member: PackageMember {
            package: package.into(),
            member_key: "skill".into(),
        },
        installation,
    }
}

async fn capture() {
    let home = PathBuf::from(std::env::var_os("HOME").unwrap());
    let _catalog = use_configuration_fixture(true);
    let fixture = Fixture::new();
    let project = fixture.root.join("project");
    write_skill(&project, "edit-notes", "Edit Notes", "A project skill.");
    write_skill(
        &home,
        "fixture-skill",
        "Fixture Skill",
        "The persona needs it.",
    );
    write_skill(&home, "local-notes", "Local Notes", "A shared skill.");
    write_skill(
        &project,
        "local-notes",
        "Project Notes",
        "A second skill with the same folder name.",
    );
    let github = write_skill(
        &home,
        "review-notes",
        "Review Notes",
        "A verified shared install.",
    );
    mark_as_github_install(&github, "github:example/skills#review-notes");

    let _packages = use_skill_package_fixture(vec![
        installed_skill_fixture(AGENDA, "Sample Agenda"),
        unavailable("@example/gone-skill", PackageInstallation::NotInstalled),
        unavailable("@example/unread-skill", PackageInstallation::Unavailable),
    ]);
    let plugin_revision = Rc::new(Cell::new("plugins-1"));
    let lists = Rc::new(Cell::new(0));
    let _plugin = use_plugin_fixture({
        let revision = plugin_revision.clone();
        let lists = lists.clone();
        move |request| match request["method"].as_str().unwrap() {
            "plugin_access.list" => Ok(json!({"result":{"plugins":[]}})),
            "plugin_skills.list" => {
                lists.set(lists.get() + 1);
                let source =
                    json!({"kind":"plugin_package","package":PLUGIN,"plugin_title":"Sample Pages"});
                let (skills, unavailable_sources) = if revision.get() == "plugins-1" {
                    (
                        json!([{"id":"producer-sample-pages","name":"sample-pages","description":"Make a page.","title":"Sample Pages","guide":false,"source":source}]),
                        json!([]),
                    )
                } else {
                    (
                        json!([]),
                        json!([{"kind":"plugin_package","package":PLUGIN,"reason_code":"source_unavailable"}]),
                    )
                };
                Ok(
                    json!({"result":{"revision":revision.get(),"skills":skills,"unavailable_sources":unavailable_sources}}),
                )
            }
            method => panic!("configuration must not call {method}"),
        }
    });
    let agent = hire(&fixture, "skill-save-identity").await;
    seed_choices(&fixture, &agent, &[stored("local-notes", None)]);
    let mut module = ModuleHarness::start(|_| fixture.handler.clone(), std::iter::empty()).await;
    let desktop = module
        .bind_route(crate::operator_app_authority::desktop_bind_request(
            12,
            "ck-desktop",
            "edit-skills-desktop",
        ))
        .await;
    let phone = module
        .bind_route(
            RouteBindRequest::new(
                RouteHandle::detached(13, 1),
                RouteTarget::ManagementSurface {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
                BindIdentity::new("fed-phone:sample", "edit-skills-phone"),
            )
            .with_principal(callosum()),
        )
        .await;
    let query = json!({"agentId":agent});
    let mut saves = Samples::new();
    let initial = app_reads::capture(
        &mut module,
        desktop,
        &mut saves,
        "inventory_before_saves",
        READ,
        query.clone(),
    )
    .await;
    let watch = super::super::request(WATCH, query.clone());
    let corr = module
        .send_request(phone, serde_json::to_vec(&watch).unwrap())
        .await;
    let resync = app_reads::watch_frame(&mut module, phone, corr).await;
    assert_eq!(
        resync,
        json!({"kind":"resync","agentId":agent,"revision":2})
    );

    let off = request_for_row(&agent, &initial, "Edit Notes", "edit-off", "off");
    let wire = super::super::request(CONFIGURE, off.clone());
    let write_corr = module
        .send_request(desktop, serde_json::to_vec(&wire).unwrap())
        .await;
    let (mut saved, mut hint) = (None, None);
    for _ in 0..2 {
        let frame = tokio::time::timeout(std::time::Duration::from_secs(5), module.next_frame())
            .await
            .unwrap()
            .unwrap();
        let body: Value = serde_json::from_slice(&frame.body).unwrap();
        match (frame.header.channel, frame.header.corr, frame.header.ty) {
            (channel, correlation, FrameType::Response)
                if channel == desktop.channel && correlation == write_corr =>
            {
                saved = Some(body)
            }
            (channel, correlation, FrameType::StreamData)
                if channel == phone.channel && correlation == corr =>
            {
                hint = Some(body)
            }
            _ => panic!("unexpected save/watch frame: {body}"),
        }
    }
    let saved = saved.unwrap();
    let hint = hint.unwrap();
    assert_eq!(saved["result"], json!({"revision":3}));
    assert_eq!(hint, json!({"kind":"changed","agentId":agent,"revision":3}));
    record(&mut saves, "save_off", wire, saved.clone());
    record(
        &mut saves,
        "watch_after_save",
        watch.clone(),
        json!({"initial":resync,"changed":hint}),
    );

    plugin_revision.set("plugins-2");
    fixture
        .manager()
        .plugin_skills_changed(
            json!({"agent_id":agent,"revision":"plugins-2"})
                .to_string()
                .as_bytes(),
        )
        .await
        .unwrap();
    let hint = app_reads::watch_frame(&mut module, phone, corr).await;
    assert_eq!(hint, json!({"kind":"changed","agentId":agent,"revision":3}));
    record(
        &mut saves,
        "watch_after_plugin_change",
        watch,
        json!({"changed":hint}),
    );
    module.cancel_request(phone, corr).await;
    assert_eq!(
        module.next_frame().await.unwrap().header.ty,
        FrameType::StreamEnd
    );

    let replayed = app_reads::capture(
        &mut module,
        phone,
        &mut saves,
        "save_replayed",
        CONFIGURE,
        off.clone(),
    )
    .await;
    assert_eq!(replayed, saved);
    let partial = app_reads::capture(
        &mut module,
        desktop,
        &mut saves,
        "inventory_partial",
        READ,
        query.clone(),
    )
    .await;
    assert_eq!(
        partial["result"]["skillInventory"]["unavailableSources"][0]["reasonCode"],
        "source_unavailable"
    );
    let mut stale = request_for_row(&agent, &partial, "Edit Notes", "edit-stale", "search");
    stale["skillInventoryRevision"] = off["skillInventoryRevision"].clone();
    let reply = app_reads::capture(
        &mut module,
        phone,
        &mut saves,
        "stale_save",
        CONFIGURE,
        stale,
    )
    .await;
    assert_eq!(reply["code"], "skill_inventory_stale");
    let search = request_for_row(&agent, &partial, "Edit Notes", "edit-search", "search");
    let reply = app_reads::capture(
        &mut module,
        phone,
        &mut saves,
        "save_search",
        CONFIGURE,
        search,
    )
    .await;
    assert_eq!(reply["result"], json!({"revision":4}));

    let page = app_reads::capture(
        &mut module,
        desktop,
        &mut Samples::new(),
        "page",
        READ,
        query.clone(),
    )
    .await;
    let pin = request_for_row(&agent, &page, "Sample Agenda", "edit-pin", "pinned");
    let reply = app_reads::capture(
        &mut module,
        desktop,
        &mut saves,
        "save_pinned",
        CONFIGURE,
        pin,
    )
    .await;
    assert_eq!(reply["result"], json!({"revision":5}));
    let failed = app_reads::capture(
        &mut module,
        desktop,
        &mut saves,
        "ambiguous_file_tick",
        CONFIGURE,
        patch(
            &agent,
            5,
            "bare-ambiguous",
            json!([{"kind":"skill","id":"local-notes","checked":true}]),
        ),
    )
    .await;
    assert_eq!(failed["code"], "skill_legacy_file_id");
    let page = app_reads::capture(
        &mut module,
        phone,
        &mut Samples::new(),
        "page",
        READ,
        query.clone(),
    )
    .await;
    let row = |page: &Value| {
        page["result"]["skillInventory"]["items"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["title"] == "Edit Notes")
            .unwrap()
            .clone()
    };
    assert_eq!(row(&page)["override"], "search");
    let reset = request_for_row(&agent, &page, "Edit Notes", "edit-default", "default");
    let reply = app_reads::capture(
        &mut module,
        phone,
        &mut saves,
        "save_default",
        CONFIGURE,
        reset,
    )
    .await;
    assert_eq!(reply["result"], json!({"revision":6}));
    let page = app_reads::capture(
        &mut module,
        phone,
        &mut Samples::new(),
        "page",
        READ,
        query.clone(),
    )
    .await;
    assert_eq!(row(&page)["override"], Value::Null);
    capture_held_elsewhere(
        &fixture,
        &agent,
        &mut module,
        desktop,
        phone,
        &lists,
        &mut saves,
    )
    .await;
    module.shutdown().await;

    let ticks = capture_ticks().await;
    capture_pin_limit(&Fixture::new(), &mut saves).await;
    normalize(&mut saves);
    write_set(
        "agent-configuration-skills-v1",
        "skill-saves.json",
        "SKILL-SAVES.SHA256SUMS",
        &saves,
        &home,
        &fixture.root,
    );
    write_set(
        "agent-configuration-v1",
        "skill-ticks.json",
        "SKILL-TICKS.SHA256SUMS",
        &ticks,
        &home,
        &fixture.root,
    );
}

async fn capture_held_elsewhere(
    fixture: &Fixture,
    agent: &str,
    module: &mut ModuleHarness,
    desktop: RouteHandle,
    phone: RouteHandle,
    lists: &Cell<i32>,
    samples: &mut Samples,
) {
    let before = fixture.store().agent_configuration(agent).unwrap().unwrap();
    let lists_before = lists.get();
    let residence = |status: &str, holder: &str, epoch| EntorhinalResidence {
        agent_id: agent.into(),
        status: status.into(),
        holder: Some(holder.into()),
        holder_box: None,
        holder_name: None,
        epoch,
        observed_at_ms: AT,
    };
    fixture
        .store()
        .record_entorhinal_residence(&residence("held_elsewhere", HOLDER, 4))
        .unwrap();
    let query = json!({"agentId":agent});
    let read = app_reads::capture(
        module,
        desktop,
        samples,
        "held_elsewhere",
        READ,
        query.clone(),
    )
    .await;
    assert_eq!(read["code"], "agent_held_elsewhere");
    assert_eq!(read["detail"], json!({"holder":HOLDER,"epoch":4}));
    let edit = app_reads::capture(
        module,
        phone,
        &mut Samples::new(),
        "held_edit",
        CONFIGURE,
        patch(
            agent,
            before.revision,
            "held-edit",
            json!([{"kind":"option","id":"reply_style","value":"end_of_turn"}]),
        ),
    )
    .await;
    assert_eq!(edit["code"], read["code"]);
    assert_eq!(edit["message"], read["message"]);
    assert_eq!(edit["detail"]["epoch"], read["detail"]["epoch"]);
    assert_eq!(edit["detail"]["holder"], read["detail"]["holder"]);
    assert_eq!(
        edit["detail"]["causes"][0]["code"],
        "fonso_on_other_computer"
    );
    assert_eq!(edit["detail"]["causes"][0]["values"]["fonso"]["id"], agent);
    assert_eq!(edit["detail"]["causes"][0]["values"]["on"]["id"], HOLDER);
    let watch = app_reads::capture(
        module,
        phone,
        &mut Samples::new(),
        "held_watch",
        WATCH,
        query.clone(),
    )
    .await;
    assert_eq!(watch, read);
    assert_eq!(
        lists.get(),
        lists_before,
        "a remote residence never lists local skills"
    );
    assert_eq!(
        fixture
            .store()
            .agent_configuration(agent)
            .unwrap()
            .unwrap()
            .revision,
        before.revision
    );
    assert!(fixture
        .store()
        .agent_configuration_outcome(agent, "held-edit")
        .unwrap()
        .is_none());

    let local = fixture
        .store()
        .ensure_local_machine_binding()
        .unwrap()
        .machine_id;
    fixture
        .store()
        .record_entorhinal_residence(&residence("held_here", &local, 5))
        .unwrap();
    let available = app_reads::capture(
        module,
        desktop,
        &mut Samples::new(),
        "held_here",
        READ,
        query,
    )
    .await;
    assert_eq!(available["result"]["revision"], before.revision);
}

async fn capture_ticks() -> Samples {
    let mut ticks = Samples::new();
    for (checked, name, hire_key) in [
        (true, "old_tick_on", "old-tick-on"),
        (false, "old_tick_off", "old-tick-off"),
    ] {
        let fixture = Fixture::new();
        let agent = hire(&fixture, hire_key).await;
        let mut module =
            ModuleHarness::start(|_| fixture.handler.clone(), std::iter::empty()).await;
        let desktop = module
            .bind_route(crate::operator_app_authority::desktop_bind_request(
                12,
                "ck-desktop",
                "old-skills-desktop",
            ))
            .await;
        let query = json!({"agentId":agent});
        let before = app_reads::capture(
            &mut module,
            desktop,
            &mut Samples::new(),
            "before",
            READ,
            query.clone(),
        )
        .await;
        let skill = before["result"]["other"]["skills"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["id"] == AGENDA)
            .expect("standalone package has a legacy key");
        assert_eq!(skill["checked"], true);
        let rev = before["result"]["revision"].as_i64().unwrap();
        let reply = app_reads::capture(
            &mut module,
            desktop,
            &mut ticks,
            name,
            CONFIGURE,
            patch(
                &agent,
                rev,
                name,
                json!([{"kind":"skill","id":skill["id"],"checked":checked}]),
            ),
        )
        .await;
        assert_eq!(reply["result"], json!({"revision":rev+1}));
        let saved = fixture
            .store()
            .agent_configuration(&agent)
            .unwrap()
            .unwrap();
        let item = saved
            .items
            .iter()
            .find(|item| item.item_id == AGENDA)
            .expect("preserved package key");
        assert_eq!(item.checked, checked);
        assert_eq!(
            item.delivery,
            checked.then_some(ConfigurationDelivery::Search)
        );
        module.shutdown().await;
    }
    ticks
}

async fn capture_pin_limit(fixture: &Fixture, samples: &mut Samples) {
    let packages: Vec<_> = (0..=PIN_LIMIT)
        .map(|n| format!("@example/pin-limit-{n:03}"))
        .collect();
    let _packages = use_skill_package_fixture(
        packages
            .iter()
            .enumerate()
            .map(|(n, package)| installed_skill_fixture(package, &format!("Pinned Example {n:03}")))
            .collect(),
    );
    let agent = hire(fixture, "skills-pin-limit").await;
    let changes = packages
        .iter()
        .map(|package| stored(package, Some(ConfigurationDelivery::Pinned)))
        .collect::<Vec<_>>();
    seed_choices(fixture, &agent, &changes);
    let mut module = ModuleHarness::start(|_| fixture.handler.clone(), std::iter::empty()).await;
    let desktop = module
        .bind_route(crate::operator_app_authority::desktop_bind_request(
            12,
            "ck-desktop",
            "pin-limit-desktop",
        ))
        .await;
    let reply = app_reads::capture(
        &mut module,
        desktop,
        samples,
        "inventory_pin_limit",
        READ,
        json!({"agentId":agent}),
    )
    .await;
    let rows = reply["result"]["skillInventory"]["items"]
        .as_array()
        .unwrap();
    let overflow = rows
        .iter()
        .find(|row| row["reasonCode"] == "pin_limit")
        .unwrap();
    assert_eq!(overflow["override"], "pinned");
    assert_eq!(overflow["effective"], "search");
    assert_eq!(overflow["allowed"], json!(["off", "search"]));
    let title = overflow["title"].as_str().unwrap();
    let package = overflow["source"]["package"].as_str().unwrap();
    let rev = reply["result"]["revision"].as_i64().unwrap();
    let option = app_reads::capture(
        &mut module,
        desktop,
        &mut Samples::new(),
        "option-only",
        CONFIGURE,
        patch(
            &agent,
            rev,
            "overflow-option",
            json!([{"kind":"option","id":"reply_style","value":"end_of_turn"}]),
        ),
    )
    .await;
    assert_eq!(option["result"], json!({"revision":rev+1}));
    let current = app_reads::capture(
        &mut module,
        desktop,
        &mut Samples::new(),
        "overflow-read",
        READ,
        json!({"agentId":agent}),
    )
    .await;
    let saved = fixture
        .store()
        .agent_configuration(&agent)
        .unwrap()
        .unwrap();
    assert!(saved.items.iter().any(
        |item| item.item_id == package && item.delivery == Some(ConfigurationDelivery::Pinned)
    ));
    let search = request_for_row(&agent, &current, title, "overflow-search", "search");
    let search_reply = app_reads::capture(
        &mut module,
        desktop,
        samples,
        "overflow_save_search",
        CONFIGURE,
        search,
    )
    .await;
    assert_eq!(search_reply["result"], json!({"revision":rev+2}));
    let saved = fixture
        .store()
        .agent_configuration(&agent)
        .unwrap()
        .unwrap();
    assert!(saved.items.iter().all(|item| item.item_id != package));
    assert!(saved
        .items
        .iter()
        .any(|item| item.item_id == overflow["id"].as_str().unwrap()
            && item.delivery == Some(ConfigurationDelivery::Search)));
    module.shutdown().await;
}

fn normalize(samples: &mut Samples) {
    let mut revisions = BTreeMap::new();
    let mut ids = BTreeMap::new();
    for sample in samples.values() {
        let inventory = &sample["reply"]["result"]["skillInventory"];
        if let Some(revision) = inventory["revision"].as_str() {
            let next = format!("{:064x}", revisions.len() + 1);
            revisions.entry(revision.to_owned()).or_insert(next);
        }
        if let Some(rows) = inventory["items"].as_array() {
            let titles = rows
                .iter()
                .map(|row| row["title"].as_str().unwrap().to_lowercase())
                .collect::<Vec<_>>();
            assert!(titles.is_sorted());
            for row in rows {
                let next = format!("skill/v1/{:064x}", ids.len() + 1);
                ids.entry(row["id"].as_str().unwrap().to_owned())
                    .or_insert(next);
            }
        }
    }
    for sample in samples.values_mut() {
        if let Some(params) = sample["request"].get_mut("params") {
            if let Some(token) = params.get_mut("skillInventoryRevision") {
                let next = format!("{:064x}", revisions.len() + 1);
                *token = json!(revisions
                    .entry(token.as_str().unwrap().to_owned())
                    .or_insert(next));
            }
            if let Some(changes) = params.get_mut("changes").and_then(Value::as_array_mut) {
                for change in changes {
                    fix_id(change, &ids);
                }
            }
        }
        if let Some(result) = sample["reply"].get_mut("result") {
            let Some(inventory) = result.get_mut("skillInventory") else {
                continue;
            };
            inventory["revision"] = json!(revisions[inventory["revision"].as_str().unwrap()]);
            for row in inventory["items"].as_array_mut().unwrap() {
                fix_id(row, &ids);
            }
            for list in ["/skills", "/other/skills"] {
                for row in result.pointer_mut(list).unwrap().as_array_mut().unwrap() {
                    fix_id(row, &ids);
                }
            }
        }
    }
}

fn fix_id(row: &mut Value, ids: &BTreeMap<String, String>) {
    if let Some(id) = row["id"].as_str().and_then(|id| ids.get(id)) {
        row["id"] = json!(id);
    }
}

fn write_set(
    set: &str,
    filename: &str,
    manifest: &str,
    samples: &Samples,
    home: &Path,
    root: &Path,
) {
    let bytes = format!("{}\n", serde_json::to_string_pretty(samples).unwrap());
    assert!(!bytes.contains(home.to_str().unwrap()) && !bytes.contains(root.to_str().unwrap()));
    let checksum = format!("{:x}  {filename}\n", Sha256::digest(bytes.as_bytes()));
    let pinned = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors")
        .join(set);
    for (name, data) in [(filename, bytes), (manifest, checksum)] {
        if let Some(output) = std::env::var_os(UPDATE).map(PathBuf::from) {
            let directory = output.join(set);
            fs::create_dir_all(&directory).unwrap();
            fs::write(directory.join(name), data).unwrap();
        } else {
            assert_eq!(
                fs::read_to_string(pinned.join(name)).unwrap(),
                data,
                "{set}/{name} drift"
            );
        }
    }
}
