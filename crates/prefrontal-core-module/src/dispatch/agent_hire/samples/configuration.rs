use super::*;
use prefrontal_core_module::agent_configuration::test_support::{
    use_configuration_fixture, use_configuration_flow_fixture,
};
use prefrontal_core_module::agent_configuration::{CONFIGURE, READ, WATCH};
use prefrontal_core_store::flow_instance::instance_flow_id;
use prefrontal_core_store::persona_flow_binding::PersonaFlowBinding;

mod autonomy;
mod flow_switches;
mod install_projection;
mod plugins;
#[cfg(unix)]
mod skill_inventory;
#[cfg(unix)]
mod skill_saves;

#[test]
fn agent_configuration_rejects_agent_and_program_scopes() {
    use crate::app_operation::agent_configuration_app::admitted;
    use subc_protocol::scope::{ScopeKind, ScopeStamp};

    let operator = hire_cases::route("fed-phone:sample", false, true);
    let local = hire_cases::route("ck-desktop", true, false);
    let paired = hire_cases::route("fed-app:sample", false, true);
    let forged = hire_cases::route("fed-phone:forged", false, false);
    assert!(admitted(Some(&operator)));
    assert!(admitted(Some(&local)));
    assert!(admitted(Some(&paired)));
    assert!(!admitted(Some(&forged)));
    for (kind, flow) in [
        (ScopeKind::Head, None),
        (ScopeKind::Worker, None),
        (ScopeKind::Ephemeral, None),
        (ScopeKind::Ephemeral, Some("fixture-flow")),
    ] {
        let mut stamp = ScopeStamp::new(
            Principal::Reserved {
                module_id: prefrontal_core::MODULE_ID.into(),
            },
            "0123456789abcdef0123456789abcdef",
            1,
            kind,
        );
        stamp.attributes.flow_id = flow.map(str::to_owned);
        let scoped = RouteContext {
            scope: Some(stamp),
            ..operator.clone()
        };
        assert!(!admitted(Some(&scoped)));
    }
}

fn patch(agent: &str, revision: i64, key: &str, changes: Value) -> Value {
    json!({"agentId": agent, "expectedRevision": revision, "requestKey": key, "changes": changes})
}

fn capability<'a>(configuration: &'a Value, tag: &str) -> &'a Value {
    configuration["result"]["capabilities"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["tag"] == tag)
        .unwrap()
}

fn flow<'a>(configuration: &'a Value, package: &str) -> &'a Value {
    configuration["result"]["flows"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["package"] == package)
        .unwrap()
}

fn hire_params(key: &str, placement: Value) -> Value {
    hire_cases::params(key, placement)
}

async fn capture_persona_defaults(
    fixture: &Fixture,
    module: &mut ModuleHarness,
    desktop: RouteHandle,
    phone: RouteHandle,
    direct: RouteHandle,
    samples: &mut Samples,
) {
    let params = json!({"personaId": DEFAULT_HEAD_PERSONA});
    let preview = flow_switches::capture(
        fixture,
        module,
        desktop,
        samples,
        "persona_defaults",
        params.clone(),
    )
    .await;
    let result = &preview["result"];
    assert_eq!(
        result["persona"],
        json!({"id":DEFAULT_HEAD_PERSONA, "version":"42.0.0", "title":"SWE head"})
    );
    assert_eq!(
        result["options"],
        json!([{
            "id": "reply_style",
            "title": "Replies",
            "values": [
                {"id":"while_working", "title":"Answers while working"},
                {"id":"end_of_turn", "title":"Answers at the end of the turn"}
            ],
            "default": "while_working",
            "value": "while_working"
        }])
    );
    let read = capability(&preview, "code.read/v1");
    assert_eq!(read["served_by"], "fixture-read");
    assert_eq!(read["need"], "recommended");
    assert_eq!(read["checked"], true);
    assert_eq!(read["delivery"], "direct");
    assert!(read["tools"]
        .as_array()
        .unwrap()
        .iter()
        .any(|tool| tool["name"] == "read"));
    assert!(result["other"]["capabilities"]
        .as_array()
        .unwrap()
        .iter()
        .all(|row| row["tag"] != prefrontal_base::worker_tools::SIDEKICK_CAPABILITY));
    for field in [
        "agentId",
        "agent_id",
        "revision",
        "updated_at_ms",
        "updated_by",
        "offer",
        "pending_plan",
    ] {
        assert!(result.get(field).is_none(), "unexpected field {field}");
    }

    let unknown = app_reads::capture(
        module,
        desktop,
        samples,
        "persona_not_found",
        READ,
        json!({"personaId": "no-such-persona"}),
    )
    .await;
    assert_eq!(unknown["code"], "persona_not_found");
    assert!(unknown.get("detail").is_none());

    let mut unrecorded = Samples::new();
    let paired = app_reads::capture(
        module,
        phone,
        &mut unrecorded,
        "paired",
        READ,
        params.clone(),
    )
    .await;
    assert_eq!(paired, preview);
    let untrusted = app_reads::capture(
        module,
        direct,
        &mut unrecorded,
        "direct",
        READ,
        params.clone(),
    )
    .await;
    assert_eq!(untrusted["code"], "operator_carrier_required");
    let watch = app_reads::capture(module, phone, &mut unrecorded, "watch", WATCH, params).await;
    assert_eq!(watch["code"], "invalid_params");

    let catalog = app_reads::capture(
        module,
        desktop,
        samples,
        "catalog_persona_not_found",
        READ,
        json!({"personaId": "@example/catalog-persona"}),
    )
    .await;
    assert_eq!(catalog["code"], "persona_not_found");
    // A catalog persona previews once its package is served; nothing is here.
    assert!(catalog.get("detail").is_none(), "{catalog}");

    for (name, params) in [
        ("no_id", json!({})),
        ("positional_id", json!(["swe-head"])),
        (
            "both_ids",
            json!({"agentId":"existing", "personaId":"swe-head"}),
        ),
        (
            "null_agent_id",
            json!({"agentId":null, "personaId":"swe-head"}),
        ),
        (
            "null_persona_id",
            json!({"agentId":"existing", "personaId":null}),
        ),
        ("blank_persona_id", json!({"personaId":" "})),
    ] {
        let invalid =
            app_reads::capture(module, desktop, &mut unrecorded, name, READ, params).await;
        assert_eq!(invalid["code"], "invalid_params", "{name}");
    }
}

/// The shared skills folder is found through the home directory, so `capture`
/// runs in a child process with an empty home of its own. The child gets the
/// `update` variable, which names the folder to record samples in.
fn in_own_home<F: std::future::Future<Output = ()>>(
    module: &str,
    test: &str,
    update: &str,
    capture: impl FnOnce() -> F,
) {
    use prefrontal_test_support::{current_test_exe, fenced_command, ScratchDir};
    const CHILD: &str = "PREFRONTAL_SAMPLES_IN_OWN_HOME";

    if std::env::var_os(CHILD).is_some() {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(capture());
        return;
    }
    let scratch = ScratchDir::new("configuration-samples");
    let home = scratch.path().join("home");
    std::fs::create_dir_all(&home).unwrap();
    let module = module.split_once("::").unwrap().1;
    let mut child = fenced_command(current_test_exe().unwrap(), scratch.path());
    child
        .args(["--exact", &format!("{module}::{test}"), "--nocapture"])
        .env("HOME", &home)
        .env("USERPROFILE", &home)
        .env(CHILD, "1");
    if let Some(directory) = std::env::var_os(update) {
        child.env(update, directory);
    }
    let output = child.output().unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && stdout.contains("1 passed"),
        "{stdout}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

/// Skill row ids and inventory revisions depend on this run's scratch folders.
/// Replace them everywhere with fixed ones, given out in order of appearance.
fn fix_skill_ids(samples: &mut Samples) {
    fn walk(value: &mut Value, change: &mut impl FnMut(&str, &mut String)) {
        match value {
            Value::Object(members) => {
                for (key, value) in members.iter_mut() {
                    if let Value::String(text) = value {
                        change(key, text);
                    } else {
                        walk(value, change);
                    }
                }
            }
            Value::Array(values) => values.iter_mut().for_each(|value| walk(value, change)),
            _ => {}
        }
    }
    let mut rows = BTreeMap::new();
    let mut revisions = BTreeMap::new();
    for (name, sample) in samples.iter_mut() {
        if let Some(revision) = sample
            .pointer_mut("/reply/result/skillInventory/revision")
            .filter(|revision| revision.is_string())
        {
            if *name == "after_changes" {
                // This reply shows the legacy tick applied. Later samples
                // isolate changes to other kinds and do not keep that choice.
                *revision = json!(format!("{:064x}", 0xb000));
            } else {
                let next = format!("{:064x}", 0xa000 + revisions.len());
                let fixed = revisions
                    .entry(revision.as_str().unwrap().to_owned())
                    .or_insert(next);
                *revision = json!(fixed);
            }
        }
        walk(sample, &mut |_, text| {
            if text.starts_with("skill/v1/") {
                let next = format!("skill/v1/{:064x}", rows.len() + 1);
                *text = rows.entry(text.clone()).or_insert(next).clone();
            }
        });
    }
}

#[test]
fn agent_configuration_app_samples_match_real_handlers() {
    in_own_home(
        module_path!(),
        "agent_configuration_app_samples_match_real_handlers",
        "UPDATE_AGENT_CONFIGURATION_VECTORS",
        capture_app_samples,
    );
}

async fn capture_app_samples() {
    use sha2::{Digest, Sha256};

    let fixture = Fixture::new();
    for (name, title) in [
        ("fixture-skill", "fixture-skill"),
        ("fixture-notes", "fixture-notes"),
        ("fixture-extra", "Extra fixture skill"),
    ] {
        let folder = fixture.root.join("project/.agents/skills").join(name);
        std::fs::create_dir_all(&folder).unwrap();
        std::fs::write(
            folder.join("SKILL.md"),
            format!(
                "---\nname: {name}\ntitle: {title}\ndescription: Fixture skill\n---\nExample.\n"
            ),
        )
        .unwrap();
    }
    let _catalog = use_configuration_fixture(true);
    let desktop = hire_cases::route("ck-desktop", true, false);
    let mut samples = Samples::new();
    let mut module = ModuleHarness::start(|_| fixture.handler.clone(), std::iter::empty()).await;
    let desktop_bind = module
        .bind_route(crate::operator_app_authority::desktop_bind_request(
            12,
            "ck-desktop",
            "config-desktop",
        ))
        .await;
    let phone = module
        .bind_route(
            RouteBindRequest::new(
                RouteHandle::detached(13, 1),
                RouteTarget::ManagementSurface {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
                BindIdentity::new("fed-phone:sample", "config-phone"),
            )
            .with_principal(callosum()),
        )
        .await;
    let direct = module
        .bind_route(
            RouteBindRequest::new(
                RouteHandle::detached(14, 1),
                RouteTarget::ManagementSurface {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
                BindIdentity::new("opencode2", "config-agent"),
            )
            .with_principal(Principal::Direct),
        )
        .await;

    capture_persona_defaults(
        &fixture,
        &mut module,
        desktop_bind,
        phone,
        direct,
        &mut samples,
    )
    .await;
    let preview = app_reads::capture(
        &mut module,
        desktop_bind,
        &mut Samples::new(),
        "fixture_persona_defaults",
        READ,
        json!({"personaId":DEFAULT_HEAD_PERSONA}),
    )
    .await;
    let original = hire_cases::capture(
        &fixture,
        &mut Samples::new(),
        "fixture-identity",
        &desktop,
        hire_params("fixture-identity", json!({"project_id": PROJECT})),
        RunnerReply::Accept,
    )
    .await;
    assert_eq!(original["state"], "started");
    let agent = original["agent_id"].as_str().unwrap();
    // Exercise configuration from revision zero, including heads without a
    // saved selection. They resolve the installed default just like a new head.
    fixture
        .store()
        .with_board_write_for_test(|conn| {
            conn.execute("DELETE FROM agent_configuration WHERE agent_id=?1", [agent])
        })
        .unwrap();

    let read = json!({"agentId": agent});
    {
        let _flow_fixture = use_configuration_flow_fixture();
        let store = fixture.store();
        let board_id = instance_flow_id("board-tidy", agent);
        store
            .with_board_write_for_test(|conn| {
                conn.execute(
                    "INSERT INTO flow_instance(flow_id, agent_id, package, declared_version,
                        confirmed_version, updated_at_ms) VALUES (?1, ?2, 'board-tidy', 9, 9, 1)
                     ON CONFLICT(flow_id) DO UPDATE SET confirmed_version=9, removed_at_ms=NULL",
                    (&board_id, agent),
                )
            })
            .unwrap();
        store
            .settle_persona_flow_binding(
                agent,
                &PersonaFlowBinding {
                    package: "docs-proposals".into(),
                    version: 3,
                    project_id: PROJECT.into(),
                    params: [("project_id".into(), json!(PROJECT))].into(),
                    flow_id: "sample-docs-proposals-copy".into(),
                    expires_at_ms: i64::MAX,
                    owned: true,
                },
                1,
            )
            .unwrap();
        let default_head = flow_switches::capture(
            &fixture,
            &mut module,
            desktop_bind,
            &mut samples,
            "default_head_configuration",
            read.clone(),
        )
        .await;
        let code_read = capability(&default_head, "code.read/v1");
        assert_eq!(code_read["checked"], true);
        assert_eq!(code_read["served_by"], "fixture-read");
        assert!(default_head["result"]["capabilities"]
            .as_array()
            .unwrap()
            .iter()
            .any(|row| row["tag"] == "web.search/v1"));
        assert_eq!(
            flow(&default_head, "board-tidy")["flow_ids"],
            json!([board_id])
        );
        assert_eq!(
            flow(&default_head, "docs-proposals")["flow_ids"],
            json!(["sample-docs-proposals-copy"])
        );
        assert!(default_head["result"]["other"]["flows"]
            .as_array()
            .unwrap()
            .iter()
            .any(|row| row["package"] == "phone-template" && row.get("flow_ids").is_none()));
    }
    let fresh = flow_switches::capture(
        &fixture,
        &mut module,
        desktop_bind,
        &mut samples,
        "fresh",
        read.clone(),
    )
    .await;
    assert_eq!(
        fresh["result"]["persona"],
        json!({"id":DEFAULT_HEAD_PERSONA, "version":"42.0.0"})
    );
    assert_eq!(fresh["result"]["revision"], 0);
    assert!(fresh["result"].get("offer").is_none());
    autonomy::capture(
        &fixture,
        &mut module,
        desktop_bind,
        phone,
        direct,
        &mut samples,
        agent,
        &fresh,
    )
    .await;
    let mut fresh_defaults = fresh.clone();
    let defaults = fresh_defaults["result"].as_object_mut().unwrap();
    assert_eq!(defaults.remove("supportsAutonomyLevel"), Some(json!(true)));
    assert!(preview["result"].get("supportsAutonomyLevel").is_none());
    assert!(preview["result"].get("alwaysOn").is_none());
    for field in ["alwaysOn", "revision", "plugins", "pluginsUnavailable"] {
        defaults.remove(field);
    }
    // The preview has the same declarations but no agent-specific copies.
    // Compare the remaining fields without the copy's state and run mode.
    for row in defaults["flows"].as_array_mut().unwrap() {
        let confirmed = row
            .get("flow_ids")
            .and_then(|ids| ids.as_array())
            .is_some_and(|ids| !ids.is_empty());
        if confirmed {
            let preview_row = flow(&preview, row["package"].as_str().unwrap());
            row["state"] = preview_row["state"].clone();
            row.as_object_mut().unwrap().remove("runs");
        }
        if let Some(ids) = row.get_mut("flow_ids") {
            *ids = json!([]);
        }
    }
    let mut preview = preview;
    preview["result"]["persona"]
        .as_object_mut()
        .unwrap()
        .remove("title");
    let skill_ids = |reply: &Value| {
        reply["result"]["skills"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| row["id"].clone())
            .collect::<Vec<_>>()
    };
    assert_eq!(skill_ids(&preview), skill_ids(&fresh_defaults));
    // A Fonso's skills come from its folders, with its own choices; a preview
    // knows only what the persona lists.
    for reply in [&mut preview, &mut fresh_defaults] {
        let result = reply["result"].as_object_mut().unwrap();
        result.remove("skillInventory");
        result.remove("skills");
        result["other"].as_object_mut().unwrap().remove("skills");
    }
    assert_eq!(preview, fresh_defaults);
    plugins::capture(&fixture, &mut module, desktop_bind, &mut samples, agent).await;
    assert_eq!(capability(&fresh, "code.read/v1")["delivery"], "direct");
    assert_eq!(
        capability(&fresh, "shell.exec/v1")["deliveries"],
        json!(["direct"])
    );
    assert_eq!(
        flow(&fresh, "phone-template")["requires"],
        json!({"modules":["mock", "plexus"]})
    );
    assert_eq!(flow(&fresh, "phone-template")["state"], "served");
    assert_eq!(flow(&fresh, "phone-template")["runs"], "on_demand");
    assert!(flow(&fresh, "phone-template").get("flow_ids").is_none());
    // Every readable candidate lists its tools; the module whose catalog gave
    // no tools is a candidate but has no entry.
    let web = capability(&fresh, "web.search/v1");
    assert_eq!(
        web["candidates"],
        json!(["fixture-web", "fixture-web-unreadable"])
    );
    assert_eq!(web["candidate_tools"], json!({"fixture-web": web["tools"]}));
    let code_read = capability(&fresh, "code.read/v1");
    assert_eq!(
        code_read["candidates"],
        json!(["fixture-conflict", "fixture-read"])
    );
    assert_eq!(
        code_read["candidate_tools"],
        json!({"fixture-conflict": [{"name":"web", "unticked":false}],
            "fixture-read": code_read["tools"]})
    );

    let untrusted = app_reads::capture(
        &mut module,
        direct,
        &mut samples,
        "operator_carrier_required",
        READ,
        read.clone(),
    )
    .await;
    assert_eq!(untrusted["code"], "operator_carrier_required");

    let watch = super::request(WATCH, read.clone());
    let corr = module
        .send_request(phone, serde_json::to_vec(&watch).unwrap())
        .await;
    let initial_hint = app_reads::watch_frame(&mut module, phone, corr).await;
    assert_eq!(
        initial_hint,
        json!({"kind":"resync", "agentId":agent, "revision":0})
    );
    let changes = patch(
        agent,
        0,
        "change",
        json!([
            {"kind":"capability", "id":"code.read/v1", "unticked_tools":["outline"]},
            {"kind":"capability", "id":"web.search/v1", "checked":true, "delivery":"pinned"},
            {"kind":"flow", "id":"phone-template", "checked":true},
            {"kind":"skill", "id":"fixture-notes", "checked":true}
        ]),
    );
    let write = super::request(CONFIGURE, changes.clone());
    fixture
        .manager()
        .take_runner_head_recompose_requests_for_test();
    let write_corr = module
        .send_request(desktop_bind, serde_json::to_vec(&write).unwrap())
        .await;
    let (mut saved, mut hint) = (None, None);
    for _ in 0..2 {
        let frame = tokio::time::timeout(std::time::Duration::from_secs(5), module.next_frame())
            .await
            .expect("configure reply or watch hint timed out")
            .expect("connection closed");
        let body = serde_json::from_slice::<Value>(&frame.body).unwrap();
        match (frame.header.channel, frame.header.corr, frame.header.ty) {
            (channel, correlation, subc_protocol::FrameType::Response)
                if channel == desktop_bind.channel && correlation == write_corr =>
            {
                saved = Some(body)
            }
            (channel, correlation, subc_protocol::FrameType::StreamData)
                if channel == phone.channel && correlation == corr =>
            {
                hint = Some(body)
            }
            _ => panic!("unexpected configure or watch frame: {body}"),
        }
    }
    let saved = saved.unwrap();
    record(&mut samples, "configure", write, saved.clone());
    assert_eq!(saved["result"]["revision"], 1);
    assert_eq!(saved["result"], json!({"revision": 1}));
    // The running chat gets its new tools from a plan update that starts with
    // the save, not with the hourly check.
    assert!(fixture
        .manager()
        .take_runner_head_recompose_requests_for_test()
        .contains(agent));
    let hint = hint.unwrap();
    assert_eq!(
        hint,
        json!({"kind":"changed", "agentId":agent, "revision":1})
    );
    record(
        &mut samples,
        "watch_hint",
        watch,
        json!({"initial":initial_hint,"changed":hint}),
    );
    module.cancel_request(phone, corr).await;
    let end = module.next_frame().await.unwrap();
    assert_eq!(end.header.ty, subc_protocol::FrameType::StreamEnd);

    let replay = app_reads::capture(
        &mut module,
        phone,
        &mut samples,
        "replayed_configure",
        CONFIGURE,
        changes,
    )
    .await;
    assert_eq!(replay, saved);
    let changed = flow_switches::capture(
        &fixture,
        &mut module,
        phone,
        &mut samples,
        "after_changes",
        read.clone(),
    )
    .await;
    assert_eq!(changed["result"]["revision"], 1);
    assert_eq!(
        capability(&changed, "code.read/v1")["tools"][1],
        json!({"name":"outline", "unticked":true})
    );
    assert_eq!(flow(&changed, "phone-template")["state"], "served");
    assert_eq!(flow(&changed, "phone-template")["checked"], true);
    let ticked = changed["result"]["skillInventory"]["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["source"]["relativeFolder"] == ".agents/skills/fixture-notes")
        .unwrap();
    assert_eq!(ticked["override"], "search");
    // Keep the remaining older cases focused on tool and flow configuration.
    // The real tick and its replay were captured above with the choice intact.
    fixture
        .store()
        .with_board_write_for_test(|conn| {
            conn.execute(
                "DELETE FROM agent_configuration_item WHERE agent_id=?1 AND item_id=?2",
                (agent, ticked["id"].as_str().unwrap()),
            )
        })
        .unwrap();
    {
        let _down = use_configuration_fixture(false);
        let down = flow_switches::capture(
            &fixture,
            &mut module,
            phone,
            &mut samples,
            "provider_down",
            read.clone(),
        )
        .await;
        let web = capability(&down, "web.search/v1");
        assert_eq!(web["state"], "provider_down");
        assert_eq!(web["delivery"], "pinned");
    }

    for (code, revision, changes) in [
        ("configuration_changed", 0, json!([])),
        (
            "item_locked",
            1,
            json!([{"kind":"capability", "id":"board/v1", "checked":false}]),
        ),
        (
            "delivery_not_allowed",
            1,
            json!([{"kind":"capability", "id":"shell.exec/v1", "delivery":"search"}]),
        ),
        (
            "served_by_unknown",
            1,
            json!([{"kind":"capability", "id":"code.read/v1", "served_by":"not-installed"}]),
        ),
        (
            "tool_name_clash",
            1,
            json!([{"kind":"capability", "id":"code.read/v1", "served_by":"fixture-conflict"}]),
        ),
    ] {
        let reply = app_reads::capture(
            &mut module,
            phone,
            &mut samples,
            code,
            CONFIGURE,
            patch(agent, revision, code, changes),
        )
        .await;
        assert_eq!(reply["code"], code);
        if code == "configuration_changed" {
            assert_eq!(reply["detail"]["currentRevision"], 1);
        }
    }
    fixture.sql(&format!("INSERT INTO agent_move_cut(cut_id,agent_id,refs_json,step,last_request_at_ms) VALUES('fixture-cut','{agent}','[]','prepared',1);
        INSERT INTO agent_move_freeze(agent_id,cut_id,inbox_cutoff,entorhinal_epoch) VALUES('{agent}','fixture-cut',0,1);"));
    let moving = app_reads::capture(
        &mut module,
        phone,
        &mut samples,
        "agent_moving",
        CONFIGURE,
        patch(agent, 1, "move", json!([])),
    )
    .await;
    assert_eq!(moving["code"], "agent_moving");
    fixture.sql("DELETE FROM agent_move_freeze WHERE cut_id='fixture-cut'; DELETE FROM agent_move_cut WHERE cut_id='fixture-cut';");

    let mut invalid_hire = hire_params("invalid-config-hire", hire_cases::hiree());
    invalid_hire["configuration"] =
        json!([{"kind":"skill", "id":"fixture-skill", "checked":false}]);
    let refused_hire = hire_cases::capture(
        &fixture,
        &mut samples,
        "hire_refused_before_relay",
        &desktop,
        invalid_hire,
        RunnerReply::Accept,
    )
    .await;
    assert_eq!(refused_hire["code"], "item_locked");
    assert!(!fixture
        .relay
        .create_calls
        .lock()
        .unwrap()
        .contains_key("hire:invalid-config-hire"));

    let mut initial_hire = hire_params("configured-hire", hire_cases::hiree());
    initial_hire["configuration"] =
        json!([{"kind":"capability", "id":"shell.exec/v1", "checked":true}]);
    let hired = hire_cases::capture(
        &fixture,
        &mut samples,
        "hire_with_configuration",
        &desktop,
        initial_hire.clone(),
        RunnerReply::Accept,
    )
    .await;
    assert_eq!(hired["state"], "started");
    let repeated = hire_cases::capture(
        &fixture,
        &mut samples,
        "hire_replay",
        &desktop,
        initial_hire,
        RunnerReply::RefuseStart,
    )
    .await;
    assert_eq!(repeated, hired);
    let hired_config = flow_switches::capture(
        &fixture,
        &mut module,
        desktop_bind,
        &mut samples,
        "hired_configuration",
        json!({"agentId": hired["agent_id"]}),
    )
    .await;
    assert_eq!(hired_config["result"]["revision"], 1);
    assert_eq!(capability(&hired_config, "shell.exec/v1")["checked"], true);

    capture_option_changes(&fixture, &mut module, phone, &mut samples, agent).await;
    capture_served_by_change(&fixture, &mut module, phone, &mut samples, agent).await;
    let mut option_hire = hire_params("option-config-hire", hire_cases::hiree());
    option_hire["configuration"] =
        json!([{"kind":"option", "id":"reply_style", "value":"end_of_turn"}]);
    let refused = hire_cases::capture(
        &fixture,
        &mut Samples::new(),
        "option_hire",
        &desktop,
        option_hire,
        RunnerReply::Accept,
    )
    .await;
    assert_eq!(refused["code"], "invalid_params", "{refused}");
    assert!(!fixture
        .relay
        .create_calls
        .lock()
        .unwrap()
        .contains_key("hire:option-config-hire"));
    let mut autonomy_hire = hire_params("autonomy-config-hire", hire_cases::hiree());
    autonomy_hire["configuration"] = json!([{"kind":"autonomy","level":1}]);
    let refused = hire_cases::capture(
        &fixture,
        &mut Samples::new(),
        "autonomy_hire",
        &desktop,
        autonomy_hire,
        RunnerReply::Accept,
    )
    .await;
    assert_eq!(refused["code"], "invalid_params", "{refused}");
    assert!(!fixture
        .relay
        .create_calls
        .lock()
        .unwrap()
        .contains_key("hire:autonomy-config-hire"));
    let hire_schema = prefrontal_base::runner_head_tools::input_schema("hire").unwrap();
    assert_eq!(
        hire_schema["properties"]["configuration"]["items"]["properties"]["kind"]["enum"],
        json!(["capability", "skill", "flow"])
    );

    let revision = seed_legacy_catalog_choices(&fixture, agent);
    let installed = flow_switches::capture(
        &fixture,
        &mut module,
        desktop_bind,
        &mut samples,
        "after_catalog_install",
        read.clone(),
    )
    .await;
    let result = &installed["result"];
    assert_eq!(result["revision"], revision);
    let other = &result["other"];
    // The skill came from this Alfonso's own catalog generation. Catalog skills
    // now come only from the computer-wide published projection, which doesn't
    // serve it, so its stored row is kept but left out of the read.
    assert!(!other["skills"]
        .as_array()
        .unwrap()
        .iter()
        .any(|row| row["id"] == "@example/hello-skill"));
    assert!(!other["flows"]
        .as_array()
        .unwrap()
        .iter()
        .any(|row| row["package"] == "@example/hello-flow"));
    let flow = result["flows"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["package"] == "@example/hello-flow")
        .unwrap();
    assert_eq!(flow["need"], "optional");
    assert_eq!(flow["checked"], true);
    assert_eq!(flow["state"], "needs_setup");
    assert_eq!(flow["runs"], "automatic");
    assert_eq!(flow["template_id"], "example--hello-flow");
    assert!(result["flows"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["package"] == "phone-template")
        .unwrap()
        .get("template_id")
        .is_none());
    assert_eq!(flow["requires"], json!({"modules": []}));
    assert!(flow.get("pack").is_none());
    assert!(flow.get("delivery").is_none());
    assert!(flow.get("flow_ids").is_none());

    capture_direct_head_tools(
        &fixture,
        &mut module,
        desktop_bind,
        &mut samples,
        hired["agent_id"].as_str().unwrap(),
    )
    .await;

    capture_catalog_turn_on_refusals(
        &fixture,
        &mut module,
        desktop_bind,
        &mut samples,
        agent,
        revision,
    )
    .await;
    let before_fence = fixture.store().agent_configuration(agent).unwrap().unwrap();
    fixture.store().with_board_write_for_test(|c| c.execute(
        "INSERT INTO hire_requests(request_key,params_json,placement,project_id,agent_id,last_completed_step,created_at_ms,updated_at_ms)
         VALUES ('sample-hire-marker','{}','hiree','fixture',?1,'b',1,1)",
        [agent],
    )).unwrap();
    let change = patch(agent, revision, "fenced-change", json!([]));
    let marker_refusal = app_reads::capture(
        &mut module,
        desktop_bind,
        &mut Samples::new(),
        "hire_marker",
        CONFIGURE,
        change.clone(),
    )
    .await;
    assert_eq!(marker_refusal["code"], "hire_in_progress");
    fixture.store().with_board_write_for_test(|c| {
        c.execute("UPDATE hire_requests SET last_completed_step='c' WHERE request_key='sample-hire-marker'", [])?;
        c.execute("INSERT INTO agent_catalog_hire_fence VALUES (?1,'sample-hire-marker','@example/persona','1.2.3',42)", [agent])
    }).unwrap();
    let fence_refusal = app_reads::capture(
        &mut module,
        desktop_bind,
        &mut samples,
        "hire_in_progress",
        CONFIGURE,
        change,
    )
    .await;
    assert_eq!(fence_refusal, marker_refusal);
    let unready = flow_switches::capture(
        &fixture,
        &mut module,
        desktop_bind,
        &mut samples,
        "unready_hire_persona",
        read,
    )
    .await;
    assert_eq!(
        unready["result"]["persona"],
        json!({"id":"@example/persona","version":null})
    );
    assert_eq!(unready["result"]["revision"], revision);
    assert_eq!(
        fixture.store().agent_configuration(agent).unwrap().unwrap(),
        before_fence
    );

    capture_catalog_turn_on_settlements(
        &fixture,
        &mut module,
        desktop_bind,
        &mut samples,
        agent,
        revision,
    )
    .await;

    let package = "@cortexkit/flow-memory-keeper-list";
    super::catalog::generation::attach_configuration_previews(&fixture, package).await;
    let installed = flow_switches::capture(
        &fixture,
        &mut module,
        desktop_bind,
        &mut samples,
        "installed_unlisted_catalog_flow",
        json!({"agentId": hired["agent_id"]}),
    )
    .await;
    let rows = installed["result"]["other"]["flows"].as_array().unwrap();
    assert_eq!(
        rows.iter().filter(|row| row["package"] == package).count(),
        1
    );
    let row = rows.iter().find(|row| row["package"] == package).unwrap();
    assert_eq!(row["checked"], false);
    assert_eq!(row["title"], package);
    assert_eq!(row["runs"], "automatic");
    assert!(row.get("flow_ids").is_none());

    for (name, persona, tag, _) in super::catalog::generation::CONFIGURATION_PERSONAS {
        let _unavailable_flow = (name == "catalog_persona_checked_served").then(
            prefrontal_core_module::agent_configuration::test_support::use_configuration_unavailable_flow_fixture,
        );
        let preview = flow_switches::capture(
            &fixture,
            &mut module,
            desktop_bind,
            &mut samples,
            name,
            json!({"personaId":persona}),
        )
        .await;
        let title = if name == "catalog_persona_checked_served" {
            super::catalog::generation::PREVIEW_TITLE
        } else {
            persona
        };
        assert_eq!(
            preview["result"]["persona"],
            json!({"id":persona,"version":"1.0.0","title":title})
        );
        let row = capability(&preview, tag);
        match name {
            "catalog_persona_checked_served" => {
                assert_eq!(row["checked"], true);
                assert_eq!(row["state"], "served");
                assert_eq!(row["served_by"], "fixture-read");
                assert!(!row["tools"].as_array().unwrap().is_empty());
                let media = capability(
                    &preview,
                    prefrontal_core_module::agent_configuration::test_support::MEDIA_CAPABILITY,
                );
                assert_eq!(media["title"], "Make media");
                assert_eq!(media["tools"].as_array().unwrap().len(), 2);
                let inbox = capability(&preview, prefrontal_base::inbox::tools::CAPABILITY);
                assert_eq!(inbox["title"], "Inbox");
                let other = preview["result"]["other"]["capabilities"]
                    .as_array()
                    .unwrap();
                assert!(other.iter().all(|row| {
                    row["tag"] != "colliculus:image.generate/v1"
                        && row["tag"] != prefrontal_base::worker_tools::SIDEKICK_CAPABILITY
                }));
            }
            "catalog_persona_catalog_unavailable" => {
                assert_eq!(row["checked"], true);
                assert_eq!(row["state"], "catalog_unavailable");
                assert_eq!(row["served_by"], "fixture-catalog-unavailable");
                assert_eq!(row["tools"], json!([]));
            }
            "catalog_persona_optional_served" => {
                assert_eq!(row["checked"], false);
                assert_eq!(row["state"], "served");
                assert_eq!(row["served_by"], "fixture-search");
                assert!(!row["tools"].as_array().unwrap().is_empty());
            }
            _ => unreachable!("unknown configuration preview sample"),
        }
    }

    capture_existing_alfonso_catalog_unavailable(
        &fixture,
        &mut module,
        desktop_bind,
        &mut samples,
        hired["agent_id"].as_str().unwrap(),
    )
    .await;

    capture_private_persona(&mut samples).await;
    capture_ability_flow(&mut samples).await;
    capture_mandatory_override(&mut samples).await;
    plugins::capture_delivery(&mut samples).await;

    module.shutdown().await;

    assert_eq!(
        samples["flow_unavailable"]["reply"]["code"],
        "flow_unavailable"
    );
    fix_skill_ids(&mut samples);
    let bytes = format!("{}\n", serde_json::to_string_pretty(&samples).unwrap());
    let checksum = format!("{:x}  samples.json\n", Sha256::digest(bytes.as_bytes()));
    let pinned =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/agent-configuration-v1");
    let output = std::env::var_os("UPDATE_AGENT_CONFIGURATION_VECTORS").map(PathBuf::from);
    if let Some(directory) = output.as_ref() {
        std::fs::create_dir_all(directory).unwrap();
    }
    for (name, data) in [("samples.json", bytes), ("SHA256SUMS", checksum)] {
        if let Some(directory) = output.as_ref() {
            std::fs::write(directory.join(name), data).unwrap();
        } else {
            assert_eq!(
                std::fs::read_to_string(pinned.join(name)).unwrap(),
                data,
                "{name} drift"
            );
        }
    }
}

/// An automation that runs because an ability is on, for a persona that doesn't
/// list it: read with the ability's name, and refused as a change.
async fn capture_ability_flow(samples: &mut Samples) {
    use prefrontal_core_store::catalog_flow::AbilityFlow;

    let (ability, package) = ("@example/ability-watch", "@example/flow-watch");
    let fixture = Fixture::new();
    let hired = hire_cases::capture(
        &fixture,
        &mut Samples::new(),
        "ability-flow-hire",
        &hire_cases::route("ck-desktop", true, false),
        hire_params("ability-flow-hire", json!({"project_id": PROJECT})),
        RunnerReply::Accept,
    )
    .await;
    let agent = hired["agent_id"].as_str().unwrap();
    assert!(fixture
        .store()
        .replace_ability_flows(&[AbilityFlow {
            agent_id: agent.into(),
            ability: ability.into(),
            package: package.into(),
        }])
        .unwrap());
    let mut module = ModuleHarness::start(|_| fixture.handler.clone(), std::iter::empty()).await;
    let desktop = module
        .bind_route(crate::operator_app_authority::desktop_bind_request(
            12,
            "ck-desktop",
            "config-ability-flow",
        ))
        .await;
    let read = flow_switches::capture(
        &fixture,
        &mut module,
        desktop,
        samples,
        "ability_flow",
        json!({"agentId": agent}),
    )
    .await;
    let row = flow(&read, package);
    assert_eq!(row["from_ability"], ability);
    assert_eq!(row["locked"], true);
    assert_eq!(row["checked"], true);

    let refused = app_reads::capture(
        &mut module,
        desktop,
        samples,
        "ability_flow_change_refused",
        CONFIGURE,
        patch(
            agent,
            read["result"]["revision"].as_i64().unwrap(),
            "ability-flow-off",
            json!([{"kind":"flow", "id":package, "checked":false}]),
        ),
    )
    .await;
    assert_eq!(refused["code"], "item_locked");
    module.shutdown().await;
}

/// Reads a private persona by the `slot` that `persona.list` gives it. The
/// persona lists one capability and one catalog flow of its own, and the
/// fixture serves capabilities it doesn't list, which the reply offers under
/// `other`.
async fn capture_private_persona(samples: &mut Samples) {
    use prefrontal_core_module::persona_selection_test_support::{
        catalog_fixture, private_parent_flow_pins, INHERITED_FLOW,
    };

    let fixture = Fixture::new();
    let [_, flow_pin] = private_parent_flow_pins(&fixture.root);
    catalog_fixture(fixture.manager(), &fixture.root)
        .publish(3, &[flow_pin])
        .await;
    let mut module = ModuleHarness::start(|_| fixture.handler.clone(), std::iter::empty()).await;
    let desktop = module
        .bind_route(crate::operator_app_authority::desktop_bind_request(
            12,
            "ck-desktop",
            "config-private-persona",
        ))
        .await;
    let saved = app_reads::capture(
        &mut module,
        desktop,
        &mut Samples::new(),
        "private_persona_save",
        "persona.save",
        json!({
            "request_key":"config-notes-create", "slug":"config-notes", "title":"Config Notes",
            "summary":"Keeps configuration notes.", "prompt":"Write short notes.",
            "capabilities":[{"capability":"code.read/v1","need":"recommended","delivery":"direct"}],
            "skills":[], "flows":[{"flow":INHERITED_FLOW,"need":"optional"}], "options":[]
        }),
    )
    .await;
    let digest = saved["result"]["digest"]
        .as_str()
        .unwrap_or_else(|| panic!("{saved}"));
    let listed = fixture
        .manager()
        .dispatch_persona_authoring("persona.list", Value::Null);
    let slot = listed.unwrap()["personas"][0]["slot"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(slot, format!("local:persona-config-notes@{digest}"));

    let read = app_reads::capture(
        &mut module,
        desktop,
        samples,
        "private_persona_configuration",
        READ,
        json!({"personaId": slot}),
    )
    .await;
    let result = &read["result"];
    assert_eq!(
        result["persona"],
        json!({"id":"local:persona-config-notes", "version":digest, "title":"Config Notes"})
    );
    let own = capability(&read, "code.read/v1");
    assert_eq!(own["need"], "recommended");
    assert_eq!(own["checked"], true);
    let listed_flow = flow(&read, INHERITED_FLOW);
    assert_eq!(listed_flow["need"], "optional");
    let other = result["other"]["capabilities"].as_array().unwrap();
    assert!(
        other.iter().any(|row| row["tag"] == "web.search/v1"),
        "{read}"
    );
    assert!(result.get("revision").is_none());

    let unknown = app_reads::capture(
        &mut module,
        desktop,
        samples,
        "private_persona_not_found",
        READ,
        json!({"personaId": format!("local:persona-config-notes@{}", "0".repeat(64))}),
    )
    .await;
    assert_eq!(unknown["code"], "persona_not_found");
    assert!(unknown.get("detail").is_none());
    module.shutdown().await;
}

async fn capture_mandatory_override(samples: &mut Samples) {
    let _flow_fixture = use_configuration_flow_fixture();
    let fixture = Fixture::new();
    let desktop = hire_cases::route("ck-desktop", true, false);
    let hired = hire_cases::capture(
        &fixture,
        &mut Samples::new(),
        "mandatory-override-hire",
        &desktop,
        hire_params("mandatory-override-hire", json!({"project_id": PROJECT})),
        RunnerReply::Accept,
    )
    .await;
    let agent = hired["agent_id"].as_str().unwrap();
    let store = fixture.store();
    let revision = store.agent_configuration(agent).unwrap().unwrap().revision;
    let flow_id = instance_flow_id("board-tidy", agent);
    store
        .upsert_flow_instance("board-tidy", agent, Some(5), None, 1)
        .unwrap();
    store
        .set_flow_instance_override(
            &flow_id,
            prefrontal_core_store::flow_instance::InstanceOverride::Disabled,
            1,
        )
        .unwrap();
    let mut module = ModuleHarness::start(|_| fixture.handler.clone(), std::iter::empty()).await;
    let phone = module
        .bind_route(
            RouteBindRequest::new(
                RouteHandle::detached(19, 1),
                RouteTarget::ManagementSurface {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
                BindIdentity::new("fed-phone:sample", "config-phone"),
            )
            .with_principal(callosum()),
        )
        .await;
    let off = flow_switches::capture(
        &fixture,
        &mut module,
        phone,
        samples,
        "mandatory_flow_previously_off",
        json!({"agentId":agent}),
    )
    .await;
    let row = flow(&off, "board-tidy");
    assert_eq!(row["need"], "mandatory");
    assert_eq!(row["checked"], false);
    assert_eq!(row["locked"], false);
    assert_eq!(row["can_turn_on"], true);
    assert_eq!(row["can_turn_off"], false);
    let refused = app_reads::capture(
        &mut module,
        phone,
        samples,
        "mandatory_flow_turn_off_refused",
        CONFIGURE,
        patch(
            agent,
            revision,
            "mandatory-off-refused",
            json!([{"kind":"flow", "id":"board-tidy", "checked":false}]),
        ),
    )
    .await;
    assert_eq!(refused["code"], "item_locked");
    let enabled = app_reads::capture(
        &mut module,
        phone,
        samples,
        "mandatory_flow_turn_on",
        CONFIGURE,
        patch(
            agent,
            revision,
            "mandatory-on",
            json!([{"kind":"flow", "id":"board-tidy", "checked":true}]),
        ),
    )
    .await;
    assert_eq!(enabled["result"]["revision"], revision + 1);
    assert!(!store.flow_instance(&flow_id).unwrap().unwrap().disabled);
    let on = flow_switches::capture(
        &fixture,
        &mut module,
        phone,
        samples,
        "mandatory_flow_restored",
        json!({"agentId":agent}),
    )
    .await;
    assert_eq!(flow(&on, "board-tidy")["checked"], true);
    assert_eq!(flow(&on, "board-tidy")["locked"], true);
    module.shutdown().await;
}

async fn capture_existing_alfonso_catalog_unavailable(
    fixture: &Fixture,
    module: &mut ModuleHarness,
    route: RouteHandle,
    samples: &mut Samples,
    agent: &str,
) {
    use prefrontal_core_module::agent_configuration::test_support::{
        EXISTING_CATALOG_UNAVAILABLE_CAPABILITY as CAPABILITY,
        EXISTING_CATALOG_UNAVAILABLE_TOOL as TOOL,
    };
    use prefrontal_core_store::agent_configuration::{
        AgentConfigurationItem, ApplyAgentConfiguration, ConfigurationActor, ConfigurationDelivery,
        ConfigurationItemChange, ConfigurationItemKind,
    };

    let (_, persona, _, _) = super::catalog::generation::EXISTING_ALFONSO_PERSONA;
    let store = fixture.store();
    let current = store.agent_configuration(agent).unwrap().unwrap();
    let saved = AgentConfigurationItem {
        kind: ConfigurationItemKind::Capability,
        item_id: CAPABILITY.into(),
        incarnation: None,
        checked: true,
        delivery: Some(ConfigurationDelivery::Pinned),
        served_by: Some("fixture-existing-unavailable".into()),
        unticked_tools: Some(vec![TOOL.into()]),
        settings: None,
    };
    let revision = store
        .apply_agent_configuration(ApplyAgentConfiguration {
            agent_id: agent,
            persona_id: persona,
            persona_incarnation: Some("fixture-incarnation"),
            expected_revision: current.revision,
            updated_at_ms: AT,
            updated_by: ConfigurationActor::Person,
            request_key: "seed-existing-catalog-unavailable",
            changes: &[ConfigurationItemChange::Set(saved.clone())],
        })
        .unwrap()
        .revision;
    let read = json!({"agentId":agent});
    let before = flow_switches::capture(
        fixture,
        module,
        route,
        samples,
        "existing_alfonso_catalog_unavailable",
        read.clone(),
    )
    .await;
    assert_eq!(before["result"]["revision"], revision);
    let row = capability(&before, CAPABILITY);
    assert_eq!(row["checked"], true);
    assert_eq!(row["state"], "catalog_unavailable");
    assert_eq!(row["served_by"], "fixture-existing-unavailable");
    assert_eq!(row["delivery"], "pinned");
    assert_eq!(row["tools"], json!([{"name":TOOL,"unticked":true}]));
    let stored = store
        .agent_configuration(agent)
        .unwrap()
        .unwrap()
        .items
        .into_iter()
        .find(|item| item.item_id == CAPABILITY)
        .unwrap();
    assert_eq!(stored, saved);

    let unchecked = app_reads::capture(
        module,
        route,
        samples,
        "existing_alfonso_catalog_unavailable_uncheck",
        CONFIGURE,
        patch(
            agent,
            revision,
            "existing-catalog-unavailable-uncheck",
            json!([{"kind":"capability","id":CAPABILITY,"checked":false}]),
        ),
    )
    .await;
    assert_eq!(unchecked["result"], json!({"revision":revision + 1}));
    let after = flow_switches::capture(
        fixture,
        module,
        route,
        samples,
        "existing_alfonso_catalog_unavailable_after_uncheck",
        read,
    )
    .await;
    assert_eq!(after["result"]["revision"], revision + 1);
    let row = capability(&after, CAPABILITY);
    assert_eq!(row["checked"], false);
    assert_eq!(row["state"], "catalog_unavailable");
    assert_eq!(row["served_by"], "fixture-existing-unavailable");
    assert_eq!(row["delivery"], "pinned");
    assert_eq!(row["tools"], json!([{"name":TOOL,"unticked":true}]));
    let stored = store
        .agent_configuration(agent)
        .unwrap()
        .unwrap()
        .items
        .into_iter()
        .find(|item| item.item_id == CAPABILITY)
        .unwrap();
    assert_eq!(
        stored,
        AgentConfigurationItem {
            checked: false,
            ..saved
        }
    );
}

async fn capture_catalog_turn_on_refusals(
    fixture: &Fixture,
    module: &mut ModuleHarness,
    route: RouteHandle,
    samples: &mut Samples,
    agent: &str,
    revision: i64,
) {
    use prefrontal_core_store::catalog_flow::{FlowSelection, TurnOn, TurnOnOutcome};

    let package = "@example/flow-watch";
    let turn_on = json!({"kind":"flow", "id":package, "checked":true});
    let mixed = app_reads::capture(
        module,
        route,
        samples,
        "flow_change_must_be_alone",
        CONFIGURE,
        patch(
            agent,
            revision,
            "turn-on-mixed",
            json!([
                turn_on, {"kind":"skill", "id":"fixture-notes", "checked":true}
            ]),
        ),
    )
    .await;
    assert_eq!(mixed["code"], "flow_change_must_be_alone");

    // Record a replay while the first request is still waiting for Basal.
    let key = "turn-on-pending";
    let store = fixture.store();
    let inputs = store.catalog_plan_inputs(agent).unwrap();
    assert_eq!(
        store
            .begin_catalog_flow_turn_on(TurnOn {
                selection: FlowSelection {
                    agent,
                    inputs: &inputs,
                    projection: store.catalog_projection_version().1,
                    listed: Some(&[]),
                    fallback_persona: "swe-head",
                },
                package,
                request_key: key,
                expected_revision: revision,
            })
            .unwrap(),
        TurnOnOutcome::Pending
    );
    let pending = app_reads::capture(
        module,
        route,
        samples,
        "flow_change_unconfirmed",
        CONFIGURE,
        patch(agent, revision, key, json!([turn_on])),
    )
    .await;
    assert_eq!(pending["code"], "flow_change_unconfirmed");
    assert_eq!(pending["detail"]["retryable"], true);
    assert_eq!(
        pending["detail"]["causes"][0]["code"],
        "automation_change_open"
    );

    // A different request key for the same flow while the first is pending.
    let second = app_reads::capture(
        module,
        route,
        samples,
        "flow_change_pending",
        CONFIGURE,
        patch(agent, revision, "turn-on-second", json!([turn_on])),
    )
    .await;
    assert_eq!(second["code"], "flow_change_pending");
}

async fn capture_catalog_turn_on_settlements(
    fixture: &Fixture,
    module: &mut ModuleHarness,
    route: RouteHandle,
    samples: &mut Samples,
    agent: &str,
    revision: i64,
) {
    use prefrontal_core_store::catalog_flow::{
        Answer, FlowSelection, State, TurnOn, TurnOnOutcome,
    };
    use prefrontal_core_store::catalog_reconcile::Selections;
    use prefrontal_core_store::entorhinal_residence::EntorhinalResidence;

    let store = fixture.store();
    // The fence test leaves a hire fence behind; clear it so the follower can
    // claim the pending intent.
    store
        .with_board_write_for_test(|c| {
            c.execute(
                "DELETE FROM agent_catalog_hire_fence WHERE agent_id=?1",
                [agent],
            )?;
            c.execute(
                "DELETE FROM hire_requests WHERE request_key='sample-hire-marker'",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    store
        .record_entorhinal_residence_with_move_state(
            &EntorhinalResidence {
                agent_id: agent.to_owned(),
                status: "held_here".into(),
                holder: None,
                holder_box: None,
                holder_name: None,
                epoch: 1,
                observed_at_ms: 1,
            },
            Some(false),
        )
        .unwrap();
    // Keep the installed default eligible while settling the sample's flows.
    store
        .reconcile_catalog_selections(
            Selections {
                locked: [
                    ("@example/person-choice".to_owned(), "1".to_owned()),
                    ("@example/hello-skill".to_owned(), "1".to_owned()),
                    (DEFAULT_HEAD_PERSONA.to_owned(), "41".repeat(16)),
                ]
                .into_iter()
                .collect(),
                persona_versions: [(DEFAULT_HEAD_PERSONA.to_owned(), "42.0.0".into())].into(),
                ..Default::default()
            },
            AT,
        )
        .unwrap();
    assert_eq!(
        store.agent_configuration(agent).unwrap().unwrap().revision,
        revision,
        "catalog read must not detach earlier samples"
    );

    // Settle the original turn-on as Ensured, as Automations would, then replay
    // the same request key through the real handler.
    let inputs = store.catalog_plan_inputs(agent).unwrap();
    let send = store
        .claim_catalog_flow(
            &FlowSelection {
                agent,
                inputs: &inputs,
                projection: store.catalog_projection_version().1,
                listed: Some(&[]),
                fallback_persona: "swe-head",
            },
            &std::collections::BTreeMap::new(),
        )
        .unwrap()
        .expect("pending turn-on must be claimable");
    assert!(send.ensure);
    assert_eq!(send.package, "@example/flow-watch");
    assert!(store
        .settle_catalog_flow(&send, Answer::State(State::Ensured, None, None), AT)
        .unwrap());
    let applied_revision = revision + 1;
    assert_eq!(
        store.agent_configuration(agent).unwrap().unwrap().revision,
        applied_revision
    );
    let applied = app_reads::capture(
        module,
        route,
        samples,
        "flow_change_applied",
        CONFIGURE,
        patch(
            agent,
            revision,
            "turn-on-pending",
            json!([{"kind":"flow", "id":"@example/flow-watch", "checked":true}]),
        ),
    )
    .await;
    assert_eq!(applied["result"], json!({"revision": applied_revision}));

    // A flow Basal does not have installed.
    let missing_package = "@example/flow-missing";
    let missing_key = "turn-on-not-installed";
    let missing_turn_on = json!({"kind":"flow", "id": missing_package, "checked":true});
    let inputs = store.catalog_plan_inputs(agent).unwrap();
    assert_eq!(
        store
            .begin_catalog_flow_turn_on(TurnOn {
                selection: FlowSelection {
                    agent,
                    inputs: &inputs,
                    projection: store.catalog_projection_version().1,
                    listed: Some(&[]),
                    fallback_persona: "swe-head",
                },
                package: missing_package,
                request_key: missing_key,
                expected_revision: applied_revision,
            })
            .unwrap(),
        TurnOnOutcome::Pending
    );
    let inputs = store.catalog_plan_inputs(agent).unwrap();
    let send = store
        .claim_catalog_flow(
            &FlowSelection {
                agent,
                inputs: &inputs,
                projection: store.catalog_projection_version().1,
                listed: Some(&[]),
                fallback_persona: "swe-head",
            },
            &std::collections::BTreeMap::new(),
        )
        .unwrap()
        .expect("missing turn-on must be claimable");
    assert!(store
        .settle_catalog_flow(&send, Answer::State(State::NotInstalled, None, None), AT)
        .unwrap());
    let not_installed = app_reads::capture(
        module,
        route,
        samples,
        "flow_not_installed",
        CONFIGURE,
        patch(
            agent,
            applied_revision,
            missing_key,
            json!([missing_turn_on]),
        ),
    )
    .await;
    assert_eq!(not_installed["code"], "flow_not_installed");

    // A flow the engine refuses to turn on.
    let refused_package = "@example/flow-blocked";
    let refused_key = "turn-on-refused";
    let refused_turn_on = json!({"kind":"flow", "id": refused_package, "checked":true});
    let inputs = store.catalog_plan_inputs(agent).unwrap();
    assert_eq!(
        store
            .begin_catalog_flow_turn_on(TurnOn {
                selection: FlowSelection {
                    agent,
                    inputs: &inputs,
                    projection: store.catalog_projection_version().1,
                    listed: Some(&[]),
                    fallback_persona: "swe-head",
                },
                package: refused_package,
                request_key: refused_key,
                expected_revision: applied_revision,
            })
            .unwrap(),
        TurnOnOutcome::Pending
    );
    let inputs = store.catalog_plan_inputs(agent).unwrap();
    let send = store
        .claim_catalog_flow(
            &FlowSelection {
                agent,
                inputs: &inputs,
                projection: store.catalog_projection_version().1,
                listed: Some(&[]),
                fallback_persona: "swe-head",
            },
            &std::collections::BTreeMap::new(),
        )
        .unwrap()
        .expect("refused turn-on must be claimable");
    assert!(store
        .settle_catalog_flow(
            &send,
            Answer::Refused {
                code: "version_revoked".into(),
                causes: Some(json!([{"code":"version_revoked", "group":"permission"}])),
            },
            AT
        )
        .unwrap());
    let refused = app_reads::capture(
        module,
        route,
        samples,
        "flow_change_refused",
        CONFIGURE,
        patch(
            agent,
            applied_revision,
            refused_key,
            json!([refused_turn_on]),
        ),
    )
    .await;
    assert_eq!(refused["code"], "flow_change_refused");
    assert_eq!(refused["detail"]["code"], "version_revoked");
    assert_eq!(refused["detail"]["causes"][0]["code"], "automation_refused");
    assert_eq!(refused["detail"]["causes"][1]["code"], "version_revoked");
    assert_eq!(refused["detail"]["causes"][1]["module"], "basal");
}

async fn capture_direct_head_tools(
    fixture: &Fixture,
    module: &mut ModuleHarness,
    route: RouteHandle,
    samples: &mut Samples,
    agent: &str,
) {
    use prefrontal_base::fetch_plan::plan::{
        build_plan, ComposedTool, PlanItem, PlanSpec, ToolItem,
    };

    let store = fixture.store();
    let mut binding = store.runner_head_binding(agent).unwrap().unwrap();
    for (sample, omitted) in [
        ("direct_head_configuration", false),
        ("direct_head_configuration_with_omissions", true),
    ] {
        let mut spec = PlanSpec::default();
        let mut expected = std::collections::BTreeMap::new();
        for (provider, preset, entries) in [
            (
                "cerebellum",
                None,
                [
                    ("browser_use", "browser.use/v1"),
                    ("computer_use", "computer.use/v1"),
                ],
            ),
            (
                "plexus",
                Some("head"),
                [
                    ("code_search", "code.search.public/v1"),
                    ("web_search", "web.search/v1"),
                ],
            ),
        ] {
            let entries = if omitted { &entries[..1] } else { &entries[..] };
            let tools = entries
                .iter()
                .map(|&(name, tag)| {
                    expected.insert(name, provider);
                    ComposedTool {
                        name: name.into(),
                        capabilities: vec![tag.into()],
                    }
                })
                .collect();
            let params = if provider == "cerebellum" {
                json!({"direct": entries.iter().map(|(name, _)| name).collect::<Vec<_>>(),
                    "tools": ["browser_use", "computer_use", "ability_use"]})
            } else {
                json!({"capabilities": entries.iter().map(|(_, tag)| tag).collect::<Vec<_>>()})
            };
            spec.tool_items.push(ToolItem {
                item: PlanItem {
                    provider: provider.into(),
                    preset: preset.map(str::to_owned),
                    params: params.as_object().unwrap().clone(),
                    optional: false,
                },
                tools,
            });
        }
        let plan = build_plan(&spec).unwrap();
        binding.plan = plan.value;
        binding.plan_identity = plan.identity;
        store.record_runner_head_plan(&binding, AT).unwrap();
        assert!(store
            .mark_runner_head_adopted(agent, &binding.plan_identity, AT)
            .unwrap());

        let page = flow_switches::capture(
            fixture,
            module,
            route,
            samples,
            sample,
            json!({"agentId":agent}),
        )
        .await;
        let result = &page["result"];
        let actual: std::collections::BTreeMap<_, _> = [result, &result["other"]]
            .into_iter()
            .flat_map(|group| group["capabilities"].as_array().unwrap())
            .flat_map(|row| {
                row["tools"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter_map(move |tool| {
                        let name = tool["name"].as_str().unwrap();
                        use prefrontal_base::runner_head_tools::{
                            is_cerebellum_head_tool, is_plexus_head_search,
                        };
                        (is_cerebellum_head_tool(name) || is_plexus_head_search(name))
                            .then(|| (name, row["served_by"].as_str().unwrap()))
                    })
            })
            .collect();
        assert_eq!(actual, expected, "{sample}");
    }
}

/// Switches `code.read/v1` to the module whose `web` tool clashes with web
/// search and, in the same change, unticks that tool. `unticked_tools` names
/// the new module's tools; naming a tool only the old module has is refused.
async fn capture_served_by_change(
    fixture: &Fixture,
    module: &mut ModuleHarness,
    route: RouteHandle,
    samples: &mut Samples,
    agent: &str,
) {
    let store = fixture.store();
    let before = store.agent_configuration(agent).unwrap().unwrap();
    let switch = |unticked: &str| {
        json!([{"kind":"capability", "id":"code.read/v1",
            "served_by":"fixture-conflict", "unticked_tools":[unticked]}])
    };
    let refused = app_reads::capture(
        module,
        route,
        &mut Samples::new(),
        "served_by_change_old_tool",
        CONFIGURE,
        patch(
            agent,
            before.revision,
            "served-by-change-old-tool",
            switch("outline"),
        ),
    )
    .await;
    assert_eq!(refused["code"], "invalid_params", "{refused}");
    assert_eq!(store.agent_configuration(agent).unwrap().unwrap(), before);

    let saved = app_reads::capture(
        module,
        route,
        samples,
        "configure_served_by_change",
        CONFIGURE,
        patch(agent, before.revision, "served-by-change", switch("web")),
    )
    .await;
    assert_eq!(saved["result"], json!({"revision": before.revision + 1}));
    let row = store
        .agent_configuration(agent)
        .unwrap()
        .unwrap()
        .items
        .into_iter()
        .find(|item| item.item_id == "code.read/v1")
        .unwrap();
    assert_eq!(row.served_by.as_deref(), Some("fixture-conflict"));
    assert_eq!(row.unticked_tools, Some(vec!["web".to_owned()]));
}

async fn capture_option_changes(
    fixture: &Fixture,
    module: &mut ModuleHarness,
    route: RouteHandle,
    samples: &mut Samples,
    agent: &str,
) {
    let store = fixture.store();
    let mut binding = store.runner_head_binding(agent).unwrap().unwrap();
    // The sample runner supplies no system text. Seed an accepted option stamp
    // so the read can distinguish the runner's style from the saved one.
    binding.plan["system_text_items"] = json!([{
        "provider": prefrontal_core::MODULE_ID,
        "params": {"options": {"reply_style":"while_working"}, "message_tool":"say"}
    }]);
    binding.plan_identity =
        prefrontal_base::fetch_plan::plan::plan_identity(&binding.plan).unwrap();
    store.record_runner_head_plan(&binding, AT).unwrap();
    assert!(store
        .mark_runner_head_adopted(agent, &binding.plan_identity, AT)
        .unwrap());

    let snapshot = || store.agent_configuration_with_options(agent).unwrap();
    let before = snapshot();
    let item = json!({"kind":"capability", "id":"shell.exec/v1", "checked":true});
    let option = |id, value| json!({"kind":"option", "id":id, "value":value});
    let end_of_turn = option("reply_style", "end_of_turn");
    let mut unrecorded = Samples::new();
    for (name, change, code) in [
        (
            "option_unknown_id",
            option("unknown", "end_of_turn"),
            "invalid",
        ),
        (
            "option_unknown_value",
            option("reply_style", "unknown"),
            "invalid",
        ),
        (
            "option_with_checked",
            json!({"kind":"option", "id":"reply_style", "value":"end_of_turn", "checked":true}),
            "invalid_params",
        ),
        (
            "option_missing_value",
            json!({"kind":"option", "id":"reply_style"}),
            "invalid_params",
        ),
        (
            "option_non_string_value",
            json!({"kind":"option", "id":"reply_style", "value":true}),
            "invalid_params",
        ),
    ] {
        let output = if code == "invalid" {
            &mut *samples
        } else {
            &mut unrecorded
        };
        let refused = app_reads::capture(
            module,
            route,
            output,
            name,
            CONFIGURE,
            patch(agent, 1, name, json!([item, change])),
        )
        .await;
        assert_eq!(refused["code"], code, "{name}: {refused}");
        assert_eq!(snapshot(), before, "{name} changed the saved configuration");
    }
    let refused = app_reads::capture(
        module,
        route,
        &mut unrecorded,
        "item_with_value",
        CONFIGURE,
        patch(
            agent,
            1,
            "item-with-value",
            json!([
                end_of_turn,
                {"kind":"capability", "id":"shell.exec/v1", "checked":true, "value":"end_of_turn"}
            ]),
        ),
    )
    .await;
    assert_eq!(refused["code"], "invalid_params");
    assert_eq!(snapshot(), before);

    let mixed = patch(agent, 1, "option-save", json!([end_of_turn, item]));
    let saved = app_reads::capture(
        module,
        route,
        samples,
        "option_save",
        CONFIGURE,
        mixed.clone(),
    )
    .await;
    assert_eq!(saved["result"], json!({"revision": 2}));
    let configured = flow_switches::capture(
        fixture,
        module,
        route,
        samples,
        "after_option_save",
        json!({"agentId":agent}),
    )
    .await;
    assert_eq!(configured["result"]["options"][0]["value"], "end_of_turn");
    assert_eq!(
        configured["result"]["options"][0]["applied"],
        "while_working"
    );
    assert_eq!(capability(&configured, "shell.exec/v1")["checked"], true);

    let while_working = option("reply_style", "while_working");
    let before_stale = snapshot();
    let stale = app_reads::capture(
        module,
        route,
        &mut unrecorded,
        "stale_option_save",
        CONFIGURE,
        patch(
            agent,
            1,
            "stale-option-save",
            json!([while_working, {"kind":"capability", "id":"shell.exec/v1", "checked":false}]),
        ),
    )
    .await;
    assert_eq!(stale["code"], "configuration_changed");
    assert_eq!(snapshot(), before_stale);
    let edited = app_reads::capture(
        module,
        route,
        &mut unrecorded,
        "option_save_with_waiting_capability",
        CONFIGURE,
        patch(agent, 2, "waiting-capability", json!([while_working])),
    )
    .await;
    assert_eq!(edited["result"], json!({"revision":3}));
    let (row, options) = snapshot();
    assert_eq!(row.unwrap().items, before_stale.0.unwrap().items);
    assert_eq!(
        options.get("reply_style").map(String::as_str),
        Some("while_working")
    );
    assert_eq!(
        store.runner_head_binding(agent).unwrap().unwrap().plan,
        binding.plan
    );

    let replay = app_reads::capture(
        module,
        route,
        &mut unrecorded,
        "option_save_replay",
        CONFIGURE,
        mixed,
    )
    .await;
    assert_eq!(replay, saved);
    assert_eq!(snapshot().0.unwrap().revision, 3);
    assert_eq!(snapshot().1, options);
}

fn seed_legacy_catalog_choices(fixture: &Fixture, agent: &str) -> i64 {
    use prefrontal_core_store::agent_configuration::{
        AgentConfigurationItem, ApplyAgentConfiguration, ConfigurationActor, ConfigurationDelivery,
        ConfigurationItemChange, ConfigurationItemKind,
    };

    let choice = |kind, id: &str, checked, delivery| {
        ConfigurationItemChange::Set(AgentConfigurationItem {
            kind,
            item_id: id.into(),
            incarnation: None,
            checked,
            delivery,
            served_by: None,
            unticked_tools: None,
            settings: None,
        })
    };
    let store = fixture.store();
    let original = store.agent_configuration(agent).unwrap().unwrap();
    let save = |request_key, updated_by, expected_revision, changes: &[_]| {
        store
            .apply_agent_configuration(ApplyAgentConfiguration {
                agent_id: agent,
                persona_id: &original.persona_id,
                persona_incarnation: original.persona_incarnation.as_deref(),
                expected_revision,
                updated_at_ms: AT,
                updated_by,
                request_key,
                changes,
            })
            .unwrap()
            .revision
    };
    let person = save(
        "person-skill",
        ConfigurationActor::Person,
        original.revision,
        &[choice(
            ConfigurationItemKind::Skill,
            "@example/person-choice",
            false,
            Some(ConfigurationDelivery::Pinned),
        )],
    );
    save(
        "catalog-install:fixture",
        ConfigurationActor::System,
        person,
        &[
            choice(
                ConfigurationItemKind::Flow,
                "@example/hello-flow",
                true,
                None,
            ),
            choice(
                ConfigurationItemKind::Skill,
                "@example/hello-skill",
                true,
                Some(ConfigurationDelivery::Search),
            ),
        ],
    )
}
