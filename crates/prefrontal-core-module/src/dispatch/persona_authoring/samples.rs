use std::collections::BTreeMap;

use serde_json::{json, Value};
use subc_client_rs::test_support::ModuleHarness;
use subc_protocol::{BindIdentity, Principal};

use super::{DELETE, LIST, READ, SAVE};
use crate::{RouteBindRequest, RouteHandle, RouteTarget};

mod editor_contract;
mod installed_catalog;
mod preview;
mod publish;
mod request_status;

struct Capture {
    module: ModuleHarness,
    desktop: RouteHandle,
    phone: RouteHandle,
    samples: BTreeMap<&'static str, Value>,
    log: Vec<Value>,
}

impl Capture {
    /// Send one request from the desktop app and keep the raw exchange.
    async fn try_call(&mut self, method: &str, params: Value) -> Value {
        let request = json!({"method":method, "params":params});
        let corr = self
            .module
            .send_request(self.desktop, serde_json::to_vec(&request).unwrap())
            .await;
        let reply: Value =
            serde_json::from_slice(&self.module.read_reply(self.desktop, corr).await.body).unwrap();
        self.log.push(json!({"request":request, "reply":reply}));
        reply
    }

    async fn call(&mut self, case: &'static str, method: &str, params: Value) -> Value {
        self.on(self.desktop, case, method, params).await
    }

    async fn on(
        &mut self,
        route: RouteHandle,
        case: &'static str,
        method: &str,
        params: Value,
    ) -> Value {
        let request = json!({"method":method, "params":params});
        let corr = self
            .module
            .send_request(route, serde_json::to_vec(&request).unwrap())
            .await;
        let reply: Value =
            serde_json::from_slice(&self.module.read_reply(route, corr).await.body).unwrap();
        let mut sample = reply.clone();
        normalize_metadata(&mut sample);
        assert!(self
            .samples
            .insert(case, json!({"request":request, "reply":sample}))
            .is_none());
        reply
    }
}

fn normalize_metadata(value: &mut Value) {
    match value {
        Value::Array(values) => values.iter_mut().for_each(normalize_metadata),
        Value::Object(object) => {
            for (key, value) in object.iter_mut() {
                match key.as_str() {
                    "created_at_ms" | "updated_at_ms" => {
                        assert!(value.as_i64().is_some());
                        *value = json!(0);
                    }
                    "lineage" => {
                        assert_eq!(value.as_str().unwrap().len(), 32);
                        *value = json!("<lineage>");
                    }
                    _ => normalize_metadata(value),
                }
            }
        }
        _ => {}
    }
}

fn create(key: &str, slug: &str, prompt: &str) -> Value {
    json!({"request_key":key, "slug":slug, "title":"Triage", "summary":"Triage requests.",
        "prompt":prompt, "capabilities":[], "skills":[], "flows":[], "options":[]})
}

fn edit(key: &str, read: &Value, prompt: &str) -> Value {
    json!({"request_key":key, "digest":read["digest"], "title":read["title"], "summary":read["summary"],
        "prompt":prompt, "body":read["body"], "requires":read["requires"]})
}

fn error(reply: &Value, code: &str) {
    assert_eq!(reply["code"], code, "{reply}");
}

async fn capture_routes(handler: &crate::CoreHandler) -> (Capture, RouteHandle) {
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let desktop = module
        .bind_route(crate::operator_app_authority::desktop_bind_request(
            12,
            "ck-desktop",
            "persona-authoring-desktop",
        ))
        .await;
    let bind = |slot, client: &str, session| {
        RouteBindRequest::new(
            RouteHandle::detached(slot, 1),
            RouteTarget::ManagementSurface {
                module_id: prefrontal_core::MODULE_ID.into(),
            },
            BindIdentity::new(client, session),
        )
    };
    let phone = module
        .bind_route(
            bind(13, "fed-phone:sample", "persona-authoring-phone").with_principal(
                Principal::Reserved {
                    module_id: "callosum".into(),
                },
            ),
        )
        .await;
    let unstamped = module
        .bind_route(bind(14, "fed-phone:sample", "untrusted-phone"))
        .await;
    let capture = Capture {
        module,
        desktop,
        phone,
        samples: BTreeMap::new(),
        log: Vec::new(),
    };
    (capture, unstamped)
}

#[tokio::test]
async fn persona_authoring_samples_match_real_handlers() {
    let (handler, root) = crate::bind_identity_tests::initialized_handler_at();
    let state = handler.state().unwrap();
    let (mut capture, unstamped) = capture_routes(&handler).await;
    let create_a = create("first", "triage", "Triage incoming requests.\n");
    let mut claim = create_a.clone();
    claim["operator"] = json!("desktop");
    error(
        &capture.on(unstamped, "unstamped-caller", SAVE, claim).await,
        "caller_not_admitted",
    );
    let a = capture.call("create", SAVE, create_a.clone()).await["result"].clone();
    request_status::record_save(&mut capture, &create_a, &a).await;
    assert_eq!(a["version"], 1);
    let a_digest = a["digest"].as_str().unwrap();
    let a_package = state
        .store
        .private_persona(a_digest)
        .unwrap()
        .unwrap()
        .bytes;
    let read = capture.call("read", READ, json!({"digest":a_digest})).await["result"].clone();
    assert_eq!(read["requires"], json!({"packages":{}}));
    assert_eq!(read["prompt"], "Triage incoming requests.\n");

    let same = capture
        .call(
            "unchanged-edit",
            SAVE,
            edit("same", &read, read["prompt"].as_str().unwrap()),
        )
        .await;
    assert_eq!(same["result"], a);
    let mut fork = json!({"request_key":"fork", "slug":"forked", "from":{"digest":a_digest}});
    let private = capture
        .on(capture.phone, "fork-private", SAVE, fork.clone())
        .await["result"]
        .clone();
    let private_read = state
        .store
        .private_persona(private["digest"].as_str().unwrap())
        .unwrap()
        .unwrap();
    assert_eq!(
        private_read.bytes.checked_package().unwrap().title,
        "Triage"
    );
    assert!(private_read.forked_from.is_none());
    fork["title"] = json!("Triage");
    error(
        &capture.call("key-conflict-default", SAVE, fork).await,
        "request_key_conflict",
    );
    error(
        &capture
            .call(
                "name-taken",
                SAVE,
                create("new-key", "triage", "Already taken.\n"),
            )
            .await,
        "persona_name_taken",
    );

    let old_slot = format!("{}@{a_digest}", a["name"].as_str().unwrap());
    let fake_slot = format!(
        "{}@{}",
        private["name"].as_str().unwrap(),
        private["digest"].as_str().unwrap()
    );
    state
        .store
        .set_quick_session_personas([&old_slot, &fake_slot, &old_slot])
        .unwrap();
    state
        .store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "INSERT INTO agent (agent_id,name,tag,role,created_at_ms,updated_at_ms)
                 VALUES ('authoring-alpha','Alpha','test','assistant',1,1)",
                [],
            )
        })
        .unwrap();
    state
        .store
        .import_local_persona_pin_for_test("authoring-alpha", &a_package)
        .unwrap();
    let removal = json!({"request_key":"first", "digest":a_digest});
    let in_use = capture.call("in-use", DELETE, removal.clone()).await;
    error(&in_use, "persona_in_use");
    assert_eq!(
        in_use["detail"],
        json!({"agents":["authoring-alpha"], "slots":[0,2],
            "causes":[{"code":"persona_in_use", "group":"settings", "started":"no"}]})
    );
    // The read lists the same users the delete refusal named.
    let in_use_read = capture
        .call("read-in-use", READ, json!({"digest":a_digest}))
        .await["result"]
        .clone();
    assert_eq!(
        in_use_read["used_by"],
        json!({"agents":[{"agent_id":"authoring-alpha","name":"Alpha","version":1}],
            "slots":[{"slot":0,"version":1},{"slot":2,"version":1}]})
    );

    let change = edit("change", &read, "Triage incoming requests by urgency.\n");
    let mut unsupported = change.clone();
    unsupported["body"]["delegates_to"] = json!({});
    error(
        &capture.call("base-unsupported", SAVE, unsupported).await,
        "persona_base_unsupported",
    );

    let mut ineligible = change.clone();
    ineligible["body"]["capabilities"] =
        json!([{"capability":"prefrontal:work/v1","need":"mandatory"}]);
    state
        .store
        .hold_private_persona_edit_for_test("authoring-alpha", true)
        .unwrap();
    let moving = capture.call("agent-moving", SAVE, ineligible.clone()).await;
    error(&moving, "persona_in_move");
    assert_eq!(
        moving["detail"],
        json!({"agents":["authoring-alpha"],
        "causes":[{"code":"persona_in_move", "group":"wait", "started":"no"}]})
    );
    assert_eq!(
        state
            .store
            .agent_local_persona("authoring-alpha")
            .unwrap()
            .unwrap()
            .digest,
        a_digest
    );
    state
        .store
        .hold_private_persona_edit_for_test("authoring-alpha", false)
        .unwrap();
    let refused = capture.call("slot-ineligible", SAVE, ineligible).await;
    error(&refused, "persona_slot_ineligible");
    assert_eq!(
        refused["detail"],
        json!({"slots":[0,2],
        "causes":[{"code":"persona_needed_for_sessions", "group":"settings", "started":"no"}]})
    );
    assert_eq!(
        state.store.quick_session_personas().unwrap().unwrap()[0],
        old_slot
    );

    let b = capture.call("edit-repoint", SAVE, change.clone()).await["result"].clone();
    assert_eq!(b["version"], 2);
    let b_digest = b["digest"].as_str().unwrap();
    let new_slot = format!("{}@{b_digest}", a["name"].as_str().unwrap());
    assert_eq!(
        state.store.quick_session_personas().unwrap().unwrap(),
        [new_slot.clone(), fake_slot, new_slot]
    );
    assert_eq!(
        state
            .store
            .agent_local_persona("authoring-alpha")
            .unwrap()
            .unwrap()
            .digest,
        b_digest
    );
    let stale = capture
        .call(
            "stale",
            SAVE,
            edit("stale", &read, read["prompt"].as_str().unwrap()),
        )
        .await;
    error(&stale, "persona_edit_stale");
    assert_eq!(
        stale["detail"],
        json!({"digest":a_digest,"latest_digest":b_digest,"latest_version":2,
            "causes":[{"code":"persona_edited_meanwhile", "group":"input", "started":"no"}]})
    );

    let b_read = capture
        .call("read-edited", READ, json!({"digest":b_digest}))
        .await["result"]
        .clone();
    let back = edit("back", &b_read, read["prompt"].as_str().unwrap());
    let exists = capture.call("version-exists", SAVE, back.clone()).await;
    error(&exists, "persona_version_exists");
    assert_eq!(
        exists["detail"],
        json!({"digest":a_digest,"version":1,
        "causes":[{"code":"persona_edited_meanwhile", "group":"input", "started":"no"}]})
    );

    let deleted = capture.call("delete", DELETE, removal.clone()).await;
    assert_eq!(deleted["result"], json!({"digest":a_digest}));
    request_status::record_delete(&mut capture, &removal, &deleted["result"]).await;
    assert!(state
        .store
        .private_persona(b_digest)
        .unwrap()
        .unwrap()
        .edited_from
        .is_none());
    error(
        &capture
            .call("missing-read", READ, json!({"digest":a_digest}))
            .await,
        "private_persona_missing",
    );
    let c = capture.call("edit-back", SAVE, back).await["result"].clone();
    assert_eq!(c["digest"], a_digest);
    assert_eq!(c["version"], 3);

    let reopened = prefrontal_test_support::copy_store_for_restart(
        &root.join("store.sqlite"),
        "route-bind-scope-test",
    );
    let retry = |method, params| {
        prefrontal_core_module::persona_authoring::dispatch(
            &reopened,
            &Default::default(),
            &prefrontal_base::catalog_blob::BlobCache::for_database(&root.join("store.sqlite")),
            method,
            params,
        )
        .unwrap()
    };
    assert_eq!(retry(SAVE, create_a.clone()), a);
    assert_eq!(retry(SAVE, change), b);
    assert_eq!(retry(DELETE, removal), deleted["result"]);
    assert_eq!(
        reopened
            .agent_local_persona("authoring-alpha")
            .unwrap()
            .unwrap()
            .digest,
        a_digest
    );
    assert_eq!(
        capture
            .on(capture.phone, "replay-create", SAVE, create_a)
            .await["result"],
        a
    );
    let unused = capture
        .call(
            "create-unused",
            SAVE,
            create("unused", "unused", "Nobody uses this yet.\n"),
        )
        .await["result"]
        .clone();
    let list = capture.call("list", LIST, json!({})).await;
    assert_eq!(list["result"]["personas"].as_array().unwrap().len(), 4);
    let used_by = |digest: &Value| {
        list["result"]["personas"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| &row["digest"] == digest)
            .unwrap()["used_by"]
            .clone()
    };
    // Editing version 2 into version 3 moved its users to version 3; the
    // older version's row still lists them, with the version they use.
    let triage_users = json!({"agents":[{"agent_id":"authoring-alpha","name":"Alpha","version":3}],
        "slots":[{"slot":0,"version":3},{"slot":2,"version":3}]});
    assert_eq!(used_by(&c["digest"]), triage_users);
    assert_eq!(used_by(&b["digest"]), triage_users);
    assert_eq!(
        used_by(&private["digest"]),
        json!({"agents":[], "slots":[{"slot":1,"version":1}]})
    );
    assert_eq!(used_by(&unused["digest"]), json!({"agents":[], "slots":[]}));
    assert_eq!(
        list["result"]["personas"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|row| row["name"] == a["name"] && row["latest"] == true)
            .count(),
        1
    );

    collect_invalid(&mut capture).await;
    request_status::record_delayed_save(&mut capture).await;
    collect_catalog(&mut capture, &state.manager, &root).await;
    let actual = json!({"schema":"persona-authoring-v1", "samples":capture.samples});
    if let Some(path) = std::env::var_os("PERSONA_AUTHORING_VECTORS_OUTPUT") {
        std::fs::write(
            path,
            format!("{}\n", serde_json::to_string_pretty(&actual).unwrap()),
        )
        .unwrap();
    } else {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../test-vectors/persona-authoring-v1/save-ops.json");
        let expected: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        assert_eq!(actual, expected);
    }
}

async fn collect_invalid(capture: &mut Capture) {
    let unknown = create("invalid-template", "broken", "{{ options.missing }}\n");
    error(
        &capture.call("template-invalid", SAVE, unknown).await,
        "persona_template_invalid",
    );
    let mut option = create("message-tool", "broken", "No reply option.\n");
    option["options"] = json!([{"id":"reply","title":"Reply","default":"say", "values":[
        {"id":"say","title":"Say","message_tool":"say"}]}]);
    error(
        &capture.call("message-tool-option", SAVE, option).await,
        "persona_message_tool_option",
    );
    let fork = json!({"request_key":"fork-missing", "slug":"broken", "from":{"name":"@fixture/persona-missing","version":"1.0.0"}});
    error(
        &capture.call("fork-missing-dependency", SAVE, fork).await,
        "persona_dependency_missing",
    );
}

async fn collect_catalog(
    capture: &mut Capture,
    manager: &prefrontal_core_module::manager_runtime::ManagerRuntime,
    root: &std::path::Path,
) {
    use prefrontal_core_module::persona_selection_test_support::{catalog_fixture, package_pin};

    let catalog = catalog_fixture(manager, root);
    let names = [
        "@cortexkit/persona-base",
        "@fixture/persona-first",
        "@fixture/persona-second",
        "@fixture/persona-third",
    ];
    let mut pins = Vec::new();
    for (index, name) in names.into_iter().enumerate() {
        let parent = index.checked_sub(1).map(|p| names[p]);
        let version = if index == 0 { "1.3.0" } else { "1.0.0" };
        let packages = parent
            .map(|parent| BTreeMap::from([(parent, if index == 1 { "=1.3.0" } else { "=1.0.0" })]))
            .unwrap_or_default();
        let options = if index <= 1 {
            json!([{"id":"reply","title":"Reply","default":"notify","values":[
                {"id":"say","title":"Say","message_tool":"say"},
                {"id":"notify","title":"Notify","message_tool":"notify"}
            ]}])
        } else {
            json!([])
        };
        pins.push(package_pin(root, json!({
            "schema":"ck-package/v1", "kind":"persona", "name":name, "version":version,
            "summary":"Catalog authoring fixture", "license":"MIT", "source":"https://example.test/personas",
            "requires":{"capabilities":[],"packages":packages},
            "body":{"prompt":"PROMPT.md","capabilities":[],"skills":[],"flows":[],"options":options}
        }), parent, "Catalog authoring prompt.\n", index == 3));
    }
    catalog.publish(3, &pins).await;

    let fork = capture
        .call(
            "fork-catalog",
            SAVE,
            json!({"request_key":"fork-child", "slug":"fork-child",
        "from":{"name":names[1],"version":"1.0.0"}}),
        )
        .await["result"]
        .clone();
    assert_eq!(fork["version"], 1);
    let read = capture
        .call("read-catalog-fork", READ, json!({"digest":fork["digest"]}))
        .await["result"]
        .clone();
    assert_eq!(read["title"], names[1]);
    let mut change = edit("inherited-option", &read, read["prompt"].as_str().unwrap());
    change["body"]["options"][0]["title"] = json!("Message");
    let changed = capture.call("inherited-option-changed", SAVE, change).await;
    error(&changed, "persona_option_changed");
    assert_eq!(
        changed["detail"],
        json!({"option":"reply",
        "causes":[{"code":"persona_option_taken", "group":"input", "started":"no"}]})
    );
    let bad_title = capture
        .call(
            "fork-invalid-title",
            SAVE,
            json!({"request_key":"fork-title", "slug":"bad-title",
        "title":" ", "from":{"name":names[1],"version":"1.0.0"}}),
        )
        .await;
    error(&bad_title, "invalid_params");
    assert_eq!(bad_title["detail"], json!({"field":"title"}));

    // An editor reads the original first and saves the fork with the person's
    // changes in one request.
    let original = capture
        .call(
            "read-installed-catalog-persona",
            READ,
            json!({"name":names[1], "version":"1.0.0"}),
        )
        .await["result"]
        .clone();
    assert_eq!(original["prompt"], "Catalog authoring prompt.\n");
    assert_eq!(original["extends"], names[0]);
    assert_eq!(original["requires"], json!({"packages":{names[0]:"1.3.0"}}));
    for field in [
        "title",
        "summary",
        "body",
        "requires",
        "message_tool_snapshot",
    ] {
        assert_eq!(original[field], read[field], "{field}");
    }
    let changed_fork = |key: &str| {
        let mut params = json!({"request_key":key, "slug":"fork-changed", "title":"My own first",
            "from":{"name":names[1],"version":"1.0.0"}, "summary":"My own summary.",
            "prompt":"My own prompt.\n", "body":original["body"], "requires":original["requires"]});
        params["body"]["capabilities"] =
            json!([{"capability":"web.search/v1","need":"recommended","delivery":"search"}]);
        params
    };
    let mut half = changed_fork("fork-half");
    half.as_object_mut().unwrap().remove("requires");
    let half = capture.call("fork-changes-incomplete", SAVE, half).await;
    error(&half, "invalid_params");
    assert_eq!(half["detail"], json!({"field":"requires"}));
    let mut message_tool = changed_fork("fork-message-tool");
    message_tool["body"]["options"] = json!([]);
    error(
        &capture
            .call("fork-changes-message-tool", SAVE, message_tool)
            .await,
        "persona_message_tool_option",
    );
    let mut draft = changed_fork("unused");
    draft.as_object_mut().unwrap().remove("request_key");
    let preview = manager
        .dispatch_persona_authoring(prefrontal_core_module::persona_authoring::PREVIEW, draft)
        .unwrap();
    assert!(
        preview["instructions"]
            .as_str()
            .unwrap()
            .ends_with("My own prompt."),
        "{preview}"
    );
    let forked = capture
        .call(
            "fork-catalog-with-changes",
            SAVE,
            changed_fork("fork-changed"),
        )
        .await["result"]
        .clone();
    let forked = capture
        .call(
            "read-catalog-fork-with-changes",
            READ,
            json!({"digest":forked["digest"]}),
        )
        .await["result"]
        .clone();
    assert_eq!(
        forked["forked_from"],
        json!({"name":names[1], "version":"1.0.0"})
    );
    assert_eq!(forked["prompt"], "My own prompt.\n");
    assert_eq!(forked["title"], "My own first");
    assert_eq!(
        forked["body"]["capabilities"],
        json!([{"capability":"web.search/v1","need":"recommended","delivery":"search"}])
    );
    error(
        &capture
            .call(
                "read-catalog-persona-not-installed",
                READ,
                json!({"name":names[1], "version":"9.0.0"}),
            )
            .await,
        "persona_dependency_missing",
    );

    let mut too_deep = create("too-deep", "too-deep", "Too many bases.\n");
    too_deep["extends"] = json!(names[3]);
    error(
        &capture.call("chain-too-deep", SAVE, too_deep).await,
        "persona_chain_too_deep",
    );
    collect_renewal(capture, manager, root, &catalog, pins).await;
}

/// One persona takes over a compatible update of its base. Another one waits
/// for its person, because its base got a new major version.
async fn collect_renewal(
    capture: &mut Capture,
    manager: &prefrontal_core_module::manager_runtime::ManagerRuntime,
    root: &std::path::Path,
    catalog: &prefrontal_core_module::persona_selection_test_support::CatalogFixture,
    installed: Vec<Value>,
) {
    use prefrontal_core_module::persona_selection_test_support::package_pin;

    const COACH: &str = "@fixture/persona-coach";
    const GUIDE: &str = "@fixture/persona-guide";
    let with = |coach: &str, guide: &str| {
        let mut pins = installed.clone();
        pins.extend([(COACH, coach), (GUIDE, guide)].map(|(name, version)| {
            package_pin(
                root,
                json!({"schema":"ck-package/v1", "kind":"persona", "name":name, "version":version,
                    "summary":"Renewal fixture", "license":"MIT", "source":"https://example.test/personas",
                    "requires":{"capabilities":[],"packages":{}},
                    "body":{"prompt":"PROMPT.md","capabilities":[],"skills":[],"flows":[],"options":[]}}),
                None,
                &format!("Instructions of {version}.\n"),
                true,
            )
        }));
        pins
    };
    catalog.publish(4, &with("1.0.0", "1.0.0")).await;
    let mut created = Vec::new();
    for (slug, extends) in [("my-coach", COACH), ("my-guide", GUIDE)] {
        let mut params = create(slug, slug, "Speak gently.\n");
        params["extends"] = json!(extends);
        created.push(capture.try_call(SAVE, params).await["result"]["digest"].clone());
    }
    let opened = capture.try_call(READ, json!({"digest":created[0]})).await["result"].clone();

    catalog.publish(5, &with("1.1.0", "2.0.0")).await;
    {
        let following = manager.follow_catalog_plan_changes(&catalog.consumer);
        tokio::pin!(following);
        assert!(futures_util::poll!(following).is_pending());
    }
    let list = capture
        .call("list-after-base-updates", LIST, json!({}))
        .await;
    let latest = |name: &str| {
        list["result"]["personas"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["name"] == name && row["latest"] == true)
            .unwrap()
    };
    let renewed = latest("local:persona-my-coach");
    assert_eq!(renewed["renewed"], true);
    assert_eq!(
        latest("local:persona-my-guide")["update"],
        json!({"package":GUIDE, "from":"1.0.0", "to":"2.0.0", "reason":"major_version"})
    );
    let read = capture
        .call("read-renewed", READ, json!({"digest":renewed["digest"]}))
        .await["result"]
        .clone();
    assert_eq!(read["renewed"], true);
    assert_eq!(read["edited_from"], created[0]);
    let edited = capture
        .call(
            "edit-opened-before-renewal",
            SAVE,
            edit("after-renewal", &opened, "Speak slowly.\n"),
        )
        .await;
    // The answer of an ordinary edit, without a word about the update.
    let name = "local:persona-my-coach";
    assert_eq!(
        edited["result"],
        json!({"digest":edited["result"]["digest"], "name":name, "version":3})
    );
}
