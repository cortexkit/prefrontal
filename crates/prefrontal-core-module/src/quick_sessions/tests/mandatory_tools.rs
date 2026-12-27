//! A session never runs without a tool that its persona can't do without.
use super::*;

async fn reader_catalog(state: &CoreState, root: &Path) -> Arc<CatalogConsumer> {
    use prefrontal_core_module::persona_selection_test_support::{package_pin, publish_catalog};
    let mut pins = catalog_pins(root);
    pins.push(package_pin(
        root,
        json!({"schema":"ck-package/v1", "name":SESSION_READER, "version":"1.0.0", "kind":"persona",
            "summary":"A quick-session persona for tests.", "license":"MIT", "source":"https://example.test/personas",
            "requires":{"capabilities":[], "packages":{SESSION_ROOT:"=1.0.0"}},
            "body":{"prompt":"PROMPT.md","skills":[],"flows":[],"capabilities":[
                {"capability":"code.read/v1","need":"mandatory"},
            ]},
        }),
        Some(SESSION_ROOT),
        "Fixture reader.\n",
        true,
    ));
    publish_catalog(&state.manager, root, &pins).await
}

fn open_reader(key: &str) -> Value {
    let mut request = open(SESSION_READER);
    request["request_key"] = json!(key);
    request
}

#[tokio::test]
async fn a_session_needs_its_personas_mandatory_tools_at_the_start_and_at_a_change() {
    let (handler, root) = initialized_handler_at();
    let state = handler.state().unwrap();
    let catalog = reader_catalog(&state, &root).await;
    let service = service(&state);

    // The editor still lists the tool, and then leaves it out of its answer.
    let fixture = Fixture {
        withheld: Mutex::new(Some("read")),
        ..Default::default()
    };
    let refused = service
        .open(open_reader("withheld"), &fixture, Some(&catalog))
        .await
        .unwrap_err();
    assert_eq!(refused.code, "persona_unavailable");
    assert_eq!(refused.message, "This session can't start yet: Repository Tools didn't offer a tool that this persona needs. Try again in a moment.");
    assert_eq!(
        refused.detail,
        Some(json!({"capability":"code.read/v1", "part":"code.read/v1"}))
    );
    assert!(fixture.sent.lock().unwrap().is_empty());

    let without_editor = Fixture {
        omit_editor: true,
        ..Default::default()
    };
    let refused = service
        .open(open_reader("no-editor"), &without_editor, Some(&catalog))
        .await
        .unwrap_err();
    assert_eq!(refused.code, "persona_unavailable");
    assert_eq!(refused.message, "This session can't start yet: a tool that this persona needs isn't available. Try again in a moment.");
    assert_eq!(
        refused.detail,
        Some(json!({"capability":"code.read/v1", "part":"code.read/v1"}))
    );
    assert!(without_editor.sent.lock().unwrap().is_empty());

    *fixture.withheld.lock().unwrap() = None;
    let opened = service
        .open(open_reader("served"), &fixture, Some(&catalog))
        .await
        .unwrap();
    let change = json!({"id":opened["session"]["id"],
        "model":{"provider":"example","model":"second-model"}});
    *fixture.withheld.lock().unwrap() = Some("read");
    let kept = service.set_model(change, &fixture).await.unwrap_err();
    // This session runs already, so nothing is said about a start.
    assert_eq!(kept.code, "host_unavailable");
    assert!(
        kept.message.contains("keeps the one it has"),
        "{}",
        kept.message
    );
    assert_eq!(
        kept.detail,
        Some(json!({"capability":"code.read/v1", "part":"code.read/v1", "program":{"id":"broca"}}))
    );
    assert!(fixture.changes.lock().unwrap().is_empty());
}

#[tokio::test]
async fn a_runner_that_cannot_compact_hosts_no_session() {
    let (handler, root) = initialized_handler_at();
    let state = handler.state().unwrap();
    let catalog = install_session_catalog(&state, &root).await;
    let fixture = Fixture {
        runner_cannot_compact: true,
        ..Default::default()
    };
    let refused = service(&state)
        .open(open(SESSION_CHAT), &fixture, Some(&catalog))
        .await
        .unwrap_err();
    assert_eq!(refused.code, "host_unavailable");
    assert!(fixture.sent.lock().unwrap().is_empty());
}
