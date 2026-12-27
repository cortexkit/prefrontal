use super::*;
use prefrontal_core_store::quick_sessions::StoredSession;

const FOLDER: &str = prefrontal_test_support::test_absolute_path!("/Projects/Example");

pub(crate) fn reserve(fixture: &Fixture, id: &str, runner: &str, harness: &str) {
    let row = StoredSession {
        id: id.into(),
        project_id: Some("proj_example".into()),
        folder: FOLDER.into(),
        own_folder: false,
        persona: "@cortexkit/persona-session-code".into(),
        persona_version: "1.0.0".into(),
        persona_incarnation: "41".repeat(16),
        persona_revision_json: "{}".into(),
        persona_templates_json: "{}".into(),
        title: None,
        model_provider: "provider".into(),
        model_id: "model".into(),
        model_variant: None,
        model_service_tier: None,
        runner: runner.into(),
        harness: harness.into(),
        session: format!("quick-session-{id}"),
        scope: format!("scope-{id}"),
        scope_epoch: 1,
        restore_folder: None,
        created_at_ms: 1,
        open_request_key: id.into(),
        context_provider: None,
        last_activity_at_ms: None,
        last_turn_failed: None,
    };
    assert!(fixture.store().reserve_quick_session(&row, id).unwrap());
}

/// A runner reads the plan's providers and runs tool calls under the chat's
/// scope, and starts no chat without a folder. Without either, every quick
/// chat is refused, whatever runs it.
#[tokio::test]
async fn a_quick_chat_is_published_with_its_folder_and_its_runner() {
    let fixture = Fixture::new("quick-chat-scope");
    reserve(&fixture, "one", "broca", "broca");
    reserve(&fixture, "two", "thalamus-harness", "claude-code");
    let port = Arc::new(FakePort::default());
    let mut owner = ScopeOwner::new(fixture.store().clone(), port.clone(), CORE);
    owner.scope_workdir_supported = true;
    owner.coordinator = fixture.coordinator.clone();
    assert!(matches!(
        owner.sync_once(1_000).await,
        SyncOutcome::Sent { .. }
    ));
    let published = &port.calls()[0].1;
    for (scope, runner) in [("scope-one", "broca"), ("scope-two", "thalamus-harness")] {
        let record = published
            .iter()
            .find(|record| record.scope_ref == scope)
            .unwrap();
        assert_eq!(record.workdir.as_deref(), Some(FOLDER));
        assert_eq!(record.project_id.as_deref(), Some("proj_example"));
        assert!(record.attributes.agent_id.is_none());
        let carrier = |module: &str| {
            record
                .carriers
                .iter()
                .find(|carrier| carrier.principal == reserved(module))
                .unwrap_or_else(|| panic!("{module} isn't a carrier of {scope}"))
        };
        assert_eq!(carrier(runner).targets, None, "it asks every tool provider");
        // A finished background command goes back to the chat.
        assert!(carrier("aft")
            .targets
            .as_ref()
            .unwrap()
            .iter()
            .any(|target| target == runner));
    }
}
