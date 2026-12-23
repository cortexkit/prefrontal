use super::*;

#[tokio::test]
async fn head_reader_voice_handoff_grant_requires_active_say() {
    use prefrontal_core_store::agent_configuration::{ApplyAgentConfiguration, ConfigurationActor};
    use prefrontal_core_store::agent_identity_replica::{Placement, PlacementSnapshot};
    let f = voice_runner_fixture();
    f.backend
        .store
        .replace_agent_placement(&PlacementSnapshot {
            watermark: "1".into(),
            last_success_ms: 1,
            lag_ms: 0,
            projects: vec![Placement {
                rootless: false,
                project_id: "project-reader".into(),
                workspace_id: None,
                roots: vec![f.dir.path().to_string_lossy().into_owned()],
            }],
        })
        .unwrap();
    let before = f.binding();
    let active_revision = || {
        f.backend
            .store
            .active_persona_revision(&format!("agent:{HEAD}"))
            .unwrap()
    };
    let params = json!({"agent_id":HEAD,"purpose":"voice_front"});
    let mut vectors = std::collections::BTreeMap::new();
    for (revision, style) in [(0, "end_of_turn"), (1, "while_working")] {
        f.backend
            .store
            .apply_agent_configuration_with_options(
                ApplyAgentConfiguration {
                    agent_id: HEAD,
                    persona_id: "swe-head",
                    persona_incarnation: None,
                    expected_revision: revision,
                    updated_at_ms: 3,
                    updated_by: ConfigurationActor::Person,
                    request_key: style,
                    changes: &[],
                },
                &[("reply_style".into(), style.into())].into(),
                &|| Ok(()),
            )
            .unwrap();
        let result = f.voice(GRANT, 100).await;
        let error = result
            .as_ref()
            .expect_err("a voice grant must not activate a persona");
        assert_eq!(error.code, "voice_front_unavailable");
        assert_eq!(error.detail, Some(json!({"reason":"say_unavailable"})));
        assert!(active_revision().is_none());
        assert!(f.backend.store.head_reader_list(None).unwrap().is_empty());
        assert_eq!(f.binding().plan, before.plan);
        assert_eq!(f.refreshes(), 0);
        if style == "end_of_turn" {
            capture(
                &mut vectors,
                "grant-say-unavailable",
                GRANT,
                params.clone(),
                Some(AppRoute::Phone),
                result,
            );
        }
    }
    // A normal reader does not depend on the head using the message tool.
    f.grant(100).await;

    let name = "grant-say-unavailable.json";
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/voice-handoff-v1");
    let bytes = format!(
        "{}\n",
        serde_json::to_string_pretty(&vectors[name]).unwrap()
    );
    let path = root.join(name);
    if std::env::var_os("VOICE_HANDOFF_RECORD").is_some()
        && std::fs::read_to_string(&path).as_deref().ok() != Some(bytes.as_str())
    {
        std::fs::write(&path, &bytes).unwrap();
    }
    assert_eq!(std::fs::read_to_string(path).unwrap(), bytes);
}
