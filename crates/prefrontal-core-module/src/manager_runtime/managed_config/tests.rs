use super::super::tests::{applied_config, runtime_with_core_config};
use super::*;

#[test]
fn managed_settings_deletion_matches_empty_file_live_and_at_startup() {
    for restart_before_delete in [false, true] {
        let scratch = prefrontal_test_support::ScratchDir::new("managed-settings-delete");
        let rt = runtime_with_core_config(scratch.path());
        applied_config(
            &rt,
            Some(json!({"worktrees":{"root":"custom-worktrees"},
                "attachments":{"max_mb":1},"artifacts":{"max_mb":2}})),
        );
        let rt = if restart_before_delete {
            // Older versions saved the missing-file view without clearing its effects.
            let old_view = crate::core_config::applied::fixtures::view(None, None);
            rt.store
                .save_module_config(
                    "last_user_settings",
                    &serde_json::to_string(&old_view).unwrap(),
                    now_ms(),
                )
                .unwrap();
            drop(rt);
            let rt = runtime_with_core_config(scratch.path());
            rt.rehydrate_non_registry_config();
            rt.start_on_last_user_settings(crate::core_config::applied::SettingsRefusal {
                code: "value_invalid".into(),
                reason: "fixture".into(),
                at_ms: 1,
            });
            rt
        } else {
            rt
        };
        let effects = |rt: &ManagerRuntime| {
            (
                crate::attachments::commands::load_max_bytes(rt.store.as_ref()).unwrap(),
                crate::artifacts_v2::load_max_bytes(rt.store.as_ref()).unwrap(),
                rt.core_ctx.worktrees.lock().unwrap().root.clone(),
            )
        };
        let before = effects(&rt);
        assert_eq!((before.0, before.1), (1_048_576, 2_097_152));
        assert!(before.2.unwrap().ends_with("custom-worktrees"));
        applied_config(&rt, None);
        let deleted = effects(&rt);
        drop(rt);
        let rt = runtime_with_core_config(scratch.path());
        rt.rehydrate_non_registry_config();
        applied_config(&rt, None);
        let restarted = effects(&rt);
        applied_config(&rt, Some(json!({})));
        assert_eq!(
            deleted,
            effects(&rt),
            "restart before deletion: {restart_before_delete}"
        );
        assert_eq!(restarted, effects(&rt));
    }
}
