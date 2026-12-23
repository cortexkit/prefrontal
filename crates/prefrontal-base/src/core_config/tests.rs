use serde_json::{json, Value};
use subc_config::{Layer, LayerValue, RefusalCode, ValidationContext};
use subc_protocol::config::ConfigReviewRequest;

use super::{applied::fixtures::view, convert::convert_user_file, schema::managed_schema, *};

#[test]
fn session_retention_settings_default_and_validate_each_workflow() {
    let defaults = parse_config_value(&json!({})).unwrap();
    for workflow in ["masons", "athena", "sidekicks"] {
        let path = format!("/session_retention/{workflow}");
        assert_eq!(defaults.pointer(&path), Some(&json!(30)));
        for days in [0, 3650] {
            let config = json!({"session_retention":{workflow:days}});
            let parsed = parse_config_value(&config).unwrap();
            assert_eq!(parsed.pointer(&path), Some(&json!(days)));
        }
        for invalid in [json!(-1), json!(3651), json!(1.5)] {
            let config = json!({"session_retention":{workflow:invalid}});
            let issues = parse_config_value(&config).unwrap_err();
            assert_eq!(issues[0].path, path);
            let effective_issue = schema::validate_effective(&config).unwrap_err();
            assert_eq!(effective_issue.path, path);
            assert_eq!(issues[0].message, effective_issue.message);
        }
    }
}

#[test]
fn managed_config_schema_has_desktop_titles() {
    fn visit(node: &Value, path: &str, missing: &mut Vec<String>) {
        if !node
            .get("title")
            .and_then(Value::as_str)
            .is_some_and(|title| !title.trim().is_empty())
        {
            missing.push(if path.is_empty() {
                "/".into()
            } else {
                path.into()
            });
        }
        for keyword in ["properties", "patternProperties"] {
            if let Some(children) = node.get(keyword).and_then(Value::as_object) {
                for (name, child) in children {
                    visit(child, &format!("{path}/{keyword}/{name}"), missing);
                }
            }
        }
        for keyword in ["items", "additionalProperties"] {
            if let Some(child) = node.get(keyword).filter(|child| child.is_object()) {
                visit(child, &format!("{path}/{keyword}"), missing);
            }
        }
        for keyword in ["oneOf", "anyOf"] {
            if let Some(branches) = node.get(keyword).and_then(Value::as_array) {
                for (index, branch) in branches.iter().enumerate() {
                    visit(branch, &format!("{path}/{keyword}/{index}"), missing);
                }
            }
        }
    }

    let schema = schema::core_config_schema();
    let mut missing = Vec::new();
    visit(schema, "", &mut missing);
    assert!(
        missing.is_empty(),
        "schema nodes without titles:\n{}",
        missing.join("\n")
    );
    assert_eq!(schema["title"], json!("Agent coordination"));
}

#[test]
fn managed_config_schema_setting_levels_inherit_without_simpler_children() {
    // The desktop Settings screen reads `x-ck-level` to decide which settings
    // appear under Simple, Advanced and Expert. A setting inherits the nearest
    // tagged group above it, so a child may repeat its group's level or be more
    // technical, never simpler. A tagged union or an array counts as one
    // setting: the level sits on the setting itself, never on its branches,
    // items or map values.
    fn rank(level: &str) -> Option<u8> {
        match level {
            "simple" => Some(0),
            "advanced" => Some(1),
            "expert" => Some(2),
            _ => None,
        }
    }
    assert_eq!(rank("simple"), Some(0));
    assert_eq!(rank("bogus"), None);
    fn visit(
        node: &Value,
        path: &str,
        inherited: Option<u8>,
        setting: bool,
        errors: &mut Vec<String>,
    ) {
        let mut level = inherited;
        if let Some(seen) = node.get("x-ck-level") {
            match seen.as_str().and_then(rank) {
                Some(declared) => {
                    if !setting {
                        errors.push(format!("{path}: level belongs on the whole setting"));
                        return;
                    }
                    if inherited.is_some_and(|parent| declared < parent) {
                        errors.push(format!("{path}: simpler than its nearest tagged group"));
                        return;
                    }
                    level = Some(declared);
                }
                None => {
                    errors.push(format!("{path}: unknown level"));
                    return;
                }
            }
        }
        let named = (setting || path.is_empty())
            && node.get("type").and_then(Value::as_str) == Some("object")
            && node.get("oneOf").is_none();
        let is_credential = node.get("x-ck-kind").and_then(Value::as_str) == Some("credential_ref");
        let named = named && !is_credential;
        for keyword in ["properties", "patternProperties", "dependentSchemas"] {
            if let Some(children) = node.get(keyword).and_then(Value::as_object) {
                for (name, child) in children {
                    let child_setting = keyword == "properties" && named;
                    let child_path = if child_setting {
                        format!("{path}/{name}")
                    } else {
                        format!("{path}/{keyword}/{name}")
                    };
                    visit(child, &child_path, level, child_setting, errors);
                }
            }
        }
        for keyword in ["oneOf", "anyOf", "allOf", "prefixItems"] {
            if let Some(children) = node.get(keyword).and_then(Value::as_array) {
                for (index, child) in children.iter().enumerate() {
                    visit(
                        child,
                        &format!("{path}/{keyword}/{index}"),
                        level,
                        false,
                        errors,
                    );
                }
            }
        }
        for keyword in [
            "items",
            "additionalProperties",
            "unevaluatedItems",
            "unevaluatedProperties",
            "contains",
            "propertyNames",
            "not",
            "if",
            "then",
            "else",
            "contentSchema",
        ] {
            if let Some(child) = node.get(keyword) {
                visit(child, &format!("{path}/{keyword}"), level, false, errors);
            }
        }
    }
    let schema = schema::core_config_schema();
    let mut errors = Vec::new();
    visit(schema, "", None, false, &mut errors);
    assert!(
        errors.is_empty(),
        "setting levels break the inheritance rule:\n{}",
        errors.join("\n")
    );
    // Spot-check one setting per level so a dropped tag fails on its own path,
    // not only through the walk above.
    for (pointer, level) in [
        ("/properties/$schema/x-ck-level", "expert"),
        ("/properties/autonomy/x-ck-level", "simple"),
        ("/properties/autonomy/properties/level/x-ck-level", "simple"),
        (
            "/properties/notices/properties/quiet_hours/x-ck-level",
            "simple",
        ),
        ("/properties/athena/x-ck-level", "advanced"),
        (
            "/properties/athena/properties/rigor/properties/user_ceiling/x-ck-level",
            "advanced",
        ),
        (
            "/properties/worktrees/properties/prepare/x-ck-level",
            "expert",
        ),
        ("/properties/workers/x-ck-level", "simple"),
        (
            "/properties/workers/properties/max_running/x-ck-level",
            "simple",
        ),
        (
            "/properties/workers/properties/stall/x-ck-level",
            "advanced",
        ),
        ("/properties/worktrees/properties/pool/x-ck-level", "expert"),
    ] {
        assert_eq!(schema.pointer(pointer), Some(&json!(level)), "{pointer}");
    }
}

#[test]
fn managed_config_declaration_is_closed_and_accepts_editor_metadata() {
    let config = parse_config_value(&json!({"$schema":"https://example.com/prefrontal.schema.json", "worktrees":{"prepare":["cargo check"]}})).unwrap();
    assert!(config.get("$schema").is_some());
    assert!(parse_config_value(&json!({"notices":{"mystery":true}})).is_err());
    assert!(parse_config_value(&json!({"unexpected":true})).is_err());
    assert!(parse_config_value(&json!({"worktrees":{"prepare":[" \t"]}})).is_err());
    assert!(parse_config_value(&json!({"workers":{"stall":{"tool_call_minutes":10081}}})).is_err());
}

#[test]
fn managed_config_project_cannot_reverse_user_bounds() {
    let context = ValidationContext::new(prefrontal_core::MODULE_ID, Some("p".into()));
    let user = json!({"remote_exec":{"enabled":false}});
    for (path, project) in [(
        "/remote_exec/enabled",
        json!({"remote_exec":{"enabled":true}}),
    )] {
        let error = managed_schema()
            .review_tuple(
                &[
                    LayerValue::new(Layer::User, user.clone()),
                    LayerValue::new(Layer::Project, project),
                ],
                &context,
            )
            .unwrap_err();
        assert_eq!(error.code, RefusalCode::BoundViolated);
        assert_eq!(error.path, path);
    }
    let allowed = view(
        Some(json!({"remote_exec":{"enabled":true}})),
        Some((
            "p",
            json!({"remote_exec":{"enabled":false,"default_demand":"linux"}}),
        )),
    );
    assert_eq!(
        allowed.effective["remote_exec"],
        json!({"enabled":false,"default_demand":"linux"})
    );
}

#[test]
fn managed_config_project_enabled_without_user_consent_has_no_consent() {
    let project = view(
        Some(json!({})),
        Some(("p", json!({"remote_exec":{"enabled":true}}))),
    );
    assert_eq!(project.effective["remote_exec"]["enabled"], true);
    assert!(!review::user_remote_consent(&project));
    let user = view(Some(json!({"remote_exec":{"enabled":true}})), None);
    assert!(review::user_remote_consent(&user));
}

#[test]
fn managed_config_remote_tools_default_off_and_only_user_can_enable() {
    let setting = |enabled| json!({"remote_tools":{"enabled":enabled}});
    assert!(
        !parse_config_value(&json!({})).unwrap()["remote_tools"]["enabled"]
            .as_bool()
            .unwrap_or(false)
    );
    assert_eq!(
        parse_config_value(&setting(true)).unwrap()["remote_tools"]["enabled"],
        true
    );
    let user = LayerValue::new(Layer::User, setting(true));
    let project_off = LayerValue::new(Layer::Project, setting(false));
    let project_on = LayerValue::new(Layer::Project, setting(true));
    assert_eq!(
        schema::review_layers(&[user.clone(), project_off], Some("p"))
            .unwrap()
            .effective["remote_tools"]["enabled"],
        false
    );
    for layers in [vec![project_on.clone()], vec![user, project_on]] {
        assert_eq!(
            schema::review_layers(&layers, Some("p")).unwrap_err().path,
            "/remote_tools/enabled"
        );
    }
    assert!(
        schema::review_layers(&[LayerValue::new(Layer::Workspace, setting(true))], None).is_err()
    );
    assert!(parse_config_value(&json!({"remote_tools":{"enabled":"yes"}})).is_err());
}

#[test]
fn managed_config_knowhow_rejects_provider_fields_outside_user_layer() {
    let context = ValidationContext::new(prefrontal_core::MODULE_ID, Some("p".into()));
    for (field, value) in [
        ("provider", json!("off")),
        ("endpoint", json!("https://example.invalid/embeddings")),
        ("model", json!("embed")),
        ("api_key", json!({"vault_ref": "apikey:ranker"})),
        ("max_input_tokens", json!(4096)),
    ] {
        let error = managed_schema()
            .review_tuple(
                &[LayerValue::new(
                    Layer::Project,
                    json!({"knowhow": {(field): value}}),
                )],
                &context,
            )
            .unwrap_err();
        assert_eq!(error.code, RefusalCode::LayerForbidden);
        assert_eq!(error.path, format!("/knowhow/{field}"));
    }
    assert!(parse_config_value(&json!({"knowhow": {"semantic_ranking": false}})).is_err());

    let ranked = view(
        None,
        Some(("p", json!({"knowhow": {"semantic_ranking": false}}))),
    );
    assert_eq!(ranked.effective["knowhow"]["semantic_ranking"], false);
    assert_eq!(ranked.effective["knowhow"]["provider"], "synapse");
    assert_eq!(
        schema::core_config_schema()
            .pointer("/properties/knowhow/properties/semantic_ranking/x-ck-bound"),
        Some(&json!("lower_only"))
    );
}

#[test]
fn managed_config_knowhow_openai_requires_token_limit_and_vault_reference() {
    let missing =
        parse_config_value(&json!({"knowhow": {"provider": "openai-compatible"}})).unwrap_err();
    for field in ["endpoint", "model", "api_key", "max_input_tokens"] {
        assert!(missing[0].message.contains(field));
    }
    let mut input = json!({"knowhow": {
        "provider": "openai-compatible",
        "endpoint": "https://example.invalid/embeddings",
        "model": "embed",
        "api_key": {"vault_ref": "apikey:ranker"}
    }});
    assert!(parse_config_value(&input).is_err());
    input["knowhow"]["max_input_tokens"] = json!(0);
    assert!(parse_config_value(&input).is_err());
    input["knowhow"]["max_input_tokens"] = json!(4096);
    let effective = parse_config_value(&input).unwrap();
    assert_eq!(effective["knowhow"]["max_input_tokens"], 4096);
    assert_eq!(
        managed_schema().credential_refs(&effective),
        ["apikey:ranker"]
    );
    assert!(parse_config_value(&json!({})).unwrap()["knowhow"]
        .get("max_input_tokens")
        .is_none());
}

#[test]
fn managed_config_knowhow_rejects_removed_rerank_settings() {
    let input = json!({"knowhow": {
        "provider": "openai-compatible",
        "endpoint": "https://embed.example.invalid/embeddings",
        "model": "embed",
        "api_key": {"vault_ref": "apikey:ranker"},
        "max_input_tokens": 4096
    }});
    assert!(parse_config_value(&input).is_ok());
    for (field, value) in [
        (
            "rerank_endpoint",
            json!("https://rank.example.invalid/rerank"),
        ),
        ("rerank_model", json!("rank")),
    ] {
        let mut stale = input.clone();
        stale["knowhow"][field] = value;
        assert_eq!(
            parse_config_value(&stale).unwrap_err()[0].path,
            format!("/knowhow/{field}")
        );
    }
}

#[test]
fn managed_config_knowhow_refuses_non_api_key_references_without_echoing_values() {
    for key in [
        json!(null),
        json!("inline-secret-test-sentinel"),
        json!("{vault:apikey:ranker}"),
        json!({"vault_ref": "oauth:ranker"}),
        json!({"vault_ref": "apikey:"}),
        json!({"vault_ref": "apikey:ranker", "extra": true}),
    ] {
        let input = json!({"knowhow": {"api_key": key}});
        for issue in [
            schema::validate_effective(&input).unwrap_err(),
            parse_config_value(&input).unwrap_err().remove(0),
        ] {
            assert_eq!(issue.path, "/knowhow/api_key");
            assert!(issue.message.contains(r#"{"vault_ref": "apikey:<name>"}"#));
            assert!(!issue.message.contains("inline-secret-test-sentinel"));
        }
    }
}

#[test]
fn managed_config_conversion_preserves_comments_and_original_bytes() {
    let scratch = prefrontal_test_support::ScratchDir::new("managed-settings-conversion");
    let path = scratch.path().join("prefrontal.jsonc");
    let data = scratch.path().join("data");
    let old = r#"{
  // User choices.
  "disabled_tools": ["board", /* explicit duplicate */ "board", // retained
    "meeting"],
  "agents": { /* legacy comment */ "mason": {} },
  "background_task": {
    "maxDepth": 4, "provider_concurrency": {"anthropic": 2},
    "silentStallStaleAfterMs": 120000
  },
  "workers": { "max_running": 2, "silent_stall_probe_interval_ms": 40000 },
  "worktrees": { "hydrate": { "strategy": "copy-on-write" } },
  "retention": { "wake_fire_days": null },
  "board": { "enabled": true },
}"#;
    std::fs::write(&path, old).unwrap();
    assert_eq!(
        convert_user_file(&path, &data).unwrap(),
        [
            "/agents",
            "/background_task",
            "/disabled_tools",
            "/board",
            "/retention",
            "/workers/silent_stall_probe_interval_ms",
            "/worktrees/hydrate/strategy",
        ]
    );
    let converted = std::fs::read_to_string(&path).unwrap();
    for comment in [
        "// User choices.",
        "/* explicit duplicate */",
        "// retained",
        "/* legacy comment */",
    ] {
        assert_eq!(converted.matches(comment).count(), 1, "{converted}");
    }
    let value = crate::jsonc::parse_jsonc_value(&converted).unwrap();
    assert_eq!(
        value,
        json!({
            "workers": { "max_running": 2, "max_depth": 4 },
            "worktrees": { "hydrate": {} },
        })
    );
    let entries: Vec<_> = std::fs::read_dir(&data)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    assert_eq!(entries.len(), 1);
    assert_eq!(std::fs::read_to_string(&entries[0]).unwrap(), old);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            entries[0].metadata().unwrap().permissions().mode() & 0o777,
            0o600
        );
    }
    assert!(convert_user_file(&path, &data).unwrap().is_empty());
    assert_eq!(std::fs::read_to_string(path).unwrap(), converted);
    assert_eq!(std::fs::read_dir(data).unwrap().count(), 1);
}

#[test]
fn managed_config_conversion_renames_moved_settings_to_their_new_units() {
    let old = r#"{
  "autonomy": { "preset": "checkpoint", "quiet_hours": { "start": "22:00", "end": "07:00" } },
  "worktrees": {
    "review_grace_ms": 43200000,
    "cleanup": { "inactive_timeout_ms": 5400000 },
    "pool": { "enabled": true },
    "hydrate": { "enabled": false, "copy": ["node_modules"], "exclude": ["dist"] }
  },
  "attachments": { "max_bytes": 20971520 },
  "artifacts": { "max_bytes": 1572864 }
}"#;
    let (text, changes) = convert::converted(old).unwrap().unwrap();
    assert_eq!(
        changes,
        [
            "/autonomy/quiet_hours -> /notices/quiet_hours",
            "/worktrees/review_grace_ms -> /worktrees/review_grace_hours",
            "/worktrees/cleanup/inactive_timeout_ms -> /worktrees/cleanup/inactive_minutes",
            "/attachments/max_bytes -> /attachments/max_mb",
            "/artifacts/max_bytes -> /artifacts/max_mb",
            "/autonomy/preset -> /autonomy/level",
            "/worktrees/pool/enabled -> /worktrees/pool/size",
            "/worktrees/hydrate/copy",
            "/worktrees/hydrate/exclude",
        ]
    );
    let value = crate::jsonc::parse_jsonc_value(&text).unwrap();
    assert_eq!(
        value,
        json!({
            "autonomy": { "level": 0.4 },
            "notices": { "quiet_hours": { "start": "22:00", "end": "07:00" } },
            "worktrees": {
                "review_grace_hours": 12,
                "cleanup": { "inactive_minutes": 90 },
                "pool": { "size": 2 },
                "hydrate": { "enabled": false }
            },
            "attachments": { "max_mb": 20 },
            "artifacts": { "max_mb": 1.5 }
        })
    );
    // The converted file is a current settings file: it passes the check the
    // daemon makes, so nothing is reported as an unknown setting.
    assert!(parse_config_text(&text).is_ok());
    assert!(convert::converted(&text).unwrap().is_none());
}

#[test]
fn managed_config_conversion_folds_a_switched_off_pool_into_size_zero() {
    for pool in [
        json!({"enabled": false, "size": 4}),
        json!({"enabled": false}),
    ] {
        let old = json!({"worktrees": {"pool": pool}}).to_string();
        let (text, changes) = convert::converted(&old).unwrap().unwrap();
        assert_eq!(changes, ["/worktrees/pool/enabled -> /worktrees/pool/size"]);
        let value = crate::jsonc::parse_jsonc_value(&text).unwrap();
        assert_eq!(value, json!({"worktrees": {"pool": {}}}), "{old}");
    }
    let (text, _) = convert::converted(r#"{"worktrees":{"pool":{"enabled":true,"size":5}}}"#)
        .unwrap()
        .unwrap();
    assert_eq!(
        crate::jsonc::parse_jsonc_value(&text).unwrap(),
        json!({"worktrees": {"pool": {"size": 5}}})
    );
}

#[test]
fn managed_config_conversion_keeps_a_new_value_over_its_old_key() {
    let (text, changes) =
        convert::converted(r#"{"worktrees":{"review_grace_ms":60000,"review_grace_hours":3}}"#)
            .unwrap()
            .unwrap();
    assert_eq!(
        changes,
        ["/worktrees/review_grace_ms -> /worktrees/review_grace_hours"]
    );
    assert_eq!(
        crate::jsonc::parse_jsonc_value(&text).unwrap(),
        json!({"worktrees": {"review_grace_hours": 3}})
    );
}

#[test]
fn managed_config_conversion_converts_workspace_and_project_files_too() {
    let scratch = prefrontal_test_support::ScratchDir::new("layer-settings-conversion");
    let path = scratch.path().join(".cortexkit/prefrontal.jsonc");
    let data = scratch.path().join("data");
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    // A project-only setting stays; the user-file check would refuse it.
    let old = r#"{"release_branches":["stable"],"tools":{"meetings":true},"autonomy":{"quiet_hours":{"start":"12:00","end":"13:00"}}}"#;
    std::fs::write(&path, old).unwrap();
    assert_eq!(
        convert::convert_layer_file(&path, &data).unwrap(),
        ["/autonomy/quiet_hours -> /notices/quiet_hours", "/tools"]
    );
    let value = crate::jsonc::parse_jsonc_value(&std::fs::read_to_string(&path).unwrap()).unwrap();
    assert_eq!(
        value,
        json!({
            "release_branches": ["stable"],
            "autonomy": {},
            "notices": {"quiet_hours": {"start": "12:00", "end": "13:00"}}
        })
    );
    let context = ValidationContext::new(prefrontal_core::MODULE_ID, Some("p".into()));
    assert!(managed_schema()
        .review_tuple(
            &[
                LayerValue::new(Layer::User, json!({})),
                LayerValue::new(Layer::Project, value),
            ],
            &context,
        )
        .is_ok());
    assert!(convert::convert_layer_file(&path, &data)
        .unwrap()
        .is_empty());
}

#[test]
fn managed_config_conversion_removes_only_lower_layer_remote_build_requests() {
    let context = ValidationContext::new(prefrontal_core::MODULE_ID, Some("p".into()));
    for (layer, remote) in [
        (
            Layer::Workspace,
            r#""enabled" /* request */: true /* beside request */,
    "default_demand": "linux", // server choice"#,
        ),
        (
            Layer::Project,
            r#""default_demand": "linux", // server choice
    "enabled" /* request */: true /* beside request */,"#,
        ),
    ] {
        let scratch = prefrontal_test_support::ScratchDir::new("layer-remote-build-conversion");
        let path = scratch.path().join("prefrontal.jsonc");
        let data = scratch.path().join("data");
        let original = format!(
            r#"{{
  "remote_exec": {{
    {remote}
  }},
  "workers": {{"stall": {{"tool_call_minutes": 45}}}}, // unrelated setting
}}"#
        );
        std::fs::write(&path, &original).unwrap();
        assert_eq!(
            convert::convert_layer_file(&path, &data).unwrap(),
            ["/remote_exec/enabled"]
        );
        let text = std::fs::read_to_string(&path).unwrap();
        for comment in [
            "/* request */",
            "/* beside request */",
            "// server choice",
            "// unrelated setting",
        ] {
            assert_eq!(text.matches(comment).count(), 1, "{text}");
        }
        let value = crate::jsonc::parse_jsonc_value(&text).unwrap();
        assert_eq!(
            value,
            json!({"remote_exec":{"default_demand":"linux"},"workers":{"stall":{"tool_call_minutes":45}}})
        );
        for enabled in [false, true] {
            let tuple = managed_schema()
                .review_tuple(
                    &[
                        LayerValue::new(Layer::User, json!({"remote_exec":{"enabled":enabled}})),
                        LayerValue::new(layer, value.clone()),
                    ],
                    &context,
                )
                .unwrap();
            assert_eq!(tuple.effective["remote_exec"]["enabled"], enabled);
            assert_eq!(tuple.sources["/remote_exec/enabled"], Layer::User);
        }
        assert!(convert::convert_layer_file(&path, &data)
            .unwrap()
            .is_empty());
        assert_eq!(std::fs::read_to_string(path).unwrap(), text);
        let backups: Vec<_> = std::fs::read_dir(data).unwrap().collect();
        assert_eq!(backups.len(), 1);
        let backup = backups.into_iter().next().unwrap().unwrap().path();
        assert_eq!(std::fs::read_to_string(backup).unwrap(), original);
    }
}

#[test]
fn managed_config_conversion_keeps_user_remote_build_choices_and_lower_layer_non_requests() {
    let scratch = prefrontal_test_support::ScratchDir::new("layer-remote-build-unchanged");
    let path = scratch.path().join("prefrontal.jsonc");
    let data = scratch.path().join("data");
    for value in ["true", "false"] {
        let text = format!(r#"{{"remote_exec":{{"enabled":{value}}}}}"#);
        std::fs::write(&path, &text).unwrap();
        assert!(convert_user_file(&path, &data).unwrap().is_empty());
        assert_eq!(std::fs::read_to_string(&path).unwrap(), text);
    }
    for value in ["false", "null", r#""true""#, "1", "{}", "[]"] {
        let text = format!(r#"{{"remote_exec":{{"enabled":{value},"default_demand":"linux"}}}}"#);
        std::fs::write(&path, &text).unwrap();
        assert!(convert::convert_layer_file(&path, &data)
            .unwrap()
            .is_empty());
        assert_eq!(std::fs::read_to_string(&path).unwrap(), text);
    }
    let ambiguous = r#"{"remote_exec":{"enabled":false,"enabled":true}}"#;
    std::fs::write(&path, ambiguous).unwrap();
    let error = convert::convert_layer_file(&path, &data).unwrap_err();
    assert!(error.contains("duplicate object key"), "{error}");
    assert_eq!(std::fs::read_to_string(path).unwrap(), ambiguous);
    assert!(!data.exists());
}

#[test]
fn managed_config_schema_has_none_of_the_removed_settings() {
    let schema = schema::core_config_schema();
    for removed in [
        "/properties/disabled_tools",
        "/properties/disabled_agents",
        "/properties/initiation",
        "/properties/board",
        "/properties/tools",
        "/properties/websearch",
        "/properties/experimental",
        "/properties/retention",
        "/properties/recovery",
        "/properties/sidekick",
        "/properties/autonomy/properties/k",
        "/properties/autonomy/properties/fyi_threshold",
        "/properties/autonomy/properties/block_threshold",
        "/properties/autonomy/properties/wait_max_ms",
        "/properties/autonomy/properties/danger_zone_floor",
        "/properties/autonomy/properties/quiet_hours",
        "/properties/workers/properties/silent_stall_stale_after_ms",
        "/properties/workers/properties/silent_stall_probe_interval_ms",
        "/properties/workers/properties/silent_stall_consecutive_probes",
        "/properties/workers/properties/silent_stall_resume_check_ms",
        "/properties/workers/properties/silent_stall_terminalize_after_ms",
        "/properties/workers/properties/unbound_launch_timeout_ms",
        "/properties/workers/properties/no_edits_since_launch_after_ms",
        "/properties/worktrees/properties/enabled",
        "/properties/worktrees/properties/review_grace_ms",
        "/properties/worktrees/properties/pool/properties/enabled",
        "/properties/worktrees/properties/pool/properties/slot_max_age_ms",
        "/properties/worktrees/properties/pool/properties/load_threshold_1m",
        "/properties/worktrees/properties/hydrate/properties/strategy",
        "/properties/worktrees/properties/hydrate/properties/copy",
        "/properties/worktrees/properties/hydrate/properties/exclude",
        "/properties/worktrees/properties/cleanup/properties/inactive_timeout_ms",
        "/properties/worktrees/properties/cleanup/properties/build_output/properties/max_checkouts_per_pass",
        "/properties/worktrees/properties/cleanup/properties/build_output/properties/pass_budget_ms",
        "/properties/attachments/properties/max_bytes",
        "/properties/artifacts/properties/max_bytes",
    ] {
        assert!(schema.pointer(removed).is_none(), "{removed}");
    }
    // `$schema` stays accepted in a file but is kept off the settings page.
    assert_eq!(
        schema.pointer("/properties/$schema/x-ck-hidden"),
        Some(&json!(true))
    );
    let mut visible = 0;
    let mut hidden = Vec::new();
    fn count(node: &Value, path: &str, visible: &mut usize, hidden: &mut Vec<String>) {
        match node.get("properties").and_then(Value::as_object) {
            Some(children) if node.get("x-ck-kind").is_none() => {
                for (name, child) in children {
                    count(child, &format!("{path}/{name}"), visible, hidden);
                }
            }
            _ if node["x-ck-hidden"] == true => hidden.push(path.into()),
            _ => *visible += 1,
        }
    }
    count(schema, "", &mut visible, &mut hidden);
    hidden.sort();
    assert_eq!(
        hidden,
        [
            "/$schema",
            "/phone_push/sender_keys",
            "/workers/build_jobs",
            "/workers/test_threads"
        ]
    );
    assert_eq!(visible, 39);
    for name in ["build_jobs", "test_threads"] {
        let setting = &schema["properties"]["workers"]["properties"][name];
        assert_eq!(setting["x-ck-layers"], json!(["user"]));
        assert!(setting.get("default").is_none());
    }
}

#[test]
fn autonomy_conversion_preserves_blocking_choices_and_continuous_values() {
    for (preset, expected) in [
        ("close_watch", 0.0),
        ("plan_gate", 0.0),
        ("checkpoint", 0.4),
        ("hands_off", 0.9),
    ] {
        let old = json!({"autonomy":{"preset":preset}}).to_string();
        let (out, _) = convert::converted(&old).unwrap().unwrap();
        let converted = crate::jsonc::parse_jsonc_value(&out).unwrap();
        assert_eq!(converted["autonomy"]["level"].as_f64(), Some(expected));
        assert!(converted["autonomy"].get("preset").is_none());
        assert!(convert::converted(&out).unwrap().is_none());
    }
    for invalid in [json!(-0.1), json!(1.01), json!("0.372"), json!(true)] {
        assert!(parse_config_value(&json!({"autonomy":{"level":invalid}})).is_err());
    }
    for invalid in [
        json!({"preset":"unknown"}),
        json!({"preset":"plan_gate","level":1}),
    ] {
        assert!(convert::converted_text(&json!({"autonomy":invalid}).to_string()).is_err());
    }
    let chosen = view(Some(json!({"autonomy":{"level":0.372}})), None);
    assert_eq!(chosen.effective["autonomy"]["level"], json!(0.372));
}

#[test]
fn settings_show_runtime_defaults_without_a_parent_override() {
    let empty = view(None, None);
    let current = view(
        Some(json!({
            "workers": {"build_jobs":4, "compaction":true},
            "worktrees": {"prepare":[], "pool":{"size":3}},
            "remote_exec": {"enabled":true}, "athena":{}
        })),
        None,
    );
    // Only the user can grant remote builds. A schema default of false would
    // make existing project requests for true invalid instead of inactive.
    assert!(!review::user_remote_consent(&empty));
    assert_eq!(current.effective["remote_exec"]["enabled"], true);
    for effective in [&empty.effective, &current.effective] {
        for (path, expected) in [
            ("/autonomy/level", json!(0)),
            ("/notices/decision_wait_minutes", json!(180)),
            ("/plans/apply_at_next_view", json!(true)),
            ("/plans/apply_at_next_view_after_hours", json!(6)),
            ("/cache/keep_warm", json!("auto")),
            ("/athena/rigor/user_ceiling", json!("r2")),
            ("/knowhow/provider", json!("synapse")),
            ("/knowhow/semantic_ranking", json!(true)),
            ("/workers/compaction", json!(true)),
            ("/workers/max_depth", json!(3)),
            ("/workers/stall/tool_call_minutes", json!(30)),
            ("/workers/stall/no_progress_minutes", json!(120)),
            ("/workers/stall/renotify_minutes", json!(120)),
            ("/attachments/max_mb", json!(20)),
            ("/artifacts/max_mb", json!(1024)),
            ("/worktrees/review_grace_hours", json!(12)),
            ("/worktrees/cleanup/inactive_minutes", json!(60)),
            ("/worktrees/cleanup/build_output/enabled", json!(true)),
            ("/worktrees/hydrate/enabled", json!(true)),
            ("/remote_tools/enabled", json!(false)),
        ] {
            assert_eq!(effective.pointer(path), Some(&expected), "{path}");
        }
        for path in [
            "/cache/hours",
            "/notices/quiet_hours",
            "/workers/max_running",
            "/workers/test_threads",
        ] {
            assert!(effective.pointer(path).is_none(), "{path}");
        }
    }
    // An empty command list disables automatic setup. Never synthesize one.
    assert!(empty.effective.pointer("/worktrees/prepare").is_none());
    assert_eq!(current.effective["worktrees"]["prepare"], json!([]));
    assert_eq!(empty.effective["worktrees"]["pool"]["size"], 0);
    assert_eq!(current.effective["worktrees"]["pool"]["size"], 3);
    assert!(empty.effective.pointer("/workers/build_jobs").is_none());
    assert_eq!(current.effective["workers"]["build_jobs"], 4);
}

#[test]
fn managed_config_conversion_drops_retired_plugin_switches_once() {
    let scratch = prefrontal_test_support::ScratchDir::new("retired-plugin-settings");
    let path = scratch.path().join("prefrontal.jsonc");
    let data = scratch.path().join("data");
    for (key, value) in [
        ("disabled_hooks", json!(["hook"])),
        ("disabled_mcps", json!({"server": true})),
        ("harness", json!({"attach": {"attach_all": true}})),
    ] {
        let old = json!({(key): value, "plans": {"apply_at_next_view": false}});
        assert!(parse_config_value(&old).is_err());
        std::fs::write(&path, old.to_string()).unwrap();

        assert_eq!(
            convert_user_file(&path, &data).unwrap(),
            [format!("/{key}")]
        );
        let converted = std::fs::read_to_string(&path).unwrap();
        assert!(parse_config_text(&converted).is_ok());
        assert_eq!(
            crate::jsonc::parse_jsonc_value(&converted).unwrap(),
            json!({"plans": {"apply_at_next_view": false}})
        );
        assert!(convert_user_file(&path, &data).unwrap().is_empty());
    }
}

#[test]
fn managed_config_schema_refuses_retired_keys_in_workspace_and_project() {
    let context = ValidationContext::new(prefrontal_core::MODULE_ID, Some("p".into()));
    for layer in [Layer::Workspace, Layer::Project] {
        let refusal_for = |key: &str| {
            managed_schema()
                .review_tuple(
                    &[
                        LayerValue::new(Layer::User, json!({})),
                        LayerValue::new(layer, json!({(key): {}})),
                    ],
                    &context,
                )
                .unwrap_err()
        };
        let unknown_key = refusal_for("unknown_setting");
        for key in ["disabled_hooks", "disabled_mcps", "flows", "harness"] {
            let refusal = refusal_for(key);
            assert_eq!(refusal.code, unknown_key.code, "{key}");
            assert_eq!(refusal.path, format!("/{key}"));
        }
    }
}

#[test]
fn managed_config_conversion_leaves_new_or_unrecognized_files_alone() {
    let scratch = prefrontal_test_support::ScratchDir::new("managed-settings-conversion-noop");
    let path = scratch.path().join("prefrontal.jsonc");
    let data = scratch.path().join("data");
    for (text, succeeds) in [
        (
            "{ /* harmless */ \"plans\": { \"apply_at_next_view\": true } }",
            true,
        ),
        (r#"{"attachments":{"max_bytes":"big"}}"#, false),
    ] {
        std::fs::write(&path, text).unwrap();
        assert_eq!(convert_user_file(&path, &data).is_ok(), succeeds);
        assert_eq!(std::fs::read_to_string(&path).unwrap(), text);
        assert!(!data.exists());
    }
}

#[test]
fn managed_config_cli_keeps_legacy_remedies() {
    for (value, message) in [
        (
            json!({"workers":{"service_tier":"priority"}}),
            "consumers[\"prefrontal.mason\"].service_tier in this project's .cortexkit/striatum.jsonc",
        ),
        (
            json!({"tools":{"mode":"work"}}),
            "work tool surface is always enabled",
        ),
        (json!({"model_routing":{}}), "striatum.jsonc"),
        (json!({"model_families":{}}), "delete this block"),
        (json!({"athena":{"members":[]}}), "move it to panels in "),
    ] {
        let issues = parse_config_value(&value).unwrap_err();
        assert!(issues[0].message.contains(message), "{issues:?}");
    }
}

#[test]
fn managed_config_review_reports_live_apply_kind() {
    let configured = view(Some(json!({"plans":{"apply_at_next_view":false}})), None);
    let result = review::review(ConfigReviewRequest::new(0, configured.layers, None));
    assert!(result.refusals.is_empty());
    let field = result
        .fields
        .iter()
        .find(|field| field.path == "/plans/apply_at_next_view")
        .unwrap();
    assert_eq!(serde_json::to_value(field.apply).unwrap(), json!("live"));
}

#[test]
fn managed_config_missing_project_view_uses_user_view_with_remote_exec_off() {
    let scratch = prefrontal_test_support::ScratchDir::new("settings-project-view");
    let settings = AppliedSettings::new();
    settings.publish(view(
        Some(json!({"workers":{"compaction":true},"remote_exec":{"enabled":true}})),
        None,
    ));
    settings.bind_project(scratch.path(), "p");
    // No view for "p" yet (or the daemon refused its file): the user view
    // serves, with remote execution off since the project could only lower it.
    let fallback = settings.latest(Some(scratch.path())).unwrap();
    assert_eq!(fallback["workers"]["compaction"], true);
    assert_eq!(fallback["remote_exec"]["enabled"], false);
    settings.publish(view(
        None,
        Some(("p", json!({"workers":{"compaction":false}}))),
    ));
    assert_eq!(
        settings.latest(Some(scratch.path())).unwrap()["workers"]["compaction"],
        false
    );
    let user = settings.latest(None).unwrap();
    assert_eq!(user["workers"]["compaction"], true);
    assert_eq!(user["remote_exec"]["enabled"], true);
}

#[tokio::test]
async fn managed_config_unbound_root_with_a_project_file_uses_user_view_with_remote_exec_off() {
    use crate::projects_consumer::{DisabledProjectsConsumer, SharedProjectsConsumer};
    use std::sync::{Arc, OnceLock};
    use subc_client_rs::{test_support::ModuleHarness, HandlerOutcome, ModuleHandler, RequestCtx};

    struct Echo;
    #[async_trait::async_trait]
    impl ModuleHandler for Echo {
        async fn handle(&self, _: RequestCtx, body: Vec<u8>) -> HandlerOutcome {
            HandlerOutcome::Response(body)
        }
    }

    let scratch = prefrontal_test_support::ScratchDir::new("settings-unbound-root");
    let root = scratch.path();
    let path = project_config_path(root);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(&path, br#"{"workers":{"compaction":false}}"#).unwrap();
    let captured = Arc::new(OnceLock::new());
    let slot = captured.clone();
    let mut harness = ModuleHarness::start(
        move |handle| {
            assert!(slot.set(handle).is_ok());
            Echo
        },
        std::iter::empty(),
    )
    .await;
    let settings = AppliedSettings::new();
    settings.enable_projects(
        captured.get().unwrap().clone(),
        SharedProjectsConsumer::new(Arc::new(DisabledProjectsConsumer)),
    );
    settings.publish(view(
        Some(json!({"workers":{"compaction":true},"remote_exec":{"enabled":true}})),
        None,
    ));

    assert!(settings.project_id(root).is_none());
    assert_eq!(
        settings.latest(None).unwrap()["workers"]["compaction"],
        true
    );
    // Settings never refuse a folder: an unclaimed one runs on the user view.
    settings.ensure_root(root).await.unwrap();
    let fallback = settings.latest(Some(root)).unwrap();
    assert_eq!(fallback["workers"]["compaction"], true);
    assert_eq!(fallback["remote_exec"]["enabled"], false);

    settings.bind_project(root, "p");
    settings.publish(view(
        None,
        Some(("p", json!({"workers":{"compaction":false}}))),
    ));
    assert_eq!(
        settings.latest(Some(root)).unwrap()["workers"]["compaction"],
        false
    );
    harness.shutdown().await;
}

#[test]
fn quiet_hours_hold_notices_from_their_new_place_under_notices() {
    use crate::worker_liveness::worker_liveness_service_watch::{
        merged_quiet_hours_for_directory, quiet_hours_contains_now,
    };
    let scratch = prefrontal_test_support::ScratchDir::new("quiet-hours-notices");
    let root = scratch.path().join("project");
    applied::fixtures::publish_process_project(
        &root,
        json!({"notices": {"quiet_hours": {"start": "12:00", "end": "12:01"}}}),
    );
    let quiet = merged_quiet_hours_for_directory(&root.to_string_lossy())
        .unwrap()
        .expect("quiet hours under notices are read");
    assert_eq!(
        (quiet.start.as_str(), quiet.end.as_str()),
        ("12:00", "12:01")
    );
    let midday = chrono::Local::now()
        .date_naive()
        .and_hms_opt(12, 0, 0)
        .unwrap()
        .and_local_timezone(chrono::Local)
        .unwrap()
        .timestamp_millis();
    assert!(quiet_hours_contains_now(midday, Some(&quiet)).unwrap());
    assert!(!quiet_hours_contains_now(midday + 60_000, Some(&quiet)).unwrap());
    // The old place is no longer a setting.
    assert!(parse_config_value(
        &json!({"autonomy": {"quiet_hours": {"start": "00:00", "end": "23:59"}}})
    )
    .is_err());
}

#[test]
fn hydrate_switch_applies_per_project() {
    let scratch = prefrontal_test_support::ScratchDir::new("hydrate-per-project");
    let off = scratch.path().join("off");
    let unset = scratch.path().join("unset");
    applied::fixtures::publish_process_project(
        &off,
        json!({"worktrees": {"hydrate": {"enabled": false}}}),
    );
    applied::fixtures::publish_process_project(&unset, json!({}));
    let config = crate::worktree::WorktreesConfig::default();
    assert!(config.hydrate_enabled);
    assert!(!config.hydrate_enabled_for(&off.to_string_lossy()));
    assert!(config.hydrate_enabled_for(&unset.to_string_lossy()));
    let disabled = crate::worktree::WorktreesConfig {
        hydrate_enabled: false,
        ..config
    };
    // A folder with no project settings must keep the caller's choice,
    // even when the schema default would turn copying back on.
    assert!(!disabled.hydrate_enabled_for(&scratch.path().join("unbound").to_string_lossy()));
    let on = scratch.path().join("on");
    applied::fixtures::publish_process_project(
        &on,
        json!({"worktrees": {"hydrate": {"enabled": true}}}),
    );
    assert!(disabled.hydrate_enabled_for(&on.to_string_lossy()));
}

#[test]
fn pool_size_zero_means_no_pool() {
    use crate::worktree::WorktreesConfig;
    let pool = |value: Value| WorktreesConfig::from_json(Some(&value)).pool;
    let default = WorktreesConfig::from_json(None).pool;
    assert_eq!((default.enabled, default.size), (false, 0));
    let off = pool(json!({"pool": {"size": 0}}));
    assert_eq!((off.enabled, off.size), (false, 0));
    let on = pool(json!({"pool": {"size": 3}}));
    assert_eq!((on.enabled, on.size), (true, 3));
    // A row saved by an older version still means what it meant.
    let saved_on = pool(json!({"pool": {"enabled": true}}));
    assert_eq!((saved_on.enabled, saved_on.size), (true, 2));
    let saved_off = pool(json!({"pool": {"enabled": false, "size": 4}}));
    assert_eq!((saved_off.enabled, saved_off.size), (false, 0));
}

#[test]
fn renamed_worktree_settings_keep_their_millisecond_values() {
    use crate::worktree::WorktreesConfig;
    let new = WorktreesConfig::from_json(Some(&json!({
        "review_grace_hours": 12,
        "cleanup": {"inactive_minutes": 90}
    })));
    assert_eq!(new.review_grace_ms, 12 * 3_600_000);
    assert_eq!(new.inactive_timeout_ms, 90 * 60_000);
    // A row saved before the rename keeps working until settings arrive.
    let saved = WorktreesConfig::from_json(Some(&json!({
        "review_grace_ms": 43_200_000,
        "cleanup": {"inactive_timeout_ms": 5_400_000}
    })));
    assert_eq!(saved.review_grace_ms, new.review_grace_ms);
    assert_eq!(saved.inactive_timeout_ms, new.inactive_timeout_ms);
}
