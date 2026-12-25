use std::{
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex},
};

use cortexkit_role_tool_provider::describe::RoleDescribe;
use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests};
use prefrontal_test_support::ScratchDir;

use crate::fetch_plan::{
    preflight::{ManifestCache, PreflightError},
    tool_definitions,
};
use crate::persona::tool_gate::CODEMODE_CAPABILITY;

use super::*;

const TAG: &str = "browser.use/v1";
const ID: &str = "tool-browser-use-v1";
const PROVIDER: &str = "fixture-provider";

async fn no_live_lookup() -> Option<LiveProgramTools> {
    panic!("the field list does not need the program catalog")
}

struct GuidePort {
    params: Value,
    guide: Arc<Mutex<Value>>,
}

struct BrowserGuidePort(Mutex<Option<Value>>);

impl PreflightPort for BrowserGuidePort {
    fn describe<'a>(
        &'a self,
        _: &'a str,
        _: &'a Path,
    ) -> Pin<Box<dyn Future<Output = Result<Value, PreflightError>> + Send + 'a>> {
        panic!("the applied plan identifies the guide provider")
    }

    fn catalog<'a>(
        &'a self,
        module: &'a str,
        _: &'a Path,
        request: Value,
    ) -> Pin<Box<dyn Future<Output = Result<Value, PreflightError>> + Send + 'a>> {
        Box::pin(async move {
            let tool =
                json!({"name":"browser_use","capabilities":[TAG],"input_schema":{"type":"object"}});
            assert_eq!(module, "cerebellum");
            assert_eq!(request, json!({"preset":"head","params":{}}));
            let guides = self
                .0
                .lock()
                .unwrap()
                .clone()
                .ok_or_else(|| PreflightError::Refused {
                    module: module.into(),
                    code: "fixture_unavailable".into(),
                    message: "Fixture catalog unavailable".into(),
                    temporary: None,
                })?;
            Ok(json!({"tools":[tool], "capability_guides":guides}))
        })
    }
}

impl PreflightPort for GuidePort {
    fn describe<'a>(
        &'a self,
        _: &'a str,
        _: &'a Path,
    ) -> Pin<Box<dyn Future<Output = Result<Value, PreflightError>> + Send + 'a>> {
        panic!("the plan already identifies the provider and preset")
    }

    fn catalog<'a>(
        &'a self,
        module: &'a str,
        _: &'a Path,
        request: Value,
    ) -> Pin<Box<dyn Future<Output = Result<Value, PreflightError>> + Send + 'a>> {
        Box::pin(async move {
            assert_eq!(module, PROVIDER);
            assert_eq!(request["preset"], "head");
            let mut answer = json!({"tools": [
                {"name":"browser_use","description":"Not the applied description","input_schema":{"type":"null"}},
                {"name":"look_up","description":"Not the applied description","input_schema":{"type":"null"}}
            ]});
            let named = request["params"].get("tools").and_then(Value::as_array);
            if named.is_some_and(|names| {
                names
                    .iter()
                    .any(|name| name != "browser_use" && name != "look_up")
            }) {
                return Err(PreflightError::Refused {
                    module: module.into(),
                    code: "invalid_request".into(),
                    message: "this request does not serve the named tool".into(),
                    temporary: None,
                });
            }
            let mut unnamed = self.params.clone();
            let names = unnamed.as_object_mut().unwrap().remove("tools");
            if names.is_some() && request["params"] == unnamed {
                // Guides come only with an answer to named tools.
                return Ok(answer);
            }
            assert_eq!(request["params"], self.params);
            answer["capability_guides"] = json!({TAG: self.guide.lock().unwrap().clone()});
            Ok(answer)
        })
    }
}

#[tokio::test]
async fn plexus_call_key_catalog_renders_the_selected_tool_skill() {
    use crate::fetch_plan::plexus_call_key_samples::{sample, CatalogPort};

    let reply = sample("tool-catalog-selection/head-tools.reply.json");
    let request = sample("tool-catalog-selection/head-tools.request.json");
    let replies = [
        (request.clone(), reply.clone()),
        // Asked first, to learn which tools are served here.
        (
            json!({"preset":"head", "params":{}}),
            sample("tool-catalog-selection/head.reply.json"),
        ),
    ];
    let preflighter = Preflighter::new(
        Default::default(),
        CatalogPort {
            replies: &replies,
            count: Default::default(),
        },
        "test",
    );
    let plan = json!({
        "tool_items":[{"provider":"plexus", "preset":"head", "params":request["params"]}],
        "system_text_items":[{"provider":prefrontal_core::MODULE_ID, "params":{
            "head_selection":{"version":1,"capabilities":{
                "code.search.public/v1":{"delivery":"pinned","provider":"plexus","tools":["code_search"]}
            }}
        }}],
        "composition":{"providers":[{"provider":"plexus","tools":[]}]}
    });
    let mut definitions = ToolDefinitions::new();
    tool_definitions::add(
        &mut definitions,
        "plexus",
        reply["tools"].as_array().unwrap(),
    );
    let skill_plan = ToolSkillPlan {
        selection: HeadSelection::from_plan(&plan).unwrap().unwrap(),
        plan,
        unlisted: Default::default(),
        definitions,
    };
    let root = Path::new("/project");
    let skill = skill_plan
        .fetch(
            "code.search.public/v1",
            Some(&preflighter),
            root,
            no_live_lookup(),
        )
        .await
        .unwrap();
    assert!(skill
        .body
        .contains("- A reply holds at most 20 file matches"));
    assert!(skill.body.contains("## code_search"));
    assert_eq!(skill_plan.search_entries(&preflighter, root).await, [skill]);
}

#[test]
fn tool_skill_field_list_summarizes_types_and_constraints() {
    let mut fields = String::new();
    write_fields(
        &mut fields,
        &json!({
            "required": ["mode", "points"],
            "properties": {
                "count": {"type": "integer", "minimum": 1, "maximum": 10, "default": 2},
                "flag": {"type": "boolean", "default": false},
                "mode": {"type": "string", "enum": ["quick", "full"], "default": "quick",
                    "description": "  Select\n a mode.  "},
                "point": {"type": "object", "required": ["x"],
                    "properties": {"x": {"type": "integer"}, "y": {"type": "integer"}}},
                "points": {"type": "array", "maxItems": 4, "items": {"type": "object",
                    "required": ["x", "y"], "properties": {"x": {"type": "integer"}, "y": {"type": "integer"}}}},
                "tags": {"type": "array", "items": {"type": "string", "enum": ["a", "b"]}},
                "timeout": {"type": "number", "maximum": 1.5}
            }
        }),
    );
    assert_eq!(
        fields,
        concat!(
            "Fields:\n",
            "- count: integer (default 2) (1..10)\n",
            "- flag: boolean (default false)\n",
            "- mode: string (one of: quick, full) (default quick) — Select a mode. (required)\n",
            "- point: {x: integer*, y: integer}\n",
            "- points: [{x: integer*, y: integer*}] (max 4 items) (required)\n",
            "- tags: [one of: a, b]\n",
            "- timeout: number (..1.5)\n",
        )
    );
}

#[test]
fn recorded_browser_tool_skill_is_smaller_without_raw_schema() {
    let capture: Value = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../test-vectors/cerebellum-tool-catalog-v1/browser-direct.json"
    )))
    .unwrap();
    let reply: Value =
        serde_json::from_str(capture["reply"]["body_utf8"].as_str().unwrap()).unwrap();
    let tools = reply["tools"].as_array().unwrap();
    let mut definitions = ToolDefinitions::new();
    tool_definitions::add(&mut definitions, "cerebellum", tools);
    let guide: CapabilityGuide =
        serde_json::from_value(reply["capability_guides"][TAG].clone()).unwrap();
    let skill_plan = ToolSkillPlan {
        plan: json!({"composition":{"providers":[{"provider":"basal","tools":[
            {"name":"codemode","capabilities":[CODEMODE_CAPABILITY]}
        ]}]}}),
        selection: HeadSelection::parse(Some(&json!({"version":1,"capabilities":{
            TAG: {"delivery":"pinned","provider":"cerebellum","tools":["browser_use"]}
        }})))
        .unwrap()
        .unwrap(),
        unlisted: Default::default(),
        definitions,
    };
    let selected = &skill_plan.selection.capabilities[TAG];
    let schema = input_schema(&tools[0]).unwrap();
    let description = tools[0]["description"].as_str().unwrap();
    for guide in [Some(&guide), None] {
        let skill = skill_plan.skill(TAG, selected, guide, None, |_| ProgramCall::Example);
        assert_eq!(skill.id, ID);
        assert!(!skill.body.contains("Input schema:"));
        assert!(!skill.body.contains(&schema.to_string()));
        let (intro, section) = skill.body.split_once("\n\n## browser_use\n\n").unwrap();
        assert!(!section.contains("```json"));
        assert!(section.contains("Fields:\n"));
        assert_eq!(section.contains(description), guide.is_none());
        if guide.is_some() {
            // Keep the guide and the example constant when comparing the section formats.
            let call = codemode_call("browser_use", schema);
            let before = format!("{intro}\n\n## browser_use\n\n{description}\n\nInput schema:\n```json\n{schema}\n```\n\nCall it from a codemode program, with your own values in place of the placeholders:\n```javascript\n{call}\n```\n");
            assert!(skill.body.len() < before.len());
            println!(
                "before: {} bytes; after: {} bytes",
                before.len(),
                skill.body.len()
            );
            println!("## browser_use\n\n{section}");
        }
    }
}

#[tokio::test]
async fn pinned_tool_skill_reads_the_applied_schema_and_the_current_guide_verbatim() {
    let dir = ScratchDir::new("knowhow-tool-skill");
    let store = open_migrated_for_tests(&dev_descriptor(
        "knowhow-tool-skill",
        dir.path().join("store.db").to_string_lossy(),
    ))
    .unwrap();
    let schema = json!({
        "type":"object",
        "required":["active","limit","target"],
        "properties":{"active":{"type":"boolean"},"limit":{"type":"integer"},"target":{"type":"string"},"unused":{"type":"array"}}
    });
    let plan = json!({
        "tool_items":[{"provider":PROVIDER,"preset":"head","params":{"profile":"fixture"}}],
        "system_text_items":[{"provider":prefrontal_core::MODULE_ID,"params":{"head_selection":{"version":1,"capabilities":{
            TAG: {"delivery":"pinned","provider":PROVIDER,"tools":["browser_use"]},
            "code.search/v1": {"delivery":"search","provider":PROVIDER,"tools":["find_code"]},
            "code.read/v1": {"delivery":"search","provider":PROVIDER,"tools":[]}
        }}}}],
        "composition":{"providers":[{"provider":PROVIDER,"tools":[]}]}
    });
    let binding = RunnerHeadBinding {
        agent_id: "agent-tool-skill".into(),
        runner_module: "runner".into(),
        harness: "opencode".into(),
        native_session: "session-tool-skill".into(),
        project_root: dir.path().to_str().unwrap().into(),
        model: json!({}),
        plan,
        plan_identity: "tool-skill-plan".into(),
        host_started_at_ms: None,
        adopted_at_ms: None,
    };
    let binding = store
        .record_typed_runner_head_plan_mode(&binding, false, 1)
        .unwrap();
    let mut definitions = ToolDefinitions::new();
    tool_definitions::add(
        &mut definitions,
        PROVIDER,
        &[
            json!({"name":"browser_use","description":"Applied description","input_schema":schema}),
            json!({"name":"find_code","description":"Find related code","input_schema":{"type":"object"}}),
            json!({"name":"unchecked","input_schema":{"type":"object"}}),
        ],
    );
    let definitions = tool_definitions::for_plan(&binding.plan, &definitions).unwrap();
    assert_eq!(
        definitions.keys().collect::<Vec<_>>(),
        ["browser_use", "find_code"]
    );
    store
        .seed_runner_head_tool_snapshot(&binding, &definitions)
        .unwrap();

    let skill_plan = ToolSkillPlan::load(&store, &binding).unwrap().unwrap();
    assert_eq!(skill_plan.configured_tag(ID), Some(TAG));
    assert_eq!(skill_plan.configured_tag("tool-code-read-v1"), None);
    assert_eq!(
        skill_plan.known_tag("tool-code-read-v1"),
        Some("code.read/v1")
    );

    let original = "  First guide.\n\n- Leave this indentation and trailing whitespace intact.  \n";
    let guide = Arc::new(Mutex::new(json!({"guide":original})));
    let preflighter = Preflighter::new(
        Arc::new(ManifestCache::new()),
        GuidePort {
            params: json!({"profile":"fixture"}),
            guide: guide.clone(),
        },
        "test",
    );
    let skill = skill_plan
        .fetch(TAG, Some(&preflighter), dir.path(), no_live_lookup())
        .await
        .unwrap();
    assert_eq!(skill.id, ID);
    assert_eq!(skill.title, "Browser Use");
    assert_eq!(skill.oneliner, capability::info(TAG).unwrap().summary);
    let (rendered_guide, section) = skill.body.split_once("\n\n## browser_use\n\n").unwrap();
    assert_eq!(
        rendered_guide.as_bytes(),
        b"# Browser Use\n\nDrives a web browser: opens pages, reads them and acts on them.\n\n  First guide.\n\n- Leave this indentation and trailing whitespace intact.  \n"
    );
    assert!(section.starts_with(concat!(
        "Fields:\n",
        "- active: boolean (required)\n",
        "- limit: integer (required)\n",
        "- target: string (required)\n",
        "- unused: array\n",
    )));
    assert!(skill
        .body
        .contains("await tools.browser_use({\"active\":false,\"limit\":0,\"target\":\"<text>\"})"));
    assert!(!skill.body.contains("Applied description"));
    assert!(!skill.body.contains("Not the applied description"));
    assert!(!skill.body.contains("unchecked"));

    let updated = "Replacement guide from the provider.";
    *guide.lock().unwrap() = json!({"guide":updated});
    preflighter.cache.invalidate_module(PROVIDER);
    let skill = skill_plan
        .fetch(TAG, Some(&preflighter), dir.path(), no_live_lookup())
        .await
        .unwrap();
    assert!(skill.body.contains(updated));
    assert!(!skill.body.contains(original));
    assert!(!skill.body.contains("Applied description"));
    let entries = skill_plan.search_entries(&preflighter, dir.path()).await;
    assert_eq!(
        entries
            .iter()
            .map(|skill| skill.id.as_str())
            .collect::<Vec<_>>(),
        ["tool-browser-use-v1", "tool-code-search-v1"],
        "include pinned and search-delivered skills but not capabilities with every tool unchecked"
    );
    assert_eq!(entries[0], skill);
}

#[tokio::test]
async fn program_tool_skill_without_snapshot_uses_live_fields() {
    let preflighter = Preflighter::new(
        Default::default(),
        GuidePort {
            params: json!({"profile":"fixture"}),
            guide: Arc::new(Mutex::new(json!({"guide":"Provider browser guide."}))),
        },
        "test",
    );
    let mut live_definitions = ToolDefinitions::new();
    tool_definitions::add(
        &mut live_definitions,
        PROVIDER,
        &[json!({"name":"browser_use","input_schema":{
            "type":"object","properties":{"target":{"type":"string"}},"required":["target"]
        }})],
    );
    for delivery in ["pinned", "search"] {
        let plan = json!({
            "tool_items":[{"provider":PROVIDER,"preset":"head","params":{"profile":"fixture"}}],
            "system_text_items":[{"provider":prefrontal_core::MODULE_ID,"params":{
                "head_selection":{"version":1,"capabilities":{
                    TAG: {"delivery":delivery,"provider":PROVIDER,"tools":["browser_use"]}
                }}
            }}],
            "composition":{"providers":[{"provider":PROVIDER,"tools":[]}]}
        });
        let skill_plan = ToolSkillPlan {
            selection: HeadSelection::from_plan(&plan).unwrap().unwrap(),
            plan,
            unlisted: Default::default(),
            definitions: ToolDefinitions::new(),
        };
        let skill = skill_plan
            .fetch(TAG, Some(&preflighter), Path::new("/project"), async {
                Some(LiveProgramTools {
                    definitions: live_definitions.clone(),
                    left_out: Default::default(),
                })
            })
            .await
            .expect("a missing snapshot must not hide a program tool guide");
        assert!(skill.body.contains("Provider browser guide."));
        assert!(skill.body.contains("Fields:\n- target: string (required)"));
    }
}

#[tokio::test]
async fn a_guide_says_why_a_program_cannot_call_a_tool_with_hooks() {
    const CALL: &str = "Call it from a codemode program";
    const CHECKED: &str = "\nbrowser_use can't be called right now: a module checks it before each call, and code programs can't ask that module yet.\n";
    const APPROVED: &str = "\nbrowser_use can't be called right now: a module asks the person to approve its calls, and code programs can't wait for that.\n";
    let preflighter = Preflighter::new(
        Default::default(),
        GuidePort {
            params: json!({"profile":"fixture"}),
            guide: Arc::new(Mutex::new(json!({"guide":"Provider browser guide."}))),
        },
        "test",
    );
    let mut definitions = ToolDefinitions::new();
    tool_definitions::add(
        &mut definitions,
        PROVIDER,
        &[json!({"name":"browser_use","input_schema":{
            "type":"object","properties":{"target":{"type":"string"}},"required":["target"]
        }})],
    );
    let live = |left_out: Option<Gap>| {
        Some(LiveProgramTools {
            definitions: definitions.clone(),
            left_out: left_out
                .map(|gap| ("browser_use".to_owned(), gap))
                .into_iter()
                .collect(),
        })
    };
    let root = Path::new("/project");
    for recorded in [true, false] {
        for (phase, live, expected) in [
            ("validate", live(Some(Gap::Uncheckable)), Some(CHECKED)),
            ("validate", live(None), None),
            ("approve", live(Some(Gap::Approval)), Some(APPROVED)),
            // The program catalog can't be read, so nothing shows that a
            // program could ask the module.
            ("validate", None, Some(CHECKED)),
        ] {
            let plan = json!({
                "tool_items":[{"provider":PROVIDER,"preset":"head","params":{"profile":"fixture"}}],
                "system_text_items":[{"provider":prefrontal_core::MODULE_ID,"params":{
                    "head_selection":{"version":1,"capabilities":{
                        TAG: {"delivery":"search","provider":PROVIDER,"tools":["browser_use"]}
                    }}
                }}],
                "composition":{"providers":[{"provider":PROVIDER,"tools":[]}]},
                "step_transform_items":[{"provider":"rules","preset":"head","params":{},"subscriptions":[
                    {"hook":"pre_tool","phase":phase,"tools":["browser_use"],"ops":[],
                     "on_unavailable":"refuse","budget_ms":800}
                ]}]
            });
            let skill_plan = ToolSkillPlan {
                selection: HeadSelection::from_plan(&plan).unwrap().unwrap(),
                plan,
                unlisted: Default::default(),
                definitions: if recorded {
                    definitions.clone()
                } else {
                    ToolDefinitions::new()
                },
            };
            let has_fields = recorded || live.is_some();
            let skill = skill_plan
                .fetch(TAG, Some(&preflighter), root, async { live })
                .await
                .unwrap();
            let body = &skill.body;
            assert_eq!(body.contains("Fields:\n- target"), has_fields, "{body}");
            assert_eq!(body.contains(CALL), expected.is_none(), "{body}");
            for text in [CHECKED, APPROVED] {
                assert_eq!(body.contains(text), expected == Some(text), "{body}");
            }

            // A search doesn't read the program catalog.
            let entries = skill_plan.search_entries(&preflighter, root).await;
            assert!(!entries[0].body.contains(CALL));
            assert!(!entries[0].body.contains("can't be called"));
        }
    }
}

#[tokio::test]
async fn direct_tool_skill_without_snapshot_returns_guide_without_fields() {
    let plan = json!({
        "tool_items":[{"provider":PROVIDER,"preset":"head","params":{"profile":"fixture"}}],
        "system_text_items":[{"provider":prefrontal_core::MODULE_ID,"params":{
            "head_selection":{"version":1,"capabilities":{
                TAG: {"delivery":"direct","provider":PROVIDER,"tools":["browser_use"]}
            }}
        }}],
        "composition":{"providers":[{"provider":PROVIDER,"tools":[{"name":"browser_use"}]}]}
    });
    let skill_plan = ToolSkillPlan {
        selection: HeadSelection::from_plan(&plan).unwrap().unwrap(),
        plan,
        unlisted: Default::default(),
        definitions: ToolDefinitions::new(),
    };
    let preflighter = Preflighter::new(
        Default::default(),
        GuidePort {
            params: json!({"profile":"fixture"}),
            guide: Arc::new(Mutex::new(json!({"guide":"Provider browser guide."}))),
        },
        "test",
    );
    let skill = skill_plan
        .fetch(
            TAG,
            Some(&preflighter),
            Path::new("/project"),
            no_live_lookup(),
        )
        .await
        .expect("a missing snapshot must not hide a direct tool guide");
    assert!(skill.body.contains("Provider browser guide."));
    assert!(skill
        .body
        .contains("exact fields, so they are left out here"));
    assert!(!skill.body.contains("Fields:"));
}

#[tokio::test]
async fn scoped_tool_guide_renders_only_sections_the_head_can_use() {
    const CLASSIFY: &str = "llm.classify/v1";
    let preflighter = Preflighter::new(
        Arc::new(ManifestCache::new()),
        GuidePort {
            params: json!({"profile":"fixture","tools":["browser_use"]}),
            guide: Arc::new(Mutex::new(json!({
                "guide":"Provider intro.",
                "sections":[
                    {"text":"Always shown."},
                    {"requires":[],"text":"Also always shown."},
                    {"requires":[CODEMODE_CAPABILITY],"text":"Program steps."},
                    {"requires":[CODEMODE_CAPABILITY,CLASSIFY],"text":"Classifier program steps."},
                    {"requires":[CLASSIFY],"text":"Classifier steps."},
                    {"requires":[TAG],"text":"Browser steps."}
                ]
            }))),
        },
        "test",
    );
    let mut definitions = ToolDefinitions::new();
    tool_definitions::add(
        &mut definitions,
        PROVIDER,
        &[json!({"name":"browser_use","input_schema":{"type":"object"}})],
    );
    let mut skill_plan = ToolSkillPlan {
        plan: json!({
            "tool_items":[{"provider":PROVIDER,"preset":"head","params":{"profile":"fixture","tools":["browser_use"],"direct":[]}}],
            "composition":{"providers":[{"provider":"basal","tools":[]}]}
        }),
        selection: HeadSelection::parse(Some(&json!({"version":1,"capabilities":{
            TAG: {"delivery":"pinned","provider":PROVIDER,"tools":["browser_use"]},
            CLASSIFY: {"delivery":"search","provider":"plexus","tools":[]}
        }})))
        .unwrap()
        .unwrap(),
        unlisted: Default::default(),
        definitions,
    };
    for (codemode, classify, expected) in [
        (false, false, ""),
        (false, true, "\n\nClassifier steps."),
        (true, false, "\n\nProgram steps."),
        (
            true,
            true,
            "\n\nProgram steps.\n\nClassifier program steps.\n\nClassifier steps.",
        ),
    ] {
        skill_plan.plan["composition"]["providers"][0]["tools"] = if codemode {
            json!([{"name":"codemode","capabilities":[CODEMODE_CAPABILITY]}])
        } else {
            json!([])
        };
        skill_plan
            .selection
            .capabilities
            .get_mut(CLASSIFY)
            .unwrap()
            .tools = if classify {
            ["classify".to_owned()].into()
        } else {
            Default::default()
        };
        let skill = skill_plan
            .fetch(TAG, Some(&preflighter), Path::new("/"), no_live_lookup())
            .await
            .unwrap();
        let (rendered_guide, _) = skill.body.split_once("\n\n## browser_use\n\n").unwrap();
        assert_eq!(
            rendered_guide,
            format!("# Browser Use\n\nDrives a web browser: opens pages, reads them and acts on them.\n\nProvider intro.\n\nAlways shown.\n\nAlso always shown.{expected}\n\nBrowser steps."),
            "codemode={codemode}, classify={classify}"
        );
    }
}

#[tokio::test]
async fn direct_browser_tool_skill_reads_cerebellums_head_guide() {
    const ALIAS: &str = "cerebellum:browser.use/v1";
    let provider = "cerebellum";
    let plan = json!({
        "tool_items":[{"provider":provider,"preset":"head","params":{}}],
        "composition":{"providers":[{"provider":provider,"tools":[
            {"name":"browser_use","capabilities":[TAG, ALIAS]}
        ]}]}
    });
    let selection = HeadSelection::parse(Some(&json!({"version":1,"capabilities":{
        TAG: {"delivery":"pinned","provider":provider,"tools":["browser_use"]},
        ALIAS: {"delivery":"search","provider":provider,"tools":["browser_use"]}
    }})))
    .unwrap()
    .unwrap();
    let mut definitions = ToolDefinitions::new();
    tool_definitions::add(
        &mut definitions,
        provider,
        &[
            json!({"name":"browser_use","description":"Applied browser description","input_schema":{"type":"object"}}),
        ],
    );
    let skill_plan = ToolSkillPlan {
        plan,
        selection,
        unlisted: Default::default(),
        definitions,
    };
    let guide = json!({
            "guide":"Cerebellum browser guide.",
            "sections":[
                {"requires":[TAG],"text":"Available browser steps."},
                {"requires":[CODEMODE_CAPABILITY],"text":"Unavailable program steps."}
            ]
    });
    let preflighter = Preflighter::new(
        Arc::new(ManifestCache::new()),
        BrowserGuidePort(Mutex::new(Some(json!({TAG: guide, ALIAS: guide})))),
        "test",
    );
    let root = Path::new("/");
    let skill = skill_plan
        .fetch(TAG, Some(&preflighter), root, no_live_lookup())
        .await
        .unwrap();
    assert!(skill
        .body
        .contains("Cerebellum browser guide.\n\nAvailable browser steps."));
    assert!(!skill.body.contains("Unavailable program steps."));
    assert!(!skill.body.contains("Applied browser description"));
    let alias = skill_plan
        .fetch(ALIAS, Some(&preflighter), root, no_live_lookup())
        .await
        .unwrap();
    assert!(alias.body.contains("Cerebellum browser guide."));
    assert_eq!(
        skill_plan.search_entries(&preflighter, root).await,
        [skill.clone(), alias]
    );

    preflighter.cache.invalidate_module("cerebellum");
    *preflighter.port_for_tests().0.lock().unwrap() = None;
    assert_eq!(
        skill_plan
            .fetch(TAG, Some(&preflighter), root, no_live_lookup())
            .await
            .unwrap(),
        skill
    );

    *preflighter.port_for_tests().0.lock().unwrap() = Some(json!({}));
    let without_guide = skill_plan
        .fetch(TAG, Some(&preflighter), root, no_live_lookup())
        .await
        .unwrap();
    assert!(!without_guide.body.contains("Cerebellum browser guide."));
    assert!(without_guide
        .body
        .contains("## browser_use\n\nApplied browser description\n\nFields:\n"));
}

#[tokio::test]
async fn a_fonso_without_choices_can_open_the_guide_of_a_direct_tool() {
    let dir = ScratchDir::new("knowhow-unlisted-guide");
    let store = open_migrated_for_tests(&dev_descriptor(
        "knowhow-unlisted-guide",
        dir.path().join("store.db").to_string_lossy(),
    ))
    .unwrap();
    let load = |runner_providers_only: bool, providers: Value| {
        let binding = RunnerHeadBinding {
            agent_id: "agent-unlisted-guide".into(),
            runner_module: "runner".into(),
            harness: "opencode".into(),
            native_session: "session-unlisted-guide".into(),
            project_root: dir.path().to_str().unwrap().into(),
            model: json!({}),
            plan: json!({
                "tool_items":[{"provider":PROVIDER,"preset":"head","params":{"profile":"fixture"}}],
                "system_text_items":[{"provider":prefrontal_core::MODULE_ID,"params":{"head_selection":{
                    "version":1,
                    "runner_providers_only":runner_providers_only,
                    "providers":providers,
                    "capabilities":{"code.search/v1":{"delivery":"direct","provider":"runner","tools":["find_code"]}}
                }}}],
                "composition":{"providers":[
                    {"provider":PROVIDER,"tools":[
                        {"name":"browser_use","capabilities":[TAG]},
                        {"name":"look_up","capabilities":["code.search/v1", "code.read/v1"]},
                        {"name":"watch_build","capabilities":[]}
                    ]}
                ]}
            }),
            plan_identity: format!("unlisted-guide-{runner_providers_only}-{providers}"),
            host_started_at_ms: None,
            adopted_at_ms: None,
        };
        let binding = store
            .record_typed_runner_head_plan_mode(&binding, false, 1)
            .unwrap();
        ToolSkillPlan::load(&store, &binding).unwrap().unwrap()
    };
    let guide = |params: Value, text: &str| {
        Preflighter::new(
            Default::default(),
            GuidePort {
                params,
                guide: Arc::new(Mutex::new(json!({"guide":text}))),
            },
            "test",
        )
    };
    let preflighter = guide(json!({"profile":"fixture"}), "Provider browser guide.");
    let plan = load(true, json!({}));
    assert_eq!(plan.configured_tag(ID), Some(TAG));
    let skill = plan
        .fetch(TAG, Some(&preflighter), dir.path(), no_live_lookup())
        .await
        .unwrap();
    assert!(skill.body.contains("Provider browser guide."));
    // What the selection says about a capability stays, also when another module's tool
    // carries the same tag.
    let listed = &plan.selection.capabilities["code.search/v1"];
    assert_eq!(listed.provider.as_deref(), Some("runner"));
    // `code.read/v1` has no guide, so a search doesn't show it.
    let found = plan.search_entries(&preflighter, dir.path()).await;
    let ids: Vec<_> = found.iter().map(|skill| skill.id.as_str()).collect();
    assert_eq!(ids, ["tool-browser-use-v1", "tool-code-search-v1"]);

    // Automations adds its guides only to a request that names the tools, and a plan
    // without choices names none. The request leaves out `watch_build`: the provider
    // doesn't serve it here and would refuse the whole request.
    let by_name = guide(
        json!({"profile":"fixture","tools":["browser_use","look_up"]}),
        "Guide for named tools.",
    );
    by_name.cache.mark_verified(
        PROVIDER,
        RoleDescribe::new(Vec::new(), "fixture").with_capabilities(vec![CATALOG_TOOLS.into()]),
    );
    let skill = plan
        .fetch(TAG, Some(&by_name), dir.path(), no_live_lookup())
        .await
        .unwrap();
    assert!(skill.body.contains("Guide for named tools."));

    // Once somebody has chosen among a module's abilities, the others of it are off.
    // A module that nothing was chosen of keeps its default tools and their guides.
    let chosen = load(false, json!({ (PROVIDER): {} }));
    assert_eq!(chosen.configured_tag(ID), None);
    let untouched = load(false, json!({}));
    assert_eq!(untouched.configured_tag(ID), Some(TAG));
}
