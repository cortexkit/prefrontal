//! Persona skill material and rendered prompt contracts.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use prefrontal_core_module::knowhow;
use prefrontal_core_module::persona::{
    failure_class, knowhow_allowed, load_personas, resolve_skill_material, PersonaBundle,
    PersonaLayer, ToolCatalog,
};

// ---------------------------------------------------------------------------
// Fixture helpers
// ---------------------------------------------------------------------------

struct TempProject {
    root: PathBuf,
}

impl TempProject {
    fn new(label: &str) -> Self {
        static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let seq = SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        // nanos: cross-run uniqueness under pid reuse
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .subsec_nanos();
        let root = prefrontal_test_support::scratch_root().join(format!(
            "persona-material-{label}-{}-{nanos}-{seq}",
            std::process::id()
        ));
        std::fs::create_dir_all(&root).unwrap();
        Self { root }
    }

    fn layers(&self) -> Vec<PersonaLayer> {
        vec![PersonaLayer {
            directory: self.root.join(".cortexkit/personas"),
            origin: "project".to_string(),
        }]
    }
}

impl Drop for TempProject {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

fn catalog() -> ToolCatalog {
    ToolCatalog {
        version: "test-1".to_string(),
        tools: BTreeSet::from([
            "read".to_string(),
            "room".to_string(),
            "knowhow".to_string(),
        ]),
        mcp_tools: BTreeSet::new(),
    }
}

fn write_persona(project: &TempProject, id: &str, skills_yaml: &str) -> PathBuf {
    let bundle = project.root.join(".cortexkit/personas").join(id);
    std::fs::create_dir_all(&bundle).unwrap();
    let skills = if skills_yaml.is_empty() {
        String::new()
    } else {
        format!("skills:\n{skills_yaml}")
    };
    std::fs::write(
        bundle.join("PERSONA.md"),
        format!(
            "---\nname: {id}\nversion: 1\ndisplay_name: \"Material Persona\"\nlifecycle: seat\nrouting:\n  iq: 50\n  eq: 40\ntools: [read, knowhow]\n{skills}---\nBase prompt body.\n"
        ),
    )
    .unwrap();
    bundle
}

fn write_skill(project: &TempProject, id: &str, name: &str, description: &str, body: &str) {
    let root = project.root.join(".cortexkit/skills").join(id);
    std::fs::create_dir_all(&root).unwrap();
    std::fs::write(
        root.join("SKILL.md"),
        format!("---\nname: {name}\ndescription: {description}\n---\n{body}"),
    )
    .unwrap();
}

fn load_bundle(project: &TempProject, id: &str) -> PersonaBundle {
    let report = load_personas(&project.layers(), Some(&catalog()));
    report
        .persona(id)
        .unwrap_or_else(|| panic!("persona `{id}` must load: {:?}", report.errors))
        .clone()
}

/// Points `HOME` at an empty scratch directory for the call so knowhow's
/// user/shared layers cannot leak the developer's real skills into a test.
fn with_scratch_home<T>(body: impl FnOnce() -> T) -> T {
    let _guard = knowhow::TEST_ENV_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    // nanos: cross-run uniqueness under pid reuse
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .subsec_nanos();
    let scratch = prefrontal_test_support::scratch_root().join(format!(
        "persona-material-home-{}-{nanos}",
        std::process::id()
    ));
    std::fs::create_dir_all(&scratch).unwrap();
    let old_home = std::env::var_os("HOME");
    std::env::set_var("HOME", &scratch);
    let result = body();
    match old_home {
        Some(value) => std::env::set_var("HOME", value),
        None => std::env::remove_var("HOME"),
    }
    result
}

// ---------------------------------------------------------------------------
// Skill material
// ---------------------------------------------------------------------------

#[test]
fn skill_material_injects_exactly_levels_one_and_two_in_manifest_order() {
    let project = TempProject::new("skills");
    write_skill(
        &project,
        "level-zero",
        "Level Zero",
        "Zero description.",
        "LEVEL-ZERO-SECRET-BODY\n",
    );
    write_skill(
        &project,
        "level-one",
        "Level One",
        "One description.",
        "LEVEL-ONE-BODY\n",
    );
    write_skill(
        &project,
        "level-two",
        "Level Two",
        "Two description.",
        "# Level two\n\nLEVEL-TWO-BODY\n",
    );
    write_persona(
        &project,
        "skilled",
        "  - id: level-zero\n    injection: 0\n  - id: level-one\n    injection: 1\n  - id: level-two\n    injection: 2\n",
    );
    let bundle = load_bundle(&project, "skilled");

    let material = with_scratch_home(|| {
        resolve_skill_material(Some(&project.root), &bundle.manifest.skills).unwrap()
    });

    // No level-0 text at all, not the name, not the body.
    assert!(!material.injected.contains("LEVEL-ZERO-SECRET-BODY"));
    assert!(!material.injected.contains("Level Zero"));

    // Exactly the level-1 name and description, no level-1 body.
    assert!(material.injected.contains("name: Level One"));
    assert!(material.injected.contains("description: One description."));
    assert!(!material.injected.contains("LEVEL-ONE-BODY"));

    // Exactly the level-2 body, without its frontmatter.
    assert!(material.injected.contains("LEVEL-TWO-BODY"));
    assert!(!material.injected.contains("name: Level Two"));
    assert!(!material.injected.contains("description: Two description."));
    assert!(
        !material.injected.contains("---"),
        "frontmatter markers must not be injected"
    );

    // Manifest order: the level-1 block precedes the level-2 block, and the
    // deterministic delimiters carry the skill ids.
    let one = material.injected.find("<skill id=\"level-one\"").unwrap();
    let two = material.injected.find("<skill id=\"level-two\"").unwrap();
    assert!(one < two, "injected blocks follow manifest order");
    assert!(material.injected.contains("</skill>"));

    // The resolved metadata records all three skills, including level 0.
    let ids: Vec<&str> = material
        .resolved
        .iter()
        .map(|skill| skill.id.as_str())
        .collect();
    assert_eq!(ids, vec!["level-zero", "level-one", "level-two"]);
}

#[test]
fn an_unresolved_skill_invalidates_the_persona() {
    let project = TempProject::new("unresolved");
    write_persona(
        &project,
        "broken",
        "  - id: no-such-skill\n    injection: 1\n",
    );
    let bundle = load_bundle(&project, "broken");
    let failure = with_scratch_home(|| {
        resolve_skill_material(Some(&project.root), &bundle.manifest.skills).unwrap_err()
    });
    assert_eq!(failure.failure_class, failure_class::SKILL_UNRESOLVED);
    assert!(failure.message.contains("no-such-skill"));
}

#[test]
fn level_zero_skill_remains_retrievable_through_knowhow() {
    let project = TempProject::new("knowhow-zero");
    write_skill(
        &project,
        "level-zero",
        "Level Zero",
        "Zero description.",
        "LEVEL-ZERO-SECRET-BODY\n",
    );
    let fetched = with_scratch_home(|| knowhow::get(Some(&project.root), "level-zero")).unwrap();
    assert!(fetched.contains("LEVEL-ZERO-SECRET-BODY"));
}

#[test]
fn level_zero_reachability_is_subject_to_the_permission_allowlist() {
    // The knowhow surface is a permissioned tool: a persona whose allowlist
    // omits the `knowhow` identifier cannot reach a level-0 skill at all.
    assert!(knowhow_allowed(&[
        "read".to_string(),
        "knowhow".to_string()
    ]));
    assert!(!knowhow_allowed(&["read".to_string(), "room".to_string()]));
}

// ---------------------------------------------------------------------------
// Reference confinement
// ---------------------------------------------------------------------------

#[test]
fn board_caps_match_personas_and_store() {
    use prefrontal_core_store::{
        BOARD_ITEM_FOLLOW_UP_CAP, BOARD_LANE_CAP, BOARD_LANE_ITEM_CAP, BOARD_LANE_ITEM_TEXT_CAP,
        BOARD_LANE_STATUS_CAP, BOARD_LANE_TITLE_CAP, BOARD_STATUS_TEXT_MAX_CHARS,
    };

    fn values_before(text: &str, suffix: &str) -> Vec<usize> {
        text.match_indices(suffix)
            .filter_map(|(offset, _)| {
                text[..offset]
                    .rsplit(|c: char| !c.is_ascii_digit())
                    .next()
                    .filter(|digits| !digits.is_empty())
                    .map(|digits| {
                        digits
                            .parse()
                            .expect("board cap immediately before its label is a number")
                    })
            })
            .collect()
    }

    fn check_persona(path: &Path) {
        let text = std::fs::read_to_string(path).unwrap();
        for (suffix, expected) in [
            (" live lanes", 20),
            (" items per lane", 25),
            (" chars per lane title", 40),
            (" chars per lane status", 100),
            (" chars per item text", 120),
            ("-char cap", 100),
        ] {
            let values = values_before(&text, suffix);
            for value in values {
                assert_eq!(value, expected, "{}: {suffix}", path.display());
            }
        }
    }

    fn check_role_personas(dir: &Path) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                check_role_personas(&path);
            } else if path.file_name().is_some_and(|name| name == "PERSONA.md") {
                check_persona(&path);
            }
        }
    }

    let manifest = Path::new(env!("CARGO_MANIFEST_DIR")).join("../prefrontal-core-module");
    check_role_personas(&manifest.join("role_base"));
    let spec = std::fs::read_to_string(manifest.join("../../docs/specs/board.md")).unwrap();
    assert_eq!(values_before(&spec, " items per lane"), vec![25]);

    // prefrontal-core-store/src/rooms.rs enforces higher text limits to avoid
    // near-limit retries; lane and item counts must equal the prompt targets.
    for (enforced, prompt) in [
        (BOARD_LANE_TITLE_CAP, 40),
        (BOARD_LANE_STATUS_CAP, 100),
        (BOARD_STATUS_TEXT_MAX_CHARS, 100),
        (BOARD_LANE_ITEM_TEXT_CAP, 120),
        (BOARD_ITEM_FOLLOW_UP_CAP, 300),
    ] {
        assert!(
            enforced > prompt,
            "store cap {enforced} must exceed prompt {prompt}"
        );
    }
    assert_eq!(BOARD_LANE_CAP, 20);
    assert_eq!(BOARD_LANE_ITEM_CAP, 25);
}

#[test]
fn mason_role_describes_the_served_sidekick_request_shape() {
    let mason = include_str!("../../../prefrontal-core-module/role_base/mason/PERSONA.md");
    let section = |persona: &'static str, start: &str, end: &str| -> &'static str {
        persona
            .split_once(start)
            .unwrap()
            .1
            .split_once(end)
            .unwrap()
            .0
    };
    let mason = section(mason, "## Read-only research", "## Worktree and git");
    assert!(mason.contains("Following control flow through several files"));
    {
        let sidekick = mason;
        // Tasks form: the caller gives one kind per task, so the old single
        // prose request shape is gone.
        assert!(sidekick.contains("read-only tasks"));
        assert!(sidekick.contains("in parallel"));
        assert!(sidekick.contains("in task order"));
        assert!(sidekick.contains("{review:"));
        assert!(sidekick.contains("{map:"));
        assert!(sidekick.contains("{explore:"));
        assert!(!sidekick.contains("one plain request"));
        assert!(!sidekick.contains("up to 6 readers"));
        assert!(!sidekick.contains("sidekick({request"));
        assert!(!sidekick.contains("sources?:"));
        assert!(!sidekick.contains("gather?:"));
        // The economy: ask once instead of reading file by file, act on the answer.
        assert!(sidekick.contains("reading files one by one"));
        assert!(sidekick.contains("without re-reading"));
        // Blocking stays the default the persona describes.
        assert!(sidekick.contains("block and return"));
        // The old reserved `background?: boolean` field was never served; the
        // personas must not bring that typed shape back.
        assert!(!sidekick.contains("background?: boolean"));
    }
    // Native hosts expose background delivery; the Broca worker preset exposes
    // only a blocking tasks call, so its rendered guidance must match that schema.
    let render_mason = |harness| {
        minijinja::Environment::new()
            .render_str(
                include_str!("../../../prefrontal-core-module/role_base/mason/PERSONA.md"),
                serde_json::json!({"harness":{"id":harness, "capabilities":{"remote_runs":false}}, "tools":{"sidekick":true}, "contract":{"submit_tool":false}}),
            )
            .unwrap()
    };
    let host_mason = render_mason("opencode");
    let broca_mason = render_mason("broca");
    assert!(host_mason.contains("sidekick({tasks"));
    assert!(host_mason.contains("`background: true` returns a handle"));
    assert!(host_mason.contains("notice naming it"));
    assert!(broca_mason.contains("sidekick({tasks})"));
    assert!(!broca_mason.contains("background: true"));
    assert!(!broca_mason.contains("background?"));
    for sidekick in [host_mason.as_str(), broca_mason.as_str()] {
        // What sidekick can and cannot do, and how its citations are checked.
        // These pin the facts the guidance must state, not its sentences.
        assert!(sidekick.contains("one to six"));
        assert!(sidekick.contains("cannot query"));
        assert!(sidekick.contains("run commands, builds or tests"));
        assert!(sidekick.contains("edit anything"));
        assert!(sidekick.contains("read git history and web pages"));
        assert!(sidekick.contains("checked against the lines sidekick actually read"));
    }
}
