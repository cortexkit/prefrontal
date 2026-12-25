use crate::task_lifecycle::brief_validation::{
    ancestor_of_file_fence, at_base, bare_reference, classify, commit_resolves, documented_gate,
    git, inside_file_fence, is_path, planned_paths, read_base, source_identifier_resolves, tokens,
    validate, warning, BriefRefusal, DispatchReferenceContext, ReferenceKind,
};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

#[test]
fn brief_git_policy_isolates_repository_config_and_literal_paths() {
    const NAME: &str = concat!(
        module_path!(),
        "::brief_git_policy_isolates_repository_config_and_literal_paths"
    );
    let Some(root) = crate::git_policy::tests::probe_root(NAME) else {
        let checkout = crate::git_policy::tests::checkout();
        crate::git_policy::tests::run_poisoned(NAME, checkout.path());
        return;
    };
    assert!(at_base(&root, "HEAD", "tracked[1].rs"));
    assert!(!at_base(&root, "HEAD", "tracked*.rs"));
    assert!(!at_base(&root, "--name-only", "tracked[1].rs"));
    assert!(!commit_resolves(&root, "--batch"));
    assert!(source_identifier_resolves(
        &root,
        "HEAD",
        "PolicyNeedle",
        &ReferenceKind::Symbol
    ));
    assert!(!source_identifier_resolves(
        &root,
        "HEAD",
        "DocumentationOnlyNeedle",
        &ReferenceKind::Symbol
    ));
    let text = read_base(&root, "HEAD", "tracked[1].rs").unwrap();
    assert!(text.contains("PolicyNeedle"), "{text}");
    assert!(!root.join("external-ran").exists());
}

fn validate_dispatch(
    root: &Path,
    base: &str,
    brief: &str,
    fence: &[String],
) -> Result<Vec<String>, BriefRefusal> {
    crate::task_lifecycle::brief_validation::validate_dispatch(
        root,
        base,
        brief,
        fence,
        &DispatchReferenceContext::default(),
    )
}

/// Write the workspace manifest a crate-relative resolution reads, so a
/// fixture declares which directories are member crates.
fn commit_workspace(root: &Path, members: &[&str], exclude: &[&str]) {
    let list = |items: &[&str]| {
        items
            .iter()
            .map(|item| format!("\"{item}\""))
            .collect::<Vec<_>>()
            .join(", ")
    };
    let mut manifest = format!("[workspace]\nmembers = [{}]\n", list(members));
    if !exclude.is_empty() {
        manifest.push_str(&format!("exclude = [{}]\n", list(exclude)));
    }
    std::fs::write(root.join("Cargo.toml"), manifest).unwrap();
}

fn commit_fixture(root: &Path) {
    git(root, &["add", "."]).unwrap();
    git(
        root,
        &[
            "-c",
            "user.name=test",
            "-c",
            "user.email=test@example.com",
            "commit",
            "-m",
            "reference fixture",
        ],
    )
    .unwrap();
}
fn repo() -> std::path::PathBuf {
    let path = prefrontal_core_store::scratch_root().join(format!(
        "brief-validation-{}-{}",
        std::process::id(),
        rand_core::OsRng.next_u64()
    ));
    std::fs::create_dir_all(&path).unwrap();
    git(&path, &["init"]).unwrap();
    std::fs::write(
        path.join("STRUCTURE.md"),
        "# Required gates\nRun `bash scripts/local-gates.sh --e2e`\n",
    )
    .unwrap();
    git(&path, &["add", "."]).unwrap();
    git(
        &path,
        &[
            "-c",
            "user.name=test",
            "-c",
            "user.email=test@example.com",
            "commit",
            "-m",
            "fixture",
        ],
    )
    .unwrap();
    path
}
use rand_core::RngCore;
#[test]
fn brief_package_local_script_and_bare_test_resolve_with_location_notes() {
    let root = repo();
    let package = root.join("packages/opencode-plugin");
    std::fs::create_dir_all(package.join("scripts")).unwrap();
    std::fs::create_dir_all(package.join("src/tests")).unwrap();
    std::fs::write(package.join("scripts/build-tool-schemas.ts"), "export {};").unwrap();
    std::fs::write(
        package.join("src/tests/subc-tool-schemas-fresh.test.ts"),
        "export {};",
    )
    .unwrap();
    git(&root, &["add", "."]).unwrap();
    git(
        &root,
        &[
            "-c",
            "user.name=test",
            "-c",
            "user.email=test@example.com",
            "commit",
            "-m",
            "nested scripts",
        ],
    )
    .unwrap();
    let notes = validate(&root, "HEAD", "Inside packages/opencode-plugin run `bun scripts/build-tool-schemas.ts`. Read `subc-tool-schemas-fresh.test.ts`.").unwrap();
    let rendered = warning(&notes);
    assert!(rendered.contains("scripts/build-tool-schemas.ts found at packages/opencode-plugin/scripts/build-tool-schemas.ts"));
    assert!(rendered.contains("subc-tool-schemas-fresh.test.ts found at packages/opencode-plugin/src/tests/subc-tool-schemas-fresh.test.ts"));
    assert!(!rendered.contains("paths absent"));
    assert!(validate(&root, "HEAD", "bun scripts/not-build-tool-schemas.ts").is_ok());
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn brief_location_notes_summarize_ambiguous_suffixes() {
    let root = repo();
    for directory in ["a/src", "b/src", "c/src", "d/tests", "e/tests"] {
        std::fs::create_dir_all(root.join(directory)).unwrap();
        for file in ["mod.rs", "check.sh"] {
            std::fs::write(root.join(directory).join(file), "").unwrap();
        }
    }
    commit_fixture(&root);
    for (reference, expected) in [
            (
                "mod.rs",
                "Brief location note: mod.rs matches 5 files; the brief doesn't say which.",
            ),
            (
                "tests/mod.rs",
                "Brief location note: tests/mod.rs matches d/tests/mod.rs and e/tests/mod.rs",
            ),
            (
                "src/mod.rs",
                "Brief location note: src/mod.rs matches a/src/mod.rs, b/src/mod.rs and c/src/mod.rs",
            ),
            (
                "check.sh",
                "Brief location note: check.sh matches 5 files; the brief doesn't say which.",
            ),
            (
                "tests/check.sh",
                "Brief location note: tests/check.sh matches d/tests/check.sh and e/tests/check.sh",
            ),
            (
                "src/check.sh",
                "Brief location note: src/check.sh matches a/src/check.sh, b/src/check.sh and c/src/check.sh",
            ),
        ] {
            let brief = if reference.ends_with(".sh") {
                format!("Run bash {reference}")
            } else {
                format!("Read `{reference}`")
            };
            assert_eq!(validate(&root, "HEAD", &brief).unwrap(), [expected]);
            assert_eq!(validate_dispatch(&root, "HEAD", &brief, &[]).unwrap(), [expected]);
        }
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn brief_outside_absolute_context_scripts_are_not_worker_gates() {
    let root = repo();
    let other = prefrontal_test_support::test_absolute_path!("/other/repository");
    let brief = format!(
        "Other repository ran `bun {other}/scripts/build-tool-schemas.ts`\n{other}/gates.sh"
    );
    assert!(validate(&root, "HEAD", &brief).unwrap().is_empty());
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn brief_external_checkout_references_are_not_worker_references() {
    let root = repo();
    let commons = prefrontal_test_support::test_absolute_path!("/home/example/projects/commons");
    let other = prefrontal_test_support::test_absolute_path!("/other/commons");
    for brief in [
            &format!("Read `git -C {commons} show aft/composition-digest:test-vectors/tool-provider-v1/composition-digest.json`."),
            &format!("Run `cd {other} && git show aft/composition-digest:test-vectors/tool-provider-v1/composition-digest.json`."),
            &format!("In {commons} read branch `aft/composition-digest` and `test-vectors/tool-provider-v1/composition-digest.json`."),
            &format!("Run `git -C {other} show refs/heads/missing:src/missing.rs`."),
            &format!("Run `cd {other} && bash scripts/external-gate.sh`."),
            "Run `git -C ../commons show aft/composition-digest:src/missing.rs`.",
            "Run `cd ../commons && git show aft/composition-digest:src/missing.rs`.",
        ] {
            let notes = validate(&root, "HEAD", brief).unwrap();
            assert!(notes.iter().all(|note| note.starts_with("Brief ref note:") && note.contains("does not resolve in this repository")), "{brief}: {notes:?}");
        }
    for brief in [
            &format!("Read `git -C {other} show aft/composition-digest:src/missing.rs`. Run `bash scripts/absent.sh`."),
            &format!("Read `git -C {other} show aft/composition-digest:src/missing.rs`; Run `bash scripts/absent.sh`."),
        ] {
            assert!(warning(&validate(&root, "HEAD", brief).unwrap()).contains("scripts/absent.sh is missing at the worker's base"));
        }
    let notes = validate(
        &root,
        "HEAD",
        &format!(
            "Read `git -C {other} show external/ref:src/file.rs`. Read branch `local/missing`."
        ),
    )
    .unwrap();
    assert_eq!(notes.len(), 2);
    for reference in ["external/ref", "local/missing"] {
        assert!(
            notes
                .iter()
                .any(|note| note
                    .contains(&format!("{reference} does not resolve in this repository")))
        );
    }
    let local = format!("`git -C {} show local/missing:src/file.rs`", root.display());
    assert_eq!(
            validate(&root, "HEAD", &local).unwrap(),
            ["Brief ref note: local/missing does not resolve in this repository at the worker base HEAD; if it names another repository, the worker needs that repository's path."]
        );
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn brief_missing_path_is_advisory_even_in_strict_mode() {
    let root = repo();
    assert_eq!(
        validate(&root, "HEAD", "Read `src/missing.rs`").unwrap(),
        ["src/missing.rs"]
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn brief_path_sentence_punctuation_is_not_part_of_the_path() {
    let root = repo();
    let head_tools = root.join("crates/prefrontal-core-module/src/head_tools");
    std::fs::create_dir_all(&head_tools).unwrap();
    std::fs::write(head_tools.join("mod.rs"), "").unwrap();
    std::fs::create_dir_all(root.join("src")).unwrap();
    std::fs::write(root.join("src/file.rs"), "").unwrap();
    commit_fixture(&root);
    let specimen = "Where is the head relay route opened for a provider in crates/prefrontal-core-module/src/head_tools? Give path:line.";
    assert_eq!(
        validate(&root, "HEAD", specimen).unwrap(),
        Vec::<String>::new()
    );
    assert_eq!(
        validate(&root, "HEAD", "Does src/missing.rs? exist").unwrap(),
        ["src/missing.rs"]
    );
    assert_eq!(
        validate(&root, "HEAD", "Read `src/missing.rs`?").unwrap(),
        ["src/missing.rs"]
    );
    assert_eq!(
        validate(&root, "HEAD", "Look at src/file.rs:42. Then src/gone.rs:7!").unwrap(),
        ["src/gone.rs"]
    );
    for (token, bare) in [
        ("file.rs:42.", "file.rs"),
        ("src/missing.rs?", "src/missing.rs"),
        ("(src/a.rs),", "src/a.rs"),
        ("src/a.rs\"!", "src/a.rs"),
        ("src/a.rs];", "src/a.rs"),
    ] {
        assert_eq!(bare_reference(token), bare, "{token}");
    }
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn brief_markdown_wrapped_paths_resolve_without_absent_warnings() {
    let root = repo();
    std::fs::create_dir_all(root.join("src")).unwrap();
    std::fs::write(root.join("src/lib.rs"), "").unwrap();
    std::fs::write(root.join("src/_internal_file.rs"), "").unwrap();
    commit_fixture(&root);
    for reference in [
        "**`src/lib.rs`**",
        "*src/lib.rs*",
        "__src/lib.rs__",
        "_`src/lib.rs`_",
        "***`src/lib.rs`***",
        "**`\"src/lib.rs\"`**",
        "[**`src/lib.rs`**]",
        "(\"**`src/lib.rs`**\"),",
        "[source](src/lib.rs)",
        "[source file](src/lib.rs)",
        "**[source](src/lib.rs)**",
        "[source](<src/lib.rs>)",
        "**`src/_internal_file.rs`**",
    ] {
        let brief = format!("Read {reference}.");
        let notes = validate(&root, "HEAD", &brief).unwrap();
        assert!(notes.is_empty(), "{reference}: {}", warning(&notes));
        assert!(
            validate_dispatch(&root, "HEAD", &brief, &[]).is_ok(),
            "{reference}"
        );
    }
    // One `src/*.rs` file lives at the repository root, so this glob
    // resolves there and earns a note naming that file; it no longer
    // refuses as an unknown glob.
    let glob = "Read `src/*.rs`.";
    assert_eq!(
        validate(&root, "HEAD", glob).unwrap(),
        ["Brief location note: src/*.rs found at src/_internal_file.rs"]
    );
    assert!(validate_dispatch(&root, "HEAD", glob, &[]).is_ok());
    for reference in [
        "**`src/missing.rs`**",
        "[source](src/missing.rs)",
        "[src/label.rs](src/missing.rs)",
    ] {
        assert_eq!(
            validate(&root, "HEAD", &format!("Read {reference}.")).unwrap(),
            ["src/missing.rs"],
            "{reference}"
        );
    }
    for specimen in ["missing.jcs", "missing.example", "src/missing.rs"] {
        let plain = format!("Read `{specimen}`.");
        let expected_notes = validate(&root, "HEAD", &plain).unwrap();
        let expected_dispatch =
            validate_dispatch(&root, "HEAD", &plain, &[]).map_err(|refusal| refusal.value());
        if specimen == "missing.example" {
            let notes = expected_dispatch.as_ref().unwrap();
            assert_eq!(notes.len(), 1, "{notes:?}");
            assert!(notes[0].contains(specimen), "{notes:?}");
        } else {
            assert!(expected_dispatch.is_err(), "{specimen}");
        }
        for reference in [
            format!("**`{specimen}`**"),
            format!("**`\"{specimen}\"`**"),
            format!("[label]({specimen})"),
        ] {
            let brief = format!("Read {reference}.");
            assert_eq!(
                validate(&root, "HEAD", &brief).unwrap(),
                expected_notes,
                "{reference}"
            );
            assert_eq!(
                validate_dispatch(&root, "HEAD", &brief, &[]).map_err(|refusal| refusal.value()),
                expected_dispatch,
                "{reference}"
            );
        }
    }
    assert_eq!(
        validate_dispatch(&root, "HEAD", "Read **`missing.jcs`**.", &[])
            .unwrap_err()
            .paths,
        ["missing.jcs"]
    );
    assert!(validate_dispatch(&root, "HEAD", "Read missing.example.", &[]).is_ok());
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn brief_existing_carried_inputs_are_not_reported_as_absent() {
    let root = repo();
    let existing_doc = ".cortexkit/internal-docs/reports/audit-2026-10-06/area-05-06.md";
    let existing_script = ".cortexkit/scripts/audit-helper.sh";
    let missing_doc = ".cortexkit/internal-docs/reports/audit-2026-10-06/revalidation/missing.md";
    for path in [existing_doc, existing_script] {
        let file = root.join(path);
        std::fs::create_dir_all(file.parent().unwrap()).unwrap();
        std::fs::write(file, "available at launch\n").unwrap();
    }
    let brief =
        format!("Read `{existing_doc}` and `{existing_script}`; also read `{missing_doc}`.");
    let warnings = validate(&root, "HEAD", &brief).unwrap();
    let rendered = warning(&warnings);
    assert!(rendered.contains(missing_doc), "{rendered}");
    assert!(!rendered.contains(existing_doc), "{rendered}");
    assert!(!rendered.contains(existing_script), "{rendered}");
    // A named directory under `.cortexkit/internal-docs/` or
    // `.cortexkit/scripts/` is copied whole into the worker, with or without
    // its trailing slash, so it is not absent for the worker either. The
    // validator checks a path without a file extension only when its first
    // segment is committed, so commit a file under `.cortexkit/` as real
    // checkouts have.
    std::fs::write(root.join(".cortexkit/WORKER.md"), "guide\n").unwrap();
    git(&root, &["add", ".cortexkit/WORKER.md"]).unwrap();
    git(
        &root,
        &[
            "-c",
            "user.name=test",
            "-c",
            "user.email=test@example.com",
            "commit",
            "-m",
            "guide",
        ],
    )
    .unwrap();
    let warnings = validate(
            &root,
            "HEAD",
            "Read `.cortexkit/internal-docs/reports/audit-2026-10-06/` and .cortexkit/internal-docs/reports/audit-2026-10-06, not .cortexkit/internal-docs/reports/absent/",
        )
        .unwrap();
    assert!(
        !warnings
            .iter()
            .any(|path| path.contains("audit-2026-10-06")),
        "{warnings:?}"
    );
    assert!(
        warnings.iter().any(|path| path.contains("reports/absent")),
        "{warnings:?}"
    );
    std::fs::remove_dir_all(root).unwrap();
}
#[test]
fn brief_new_catalog_file_and_conformance_case_warn_without_refusal() {
    let root = repo();
    let brief = "A new `test-vectors/tool-provider-v1/catalog-requests.json` with:\n**Conformance case `catalog_unknown_preset_refused`.**";
    let notes = validate(
        &root,
        "HEAD",
        &format!("{brief}\nRun `bash scripts/absent.sh`"),
    )
    .unwrap();
    assert!(notes.contains(&"test-vectors/tool-provider-v1/catalog-requests.json".to_owned()));
    assert!(warning(&notes).contains("scripts/absent.sh is missing at the worker's base"));
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn brief_missing_gate_is_advisory() {
    let root = repo();
    let notes = validate(&root, "HEAD", "Run `bash scripts/absent.sh`").unwrap();
    assert!(warning(&notes).contains("scripts/absent.sh is missing at the worker's base HEAD"));
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn brief_basal_new_gate_phrasings_launch_with_note() {
    let root = repo();
    for brief in [
        "Create a new script, `script/flows-rig.sh`.\nAcceptance:\n- `shellcheck script/flows-rig.sh`\n- `sh -n script/flows-rig.sh`",
        "Create a new shell script named `flows-rig.sh` in the `script` directory (it does not exist yet).\nAcceptance:\n- `shellcheck script/flows-rig.sh`\n- `sh -n script/flows-rig.sh`",
    ] {
        let notes = validate(&root, "HEAD", brief).unwrap();
        assert!(warning(&notes).contains("script/flows-rig.sh is missing at the worker's base HEAD"), "{brief}: {notes:?}");
    }
    std::fs::remove_dir_all(root).unwrap();
}
#[test]
fn brief_rust_repo_without_template_gate_uses_own_gates() {
    let root = repo();
    std::fs::create_dir(root.join("scripts")).unwrap();
    std::fs::write(root.join("scripts/local-gates.sh"), "exit 0").unwrap();
    std::fs::write(root.join("Cargo.toml"), "[workspace]\n").unwrap();
    git(&root, &["add", "."]).unwrap();
    git(
        &root,
        &[
            "-c",
            "user.name=test",
            "-c",
            "user.email=test@example.com",
            "commit",
            "-m",
            "rust gates",
        ],
    )
    .unwrap();
    let gate = documented_gate(&root, "HEAD");
    assert!(gate.contains("scripts/local-gates.sh --e2e"));
    assert!(!gate.contains("rust-test-gate.sh"));
    assert!(validate(&root, "HEAD", &gate).is_ok());
    std::fs::remove_dir_all(root).unwrap();
}
#[test]
fn brief_gate_heading_named_gates_wins_over_package_scripts() {
    // callosum's STRUCTURE.md titles the section "## Gates" and also carries a
    // package.json; the documented section must win over generic npm scripts.
    let root = repo();
    std::fs::write(
            root.join("STRUCTURE.md"),
            "# Structure\n\n## Gates\n\n`scripts/local-gates.sh [--e2e]` before any push\n\n## Other\nx\n",
        )
        .unwrap();
    std::fs::write(
        root.join("package.json"),
        r#"{"scripts":{"test":"vitest","typecheck":"tsc"}}"#,
    )
    .unwrap();
    git(&root, &["add", "."]).unwrap();
    git(
        &root,
        &[
            "-c",
            "user.name=test",
            "-c",
            "user.email=test@example.com",
            "commit",
            "-m",
            "gates heading",
        ],
    )
    .unwrap();
    assert_eq!(
        documented_gate(&root, "HEAD"),
        "`scripts/local-gates.sh [--e2e]` before any push"
    );
    std::fs::remove_dir_all(root).unwrap();
}
#[test]
fn brief_gate_comes_from_the_worker_guide_when_present() {
    // repo() commits a STRUCTURE.md "Required gates" section; the worker guide's own
    // gate section, including its subheadings, must replace it.
    let root = repo();
    assert_eq!(
        documented_gate(&root, "HEAD"),
        "Run `bash scripts/local-gates.sh --e2e`"
    );
    std::fs::create_dir(root.join(".cortexkit")).unwrap();
    std::fs::write(
            root.join(".cortexkit/WORKER.md"),
            "# Worker guide\n\n## Gates\n### Lint\n- `bun run lint`\n### Tests\n- `cargo nextest run -p core`\n\n## Commands to avoid\n- `npx biome`\n",
        )
        .unwrap();
    git(&root, &["add", "."]).unwrap();
    git(
        &root,
        &[
            "-c",
            "user.name=test",
            "-c",
            "user.email=test@example.com",
            "commit",
            "-m",
            "worker guide",
        ],
    )
    .unwrap();
    assert_eq!(
        documented_gate(&root, "HEAD"),
        "### Lint\n- `bun run lint`\n### Tests\n- `cargo nextest run -p core`"
    );
    // An earlier base without the guide still reads STRUCTURE.md.
    assert_eq!(
        documented_gate(&root, "HEAD~1"),
        "Run `bash scripts/local-gates.sh --e2e`"
    );
    std::fs::remove_dir_all(root).unwrap();
}
#[test]
fn brief_package_gate_does_not_instruct_release_or_deploy() {
    let root = repo();
    git(&root, &["rm", "STRUCTURE.md"]).unwrap();
    std::fs::write(root.join("package.json"), r#"{"scripts":{"test":"vitest","deploy":"publish-production","release":"publish-package"}}"#).unwrap();
    git(&root, &["add", "."]).unwrap();
    git(
        &root,
        &[
            "-c",
            "user.name=test",
            "-c",
            "user.email=test@example.com",
            "commit",
            "-m",
            "package gates",
        ],
    )
    .unwrap();
    assert_eq!(documented_gate(&root, "HEAD"), "npm run test");
    std::fs::remove_dir_all(root).unwrap();
}
#[test]
fn brief_create_file_and_example_output_pass() {
    let root = repo();
    assert!(validate(
        &root,
        "HEAD",
        "Create this file: `src/new.rs`\nExample output:\n```text\nsrc/output.json\n```"
    )
    .is_ok());
    assert!(validate(&root, "HEAD", "New files:\n- src/another.rs\n").is_ok());
    assert!(validate(&root, "HEAD", "`src/next.rs` (new file)").is_ok());
    assert!(validate(&root, "HEAD", "For example `bash scripts/x.sh`").is_ok());
    std::fs::remove_dir_all(root).unwrap();
}
#[test]
fn brief_explicit_task_ref_and_prose_branch_warn() {
    let root = repo();
    let notes = validate(&root, "HEAD", "Read branch `alfonso/task/unknown`").unwrap();
    assert_eq!(notes.len(), 1);
    assert!(notes[0].contains("alfonso/task/unknown does not resolve in this repository"));
    assert_eq!(
            validate(&root, "HEAD", "Read branch `unknown-feature`")
                .unwrap(),
            ["Brief ref note: unknown-feature does not resolve in this repository at the worker base HEAD; if it names another repository, the worker needs that repository's path."]
        );
    // Prose after "branch" is not a ref name.
    for prose in [
        "One more piece on the same branch, because it's the same code",
        "Stay on the same branch. It touches the same code",
        "Work on this branch because it holds the fix",
        "- One branch. `scripts/local-gates.sh --e2e` passes",
        "One branch. The repo's gate passes",
        "Read branch unknown-feature before editing",
        "the Failed branch (around line 120 of crates/example-core/src/proxy.rs)",
        "the Failed branch `proxy.rs` handles it",
        "show each red when its rule is removed, then restore and show green: all pass",
        "show tool.call/tool.withdraw replies",
    ] {
        assert!(validate(&root, "HEAD", prose).is_ok(), "{prose}");
    }
    std::fs::remove_dir_all(root).unwrap();
}
#[test]
fn brief_show_in_prose_is_not_a_revision() {
    let root = repo();
    for prose in [
            "- Mutation: remove the salt from the ingredient set and show the `soup-without-salt` case failing by name; restore.",
            "- Mutation: remove the salt from the ingredient set and show `soup-without-salt` failing by name; restore.",
            "The first draft of this recipe card had one quoted example where a backticked letter `x` followed the word show `x`.",
            "Also shorten the git recipe: the last slide may show a photo of the soup, and the first one needs only the plain English word command as its title.",
            "bash status: `killing`",
            "Mention `git` and show `command` in separate spans.",
            r#"Menu change for part 1. This is the third time the recipe printer refused a card over one plain word. The soup card just failed on a backticked timer value (`boiling`) in a cooking step, and two drafts of this note failed on their own wording. Stop guessing dish names from prose entirely. A missing dish is an ERROR only when it's unambiguous: a full name under the git menu folder, a line under the soup list (the two prefixes the current printer already treats as certain, with something after the prefix), or the dish after the word show inside a backticked git command code span. Every other unknown word, including backticked words after the keywords the printer checks today, becomes a pencil note in the margin, never an error. Add as tests: the soup card (timer: `boiling` after a colon), the salad card with show `x`, the cards from your list, and this note's own text, which must pass. Everything else on the menu stays as is, including the spare-page fix for both the breakfast card and the dinner card."#,
            "`git status`; show command in prose.",
        ] {
            assert!(validate(&root, "HEAD", prose).unwrap().is_empty(), "{prose}");
        }
    let placeholder = validate(
        &root,
        "HEAD",
        "A real revision appears in `git show <rev>:<path>`.",
    )
    .unwrap();
    assert!(placeholder.iter().any(|note| note.contains("placeholder")));
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn brief_wrapped_system_reminder_tags_are_not_reference_candidates() {
    let root = repo();
    let notes = validate(
        &root,
        "HEAD",
        "<system-reminder>\nCheck the files.\n</system-reminder>",
    )
    .unwrap();
    assert!(
        notes
            .iter()
            .all(|note| !note.starts_with("Brief ref note:")),
        "{notes:?}"
    );
    let placeholder = validate(&root, "HEAD", "Inspect `git show <rev>:<path>`.").unwrap();
    assert!(placeholder.iter().any(|note| note.contains("placeholder")));
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn brief_prose_ref_candidates_are_advisory() {
    let root = repo();
    for (brief, count) in [
        ("Read branch `killing`", 1),
        ("Read ref `unknown-feature`", 1),
        ("Read branch unknown/ref", 1),
        ("bg_x (branch alfonso/task/bg_x-example-checkout)", 1),
        ("refs/heads/missing, alfonso/task/missing", 2),
        ("`alfonso/task/bg_x-example-checkout`.", 1),
        ("refs/alfonso/accepted/", 0),
        ("`refs/`", 0),
        ("`alfonso/task/`", 0),
    ] {
        let notes = validate(&root, "HEAD", brief).unwrap();
        assert_eq!(notes.len(), count, "{brief}: {notes:?}");
        assert!(
            notes.iter().all(|note| note.starts_with("Brief ref note:")
                && note.contains("does not resolve in this repository")
                && note.contains("the worker needs that repository's path")),
            "{brief}: {notes:?}"
        );
    }
    for placeholder in ["alfonso/task/<bg-id>", "alfonso/task/bg_…-users"] {
        let notes = validate(&root, "HEAD", placeholder).unwrap();
        assert!(
            notes.iter().any(|note| note.contains("placeholder")),
            "{placeholder}: {notes:?}"
        );
    }
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn brief_versioned_labels_are_not_git_refs() {
    let root = repo();
    for label in [
        "engram/wrapper-put/v1",
        "engram/v1/index-piece",
        "engram-hub-cuts/v1",
        "ck-catalog-consumer-persona/v1",
        "tool-provider/v1",
    ] {
        for brief in [
            format!("Use the domain label `{label}`."),
            format!("Describe `STRUCTURE.md` at `{label}`."),
        ] {
            let notes = validate_dispatch(&root, "HEAD", &brief, &[])
                .unwrap_or_else(|refusal| panic!("{brief}: {refusal:?}"));
            assert!(notes.is_empty(), "{brief}: {notes:?}");
        }
    }
    for brief in [
        "Stay on this branch. `engram-hub-cuts/v1` is the signing domain.",
        "Merge the contract `tool-provider/v1` with the operator guide.",
    ] {
        let notes = validate_dispatch(&root, "HEAD", brief, &[]).unwrap();
        assert!(notes.is_empty(), "{brief}: {notes:?}");
    }
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn brief_scoped_package_names_are_not_git_refs() {
    let root = repo();
    // An npm scoped package name is catalog prose, even after a word such as
    // "base", "merge" or "commit" that otherwise introduces a slash ref.
    let mut failures = Vec::new();
    for brief in [
        "Use the catalog package @cortexkit/persona-base.",
        "Use the catalog package `@cortexkit/persona-base`.",
        "Use the persona base @cortexkit/persona-base.",
        "Use the persona base `@cortexkit/persona-base`.",
        "Pin the persona base `@cortexkit/persona-base@1.4.0`.",
        "Pin the persona base @cortexkit/persona-base@1.4.0 in the catalog.",
        "Pin the persona base `@cortexkit/persona-base` 1.4.0.",
        "Pin the persona base @cortexkit/persona-base 1.4.0 in the catalog.",
        "Merge `@cortexkit/persona-base` into the catalog.",
        "Read the commit `@cortexkit/persona-base` notes.",
        "Read the branch @cortexkit/persona-base notes.",
    ] {
        let notes = validate(&root, "HEAD", brief).unwrap();
        if !ref_notes(&notes).is_empty() {
            failures.push(format!("validate {brief}: {notes:?}"));
        }
        if let Err(refusal) = validate_dispatch(&root, "HEAD", brief, &[]) {
            failures.push(format!("dispatch {brief}: {:?}", refusal.refs));
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
    // Without the leading `@` scope the same words still name a slash ref.
    let refusal = validate_dispatch(
        &root,
        "HEAD",
        "Use the persona base `cortexkit/persona-base`.",
        &[],
    )
    .unwrap_err();
    assert_eq!(refusal.refs, ["cortexkit/persona-base"]);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn dispatch_format_version_tag_literals_do_not_hold_or_warn() {
    let root = repo();
    let brief = r"Keep the file format tag `ck-recovery-export/v1\n` in exports.
Keep the file format tag `ck-recovery-wrap/v1\n` in wrapped records.
Read the protocol tag `ck-recovery-wrap/v1.2`.";
    let notes = validate_dispatch(&root, "HEAD", brief, &[]).unwrap();
    assert!(notes.is_empty(), "{notes:?}");
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn dispatch_format_version_tag_keeps_other_labels_unremarkable() {
    let root = repo();
    let brief = "Use agent ID `prefrontal-agent/3` and catalog format `ck-catalog-v1`.";
    let notes = validate_dispatch(&root, "HEAD", brief, &[]).unwrap();
    assert!(notes.is_empty(), "{notes:?}");
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn dispatch_format_version_tag_exemption_does_not_hide_missing_refs() {
    let root = repo();
    for (brief, reference) in [
        (
            "Use branch `feature/does-not-exist`.",
            "feature/does-not-exist",
        ),
        ("Compare with `origin/feature-x`.", "origin/feature-x"),
        ("Run `git show main~3`.", "main~3"),
        (
            "Use commit `0123456789abcdef0123456789abcdef01234567`.",
            "0123456789abcdef0123456789abcdef01234567",
        ),
        ("Run `git show recovery/v1`.", "recovery/v1"),
        ("Read `worker@recovery/v1:STRUCTURE.md`.", "recovery/v1"),
        (
            "Use the format tag `formats/recovery/v1`.",
            "formats/recovery/v1",
        ),
        ("Use the format tag `recovery/v1.2.3`.", "recovery/v1.2.3"),
        ("Use the format tag `recovery/v1beta`.", "recovery/v1beta"),
    ] {
        let refusal = validate_dispatch(&root, "HEAD", brief, &[]).expect_err(brief);
        assert_eq!(refusal.code, "brief_references_missing", "{brief}");
        assert_eq!(refusal.refs, [reference], "{brief}");
    }
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn dispatch_format_version_tag_that_names_a_ref_still_resolves() {
    let workspace = repo();
    let worker = nested_repo(&workspace, "worker");
    let dependency = nested_repo(&workspace, "dependency");
    let reference = "fixture-versioned-format/v1";
    let output = crate::git_policy::internal_command(&dependency, std::ffi::OsStr::new("git"))
        .args(["tag", reference])
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    assert!(!commit_resolves(&worker, reference));

    let brief = format!("Keep the format tag `{reference}`.");
    let notes = validate_dispatch(&worker, "HEAD", &brief, &[]).unwrap();
    assert_eq!(
        notes,
        [format!(
            "Brief commit note: {reference} found in {}",
            dependency.display()
        )]
    );
    std::fs::remove_dir_all(workspace).unwrap();
}

#[test]
fn brief_marked_slash_refs_still_get_checked() {
    let root = repo();
    let output = crate::git_policy::internal_command(&root, std::ffi::OsStr::new("git"))
        .args(["remote", "add", "team-fork", "."])
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    for (brief, reference) in [
        ("Compare with `origin/feature/v2`.", "origin/feature/v2"),
        (
            "Compare with `team-fork/feature/v2`.",
            "team-fork/feature/v2",
        ),
        ("Compare with the branch `release/v3`.", "release/v3"),
        ("Compare with the ref `release/v3`.", "release/v3"),
        ("Compare with the tag `release/v3`.", "release/v3"),
        ("Compare with commit `release/v3`.", "release/v3"),
        ("Use base `release/v3`.", "release/v3"),
        ("Merge `release/v3`.", "release/v3"),
        ("Rebase onto `release/v3`.", "release/v3"),
        ("Cherry-pick `release/v3`.", "release/v3"),
        ("Checkout `release/v3`.", "release/v3"),
        ("Settle onto `release/v3`.", "release/v3"),
    ] {
        let notes = validate(&root, "HEAD", brief).unwrap();
        assert_eq!(notes.len(), 1, "{brief}: {notes:?}");
        assert!(notes[0].starts_with(&format!("Brief ref note: {reference} ")));
        let refusal = validate_dispatch(&root, "HEAD", brief, &[]).unwrap_err();
        assert_eq!(refusal.refs, [reference], "{brief}");
    }
    // Evidence syntax also recognizes configured remotes, even before fetch.
    let refusal = validate_dispatch(
        &root,
        "HEAD",
        "Compare `STRUCTURE.md` at `team-fork/feature/v2`.",
        &[],
    )
    .unwrap_err();
    assert_eq!(refusal.refs, ["team-fork/feature/v2"]);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn brief_git_show_missing_revision_warns() {
    let root = repo();
    for (command, reference) in [
        (
            "Read `git show missing-revision:src/lib.rs` before editing",
            "missing-revision",
        ),
        (
            "```sh\ngit show missing-revision:src/lib.rs\n```",
            "missing-revision",
        ),
        (
            "Read `git show deadbeef1:src/lib.rs` before editing",
            "deadbeef1",
        ),
    ] {
        let notes = validate(&root, "HEAD", command).unwrap();
        assert_eq!(
            notes
                .iter()
                .filter(|note| note.starts_with("Brief ref note:"))
                .count(),
            1
        );
        assert!(
            notes
                .iter()
                .any(|note| note
                    .contains(&format!("{reference} does not resolve in this repository")))
        );
    }
    assert!(validate(&root, "HEAD", "Read `git show HEAD:STRUCTURE.md`")
        .unwrap()
        .is_empty());
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn brief_git_command_options_are_not_ref_candidates() {
    let root = repo();
    for brief in [
        "Run `git log --oneline -1` to see the tip.",
        "```sh\ngit log --oneline -1\n```",
    ] {
        let notes = validate(&root, "HEAD", brief).unwrap();
        assert!(
            notes
                .iter()
                .all(|note| !note.starts_with("Brief ref note:")),
            "{brief}: {notes:?}"
        );
    }
    assert!(validate_dispatch(&root, "HEAD", "Run `git log --oneline -1`.", &[]).is_ok());
    // A revision-looking argument after the options still gets its note.
    let notes = validate(
        &root,
        "HEAD",
        "Run `git log --oneline -1 missing-revision`.",
    )
    .unwrap();
    assert_eq!(
            notes,
            ["Brief ref note: missing-revision does not resolve in this repository at the worker base HEAD; if it names another repository, the worker needs that repository's path."]
        );
    let refusal = validate_dispatch(
        &root,
        "HEAD",
        "Run `git log --oneline -1 missing-revision`.",
        &[],
    )
    .unwrap_err();
    assert_eq!(refusal.refs, ["missing-revision"]);
    std::fs::remove_dir_all(root).unwrap();
}

fn ref_notes(notes: &[String]) -> Vec<&str> {
    notes
        .iter()
        .filter(|note| note.starts_with("Brief ref note:"))
        .map(String::as_str)
        .collect()
}

fn missing_ref_note(reference: &str) -> String {
    format!("Brief ref note: {reference} does not resolve in this repository at the worker base HEAD; if it names another repository, the worker needs that repository's path.")
}

#[test]
fn brief_shell_separator_ends_the_git_command() {
    let root = repo();
    for brief in [
        "Run `git log --oneline | head -5`.",
        "Run `git log --oneline || tail missing-tail`.",
        "Run `git show HEAD > out-file`.",
        "Run `git show HEAD >> out-file`.",
        "Run `git show HEAD && echo done-marker`.",
        "Run `git show HEAD & wait-marker`.",
        "Run `git log -1 < input-file`.",
        "Run `git log -1 ; echo done-marker`.",
        "Run `git log -1; echo done-marker`.",
    ] {
        let notes = validate(&root, "HEAD", brief).unwrap();
        assert!(ref_notes(&notes).is_empty(), "{brief}: {notes:?}");
        assert!(
            validate_dispatch(&root, "HEAD", brief, &[]).is_ok(),
            "{brief}"
        );
    }
    // A git command after the separator is checked on its own.
    let brief = "Run `git log -1; git show missing-revision`.";
    assert_eq!(
        validate(&root, "HEAD", brief).unwrap(),
        [missing_ref_note("missing-revision")]
    );
    let refusal = validate_dispatch(&root, "HEAD", brief, &[]).unwrap_err();
    assert_eq!(refusal.refs, ["missing-revision"]);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn brief_arguments_after_double_dash_are_paths_not_refs() {
    let root = repo();
    for brief in [
        "Run `git diff HEAD -- src/lib.rs`.",
        "Run `git log -- crates/foo/src/lib.rs`.",
        "Run `git log -- deadbeef1`.",
    ] {
        let notes = validate(&root, "HEAD", brief).unwrap();
        assert!(ref_notes(&notes).is_empty(), "{brief}: {notes:?}");
    }
    // The path check alone still reports a missing file.
    assert_eq!(
        validate(&root, "HEAD", "Run `git diff HEAD -- src/lib.rs`.").unwrap(),
        ["src/lib.rs"]
    );
    let refusal =
        validate_dispatch(&root, "HEAD", "Run `git diff HEAD -- src/lib.rs`.", &[]).unwrap_err();
    assert!(refusal.refs.is_empty(), "{refusal:?}");
    assert_eq!(refusal.paths, ["src/lib.rs"]);
    // The revision before `--` is still checked.
    assert_eq!(
        ref_notes(
            &validate(
                &root,
                "HEAD",
                "Run `git diff missing-revision -- src/lib.rs`."
            )
            .unwrap()
        ),
        [missing_ref_note("missing-revision")]
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn brief_short_digit_runs_are_counts_not_refs() {
    let root = repo();
    for brief in [
        "Run `git log -n 5`.",
        "Run `git show 42`.",
        "Run `git log --max-count 123456`.",
    ] {
        let notes = validate(&root, "HEAD", brief).unwrap();
        assert!(ref_notes(&notes).is_empty(), "{brief}: {notes:?}");
        assert!(
            validate_dispatch(&root, "HEAD", brief, &[]).is_ok(),
            "{brief}"
        );
    }
    // Seven digits can be an abbreviated SHA.
    assert_eq!(
        validate(&root, "HEAD", "Run `git show 1234567`.").unwrap(),
        [missing_ref_note("1234567")]
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn brief_placeholders_drop_trailing_prose_punctuation() {
    let root = repo();
    for brief in [
        "Run `git log --oneline -1` against <sha>; then stop.",
        "Run it against <sha>, then stop.",
        "Run it against <sha>.",
        "Run it against <sha>: then stop.",
        "Run it against (<sha>) then stop.",
    ] {
        assert_eq!(
            validate(&root, "HEAD", brief).unwrap(),
            ["Brief ref note: <sha> is a placeholder, not a Git ref"],
            "{brief}"
        );
    }
    // A bare shell redirection is not a placeholder.
    let brief = "A shell separator (`|`, `||`, `;`, `&&`, `&`, `>`, `<`) ends the command.";
    assert!(validate(&root, "HEAD", brief).unwrap().is_empty());
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn brief_range_sides_are_checked_separately() {
    let root = repo();
    for (brief, missing) in [
        ("Run `git diff missing-base...HEAD`.", vec!["missing-base"]),
        ("Run `git log HEAD..missing-tip`.", vec!["missing-tip"]),
        (
            "Run `git log missing-base..missing-tip`.",
            vec!["missing-base", "missing-tip"],
        ),
        ("Run `git log ..missing-tip`.", vec!["missing-tip"]),
        ("Run `git diff ...HEAD`.", vec![]),
        ("Run `git log HEAD..HEAD`.", vec![]),
        ("Compare 1234567..HEAD.", vec!["1234567"]),
    ] {
        let notes = validate(&root, "HEAD", brief).unwrap();
        let expected: Vec<_> = missing.iter().map(|side| missing_ref_note(side)).collect();
        assert_eq!(ref_notes(&notes), expected, "{brief}");
    }
    let refusal = validate_dispatch(
        &root,
        "HEAD",
        "Run `git log missing-base..missing-tip`.",
        &[],
    )
    .unwrap_err();
    assert_eq!(refusal.refs, ["missing-base", "missing-tip"]);
    assert!(validate_dispatch(&root, "HEAD", "Run `git diff ...HEAD`.", &[]).is_ok());
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn brief_existing_checkout_path_is_not_a_ref() {
    let root = repo();
    for brief in [
        "Run `git diff HEAD STRUCTURE.md`.",
        "Run `git diff HEAD -- STRUCTURE.md`.",
        "Run `git log STRUCTURE.md`.",
    ] {
        assert!(
            validate(&root, "HEAD", brief).unwrap().is_empty(),
            "{brief}"
        );
        assert!(
            validate_dispatch(&root, "HEAD", brief, &[]).is_ok(),
            "{brief}"
        );
    }
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn brief_invalid_base_refuses() {
    let root = repo();
    let refusal = validate(&root, "missing-base", "Read deadbeef1").unwrap_err();
    assert_eq!(refusal.refs, ["missing-base"]);
    assert!(refusal.suggestion.contains("Select a base commit"));
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn dispatch_brief_inside_own_fence_is_creatable() {
    let root = repo();
    let brief = "Read `crates/new-crate/src/lib.rs`.";
    for fence in [
        "crates/new-crate/",
        "crates/new-crate/**",
        "crates/new-crate/src/lib.rs",
        "./crates/new-crate/",
    ] {
        assert!(
            validate_dispatch(&root, "HEAD", brief, &[fence.into()])
                .unwrap()
                .is_empty(),
            "{fence}"
        );
    }
    assert_eq!(
        validate(&root, "HEAD", brief).unwrap(),
        ["crates/new-crate/src/lib.rs"]
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn dispatch_brief_fence_root_and_own_ancestors_are_creatable() {
    let root = repo();
    std::fs::create_dir_all(root.join("crates")).unwrap();
    std::fs::write(root.join("crates/context.rs"), "// committed context\n").unwrap();
    commit_fixture(&root);

    let fence = vec!["crates/example-runner-winagent/**".into()];
    let specimen = validate_dispatch(
        &root,
        "HEAD",
        "Acceptance criteria name the crate path `crates/example-runner-winagent`.",
        &fence,
    );
    assert!(specimen.is_ok(), "specimen: {specimen:?}");

    let parent = validate_dispatch(
        &root,
        "HEAD",
        "The parent directory is `crates/example-runner-winagent`.",
        &["crates/example-runner-winagent/src/**".into()],
    );
    assert!(parent.is_ok(), "parent of a fenced output: {parent:?}");

    assert!(inside_file_fence(
        "crates/example-runner-winagent",
        &["crates/example-runner-winagent/**".into()]
    ));
    assert!(!inside_file_fence(
        "crates",
        &["crates/example-runner-winagent/**".into()]
    ));
    assert!(inside_file_fence(
        "crates/example-runner-winagent",
        &["crates/example-runner-winagent/Cargo.toml".into()]
    ));
    assert!(inside_file_fence(
        "crates/example-runner-winagent/src",
        &["crates/example-runner-winagent/src/*.rs".into()]
    ));
    assert!(!inside_file_fence(
        "crates/example-runner-",
        &["crates/example-runner-*/*.rs".into()]
    ));
    assert!(ancestor_of_file_fence(
        "crates/new/",
        &["crates/new/deep/file.rs".into()]
    ));
    assert!(ancestor_of_file_fence(
        "crates/new",
        &["crates/new/deep/*.rs".into()]
    ));
    assert!(!ancestor_of_file_fence(
        "crates/new-extra",
        &["crates/new/deep/".into()]
    ));
    assert!(!ancestor_of_file_fence(
        "crates/example-runner-",
        &["crates/example-runner-*/*.rs".into()]
    ));
    assert!(!ancestor_of_file_fence(
        "../crates",
        &["../crates/new/".into()]
    ));
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn dispatch_directory_fence_tail_admits_short_path_only_at_slash_boundary() {
    // A short path inside a fenced directory the brief names in full: the
    // fence entry `crates/aft/src/rich_ui/` owns `rich_ui/schema.rs`.
    for fence in ["crates/aft/src/rich_ui/", "crates/aft/src/rich_ui/**"] {
        assert!(
            inside_file_fence("rich_ui/schema.rs", &[fence.into()]),
            "{fence}"
        );
    }
    // The tail must start at a slash boundary, not mid-segment.
    assert!(!inside_file_fence(
        "rich_ui/schema.rs",
        &["crates/xrich_ui/".into()]
    ));
    // Two fenced directories could own the short path, so it stays unresolved.
    assert!(!inside_file_fence(
        "rich_ui/schema.rs",
        &["crates/a/rich_ui/".into(), "crates/b/rich_ui/".into()]
    ));
    // A bare file name has no directory part to match a directory fence.
    assert!(!inside_file_fence(
        "schema.rs",
        &["crates/aft/src/rich_ui/".into()]
    ));
    // A fenced file inside a fenced directory is one owner, not two.
    assert!(inside_file_fence(
        "rich_ui/schema.rs",
        &[
            "crates/aft/src/rich_ui/".into(),
            "crates/aft/src/rich_ui/schema.rs".into()
        ]
    ));
    // The full-path and file-suffix rules keep their behaviour.
    assert!(inside_file_fence(
        "crates/aft/src/rich_ui/schema.rs",
        &["crates/aft/src/rich_ui/".into()]
    ));
    assert!(inside_file_fence(
        "rich_ui/schema.rs",
        &["crates/aft/src/rich_ui/schema.rs".into()]
    ));
}

#[test]
fn dispatch_unique_short_suffix_resolves_against_fence_entries() {
    let root = repo();
    std::fs::create_dir_all(root.join("crates")).unwrap();
    std::fs::write(root.join("crates/context.rs"), "// committed context\n").unwrap();
    commit_fixture(&root);

    let result = validate_dispatch(
        &root,
        "HEAD",
        "The affected test is `tests/retry_quote.rs`.",
        &["crates/entorhinal-module/tests/retry_quote.rs".into()],
    );
    assert!(result.is_ok(), "suffix against fence: {result:?}");

    let ambiguous = validate_dispatch(
        &root,
        "HEAD",
        "The affected test is `tests/retry_quote.rs`.",
        &[
            "crates/entorhinal-module/tests/retry_quote.rs".into(),
            "crates/example-runner/tests/retry_quote.rs".into(),
        ],
    )
    .unwrap_err();
    assert_eq!(ambiguous.paths, ["tests/retry_quote.rs"]);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn dispatch_brief_short_path_inside_fenced_directory_is_not_drift() {
    let root = repo();
    std::fs::create_dir_all(root.join("crates/aft/src")).unwrap();
    std::fs::write(root.join("crates/aft/src/lib.rs"), "// committed context\n").unwrap();
    commit_fixture(&root);

    // The brief asks for `schema.rs` under `rich_ui/`, and the slice's
    // fence scopes that directory as `crates/aft/src/rich_ui/`.
    let fence = vec!["crates/aft/src/rich_ui/".into()];
    let brief = "Add the schema module in `rich_ui/schema.rs` with the carrier types.";
    let validation = validate_dispatch(&root, "HEAD", brief, &fence);
    assert!(
        validation.is_ok(),
        "a file the slice creates inside its own fence is not drift: {validation:?}"
    );
    let warning = warning(&validation.unwrap());
    assert!(!warning.contains("rich_ui/schema.rs"), "{warning}");

    // A sibling in the same directory the fence does not name still
    // refuses, so the check did not stop reporting drift altogether.
    let refusal = validate_dispatch(
        &root,
        "HEAD",
        "Add the sibling module in `rich_ui/model.rs`.",
        &["crates/aft/src/rich_ui/schema.rs".into()],
    )
    .unwrap_err();
    assert_eq!(refusal.paths, ["rich_ui/model.rs"]);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn dispatch_brief_fence_relative_future_output_is_not_drift() {
    let root = repo();
    std::fs::create_dir_all(root.join("crates/credentials-module/tests")).unwrap();
    std::fs::write(
        root.join("crates/credentials-module/tests/context.rs"),
        "// committed context\n",
    )
    .unwrap();
    commit_fixture(&root);

    let path = "tests/fixtures/module_secret_wire_contract.json";
    assert!(!at_base(&root, "HEAD", path));
    assert!(!at_base(
        &root,
        "HEAD",
        "crates/credentials-module/tests/fixtures/module_secret_wire_contract.json"
    ));
    for fence in ["crates/credentials-module/**", "crates/credentials-module/"] {
        let validation = validate_dispatch(
            &root,
            "HEAD",
            &format!("The contract fixture is `{path}`."),
            &[fence.into()],
        );
        assert!(validation.is_ok(), "{fence}: {validation:?}");
    }
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn dispatch_brief_fence_relative_join_outside_fence_is_held() {
    let root = repo();
    std::fs::create_dir_all(root.join("crates/credentials-module/tests")).unwrap();
    std::fs::write(
        root.join("crates/credentials-module/tests/context.rs"),
        "// committed context\n",
    )
    .unwrap();
    commit_fixture(&root);

    for fence in [
        "crates/credentials-module/*",
        "crates/credentials-module/tests/context.rs",
    ] {
        let refusal = validate_dispatch(
            &root,
            "HEAD",
            "The contract fixture is `tests/fixtures/module_secret_wire_contract.json`.",
            &[fence.into()],
        )
        .unwrap_err();
        assert_eq!(refusal.code, "brief_references_missing");
        assert_eq!(
            refusal.paths,
            ["tests/fixtures/module_secret_wire_contract.json"],
            "{fence}"
        );
    }
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn dispatch_brief_fence_relative_bare_filename_is_held() {
    let root = repo();
    std::fs::create_dir_all(root.join("crates/credentials-module/tests")).unwrap();
    std::fs::write(
        root.join("crates/credentials-module/tests/context.rs"),
        "// committed context\n",
    )
    .unwrap();
    commit_fixture(&root);

    let refusal = validate_dispatch(
        &root,
        "HEAD",
        "Read `README.md`.",
        &["crates/credentials-module/**".into()],
    )
    .unwrap_err();
    assert_eq!(refusal.code, "brief_references_missing");
    assert_eq!(refusal.paths, ["README.md"]);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn dispatch_brief_fence_relative_uncommitted_child_is_held() {
    let root = repo();
    std::fs::create_dir_all(root.join("crates/credentials-module/tests")).unwrap();
    std::fs::write(
        root.join("crates/credentials-module/tests/context.rs"),
        "// uncommitted context\n",
    )
    .unwrap();

    let refusal = validate_dispatch(
        &root,
        "HEAD",
        "The contract fixture is `tests/fixtures/module_secret_wire_contract.json`.",
        &["crates/credentials-module/**".into()],
    )
    .unwrap_err();
    assert_eq!(
        refusal.paths,
        ["tests/fixtures/module_secret_wire_contract.json"]
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn dispatch_brief_fence_relative_ambiguous_owners_are_held() {
    let root = repo();
    for directory in ["crates/credentials-module/tests", "crates/other/tests"] {
        std::fs::create_dir_all(root.join(directory)).unwrap();
        std::fs::write(root.join(directory).join("context.rs"), "// context\n").unwrap();
    }
    commit_fixture(&root);

    let refusal = validate_dispatch(
        &root,
        "HEAD",
        "The contract fixture is `tests/fixtures/module_secret_wire_contract.json`.",
        &[
            "crates/credentials-module/**".into(),
            "crates/other/**".into(),
        ],
    )
    .unwrap_err();
    assert_eq!(
        refusal.paths,
        ["tests/fixtures/module_secret_wire_contract.json"]
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn dispatch_brief_committed_suffix_keeps_both_locations_despite_fence() {
    let root = repo();
    for directory in [
        "crates/credentials-module/tests/fixtures",
        "crates/other/tests/fixtures",
    ] {
        std::fs::create_dir_all(root.join(directory)).unwrap();
        std::fs::write(
            root.join(directory)
                .join("module_secret_wire_contract.json"),
            "{}\n",
        )
        .unwrap();
    }
    commit_fixture(&root);

    let reference = "tests/fixtures/module_secret_wire_contract.json";
    let notes = validate_dispatch(
        &root,
        "HEAD",
        &format!("The contract fixture is `{reference}`."),
        &["crates/credentials-module/**".into()],
    )
    .unwrap();
    assert_eq!(
        notes,
        [format!("Brief location note: {reference} matches crates/credentials-module/{reference} and crates/other/{reference}")]
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn dispatch_numbered_design_note_prefixes_resolve_with_evidence() {
    let root = repo();
    for path in [
        "docs/design/009-genome-v2-layout.md",
        "docs/design/011-port-surface.md",
        "docs/design/genome-layout.md",
    ] {
        std::fs::create_dir_all(root.join(path).parent().unwrap()).unwrap();
        std::fs::write(root.join(path), "# Design note\n").unwrap();
    }
    commit_fixture(&root);

    let notes = validate_dispatch(
        &root,
        "HEAD",
        "The brief cites `docs/design/009`, `docs/design/011`, and `docs/design/gen`.",
        &[],
    )
    .unwrap();
    assert!(notes.iter().any(|note| note
            == "Brief path note: docs/design/009 resolved by directory-prefix-token-boundary to docs/design/009-genome-v2-layout.md"));
    assert!(notes.iter().any(|note| note
            == "Brief path note: docs/design/011 resolved by directory-prefix-token-boundary to docs/design/011-port-surface.md"));
    assert!(notes.iter().any(|note| note
            == "Brief path note: docs/design/gen resolved by unique-directory-prefix-at-least-three-characters to docs/design/genome-layout.md"));
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn dispatch_ambiguous_directory_prefix_refuses_and_names_candidates() {
    let root = repo();
    for path in [
        "docs/design/009-genome-v2-layout.md",
        "docs/design/009-genome-v3-layout.md",
    ] {
        std::fs::create_dir_all(root.join(path).parent().unwrap()).unwrap();
        std::fs::write(root.join(path), "# Design note\n").unwrap();
    }
    commit_fixture(&root);

    let refusal = validate_dispatch(&root, "HEAD", "Read `docs/design/009`.", &[]).unwrap_err();
    assert_eq!(refusal.paths, ["docs/design/009"]);
    let check = refusal.checks.join("; ");
    assert!(
        check.contains("ambiguous directory-prefix candidates"),
        "{check}"
    );
    assert!(
        check.contains("docs/design/009-genome-v2-layout.md"),
        "{check}"
    );
    assert!(
        check.contains("docs/design/009-genome-v3-layout.md"),
        "{check}"
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn dispatch_too_short_directory_prefix_does_not_resolve_digit_run() {
    let root = repo();
    let path = "docs/design/011-port-surface.md";
    std::fs::create_dir_all(root.join(path).parent().unwrap()).unwrap();
    std::fs::write(root.join(path), "# Design note\n").unwrap();
    commit_fixture(&root);

    let refusal = validate_dispatch(&root, "HEAD", "Read `docs/design/01`.", &[]).unwrap_err();
    assert_eq!(refusal.paths, ["docs/design/01"]);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn dispatch_expected_absent_directory_and_unique_shorthand_resolve() {
    let root = repo();
    let source = "crates/prefrontal-core-module/src/agent_facts/runtime.rs";
    std::fs::create_dir_all(root.join(source).parent().unwrap()).unwrap();
    std::fs::write(root.join(source), "// committed context\n").unwrap();
    git(&root, &["add", "."]).unwrap();
    git(
        &root,
        &[
            "-c",
            "user.name=test",
            "-c",
            "user.email=test@example.com",
            "commit",
            "-m",
            "context",
        ],
    )
    .unwrap();
    let fence = vec!["crates/prefrontal-core-module/flows/".into()];
    // Both forms of the new directory belong to the fence. The script it
    // will create is also a valid pre-dispatch check, not missing context.
    let directory = validate_dispatch(&root, "HEAD", "Read `crates/prefrontal-core-module/flows/` and `crates/prefrontal-core-module/flows`. Run `bash crates/prefrontal-core-module/flows/check.sh`.", &fence);
    let shorthand = validate_dispatch(&root, "HEAD", "Read `agent_facts/runtime.rs`.", &[]);
    assert!(
        directory.is_ok() && shorthand.is_ok(),
        "directory: {directory:?}; shorthand: {shorthand:?}"
    );
    assert!(shorthand
        .unwrap()
        .iter()
        .any(|note| note
            == &format!("Brief location note: agent_facts/runtime.rs found at {source}")));
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn dispatch_bare_file_names_resolve_against_committed_suffixes() {
    let root = repo();
    let unique = "crates/a/agent_facts/runtime.rs";
    for path in [
        "crates/a/agent_facts/manifest.rs",
        "crates/b/agent_facts/manifest.rs",
        unique,
    ] {
        std::fs::create_dir_all(root.join(path).parent().unwrap()).unwrap();
        std::fs::write(root.join(path), "// context\n").unwrap();
    }
    commit_fixture(&root);

    assert!(validate_dispatch(&root, "HEAD", "Read `manifest.rs`.", &[]).is_ok());
    assert_eq!(
        validate_dispatch(&root, "HEAD", "Read `runtime.rs`.", &[]).unwrap(),
        [format!("Brief location note: runtime.rs found at {unique}")]
    );
    let refusal = validate_dispatch(
        &root,
        "HEAD",
        "Read `manifest.rs` and `missing.rs`.",
        &["crates/created/".into()],
    )
    .unwrap_err();
    assert_eq!(refusal.code, "brief_references_missing");
    assert_eq!(refusal.paths, ["missing.rs"]);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn dispatch_campaign_sibling_fences_and_outputs_are_expected() {
    let root = repo();
    std::fs::create_dir_all(root.join("crates/existing")).unwrap();
    std::fs::write(root.join("crates/existing/lib.rs"), "// existing crate\n").unwrap();
    commit_fixture(&root);
    let context = DispatchReferenceContext {
        campaign_paths: BTreeMap::from([
            (
                "S3".into(),
                planned_paths(&["crates/example-runner-macagent/**".into()], ""),
            ),
            (
                "S4".into(),
                planned_paths(
                    &[],
                    r#"{"outputs":["crates/example-runner-macvm/","scripts/mac-check.sh"]}"#,
                ),
            ),
        ]),
        ..Default::default()
    };
    let brief = "Read `crates/example-runner-macagent` and `crates/example-runner-macvm/src/lib.rs`. Run `bash scripts/mac-check.sh`.";
    let notes = crate::task_lifecycle::brief_validation::validate_dispatch(
        &root,
        "HEAD",
        brief,
        &["src/own.rs".into()],
        &context,
    )
    .unwrap();
    for (path, slice) in [
        ("crates/example-runner-macagent", "S3"),
        ("crates/example-runner-macvm/src/lib.rs", "S4"),
        ("scripts/mac-check.sh", "S4"),
    ] {
        let expected = format!("{path} does not exist at this base yet: campaign slice {slice} creates it. It's listed for reference only; don't create or edit it unless your own fence includes it.");
        assert!(notes.contains(&expected), "{notes:?}");
        let rendered = warning(&notes);
        assert!(rendered.contains(&expected), "{rendered}");
        assert!(
            !rendered.contains("Brief validation warning:"),
            "{rendered}"
        );
    }
    let refusal = crate::task_lifecycle::brief_validation::validate_dispatch(&root, "HEAD", &format!("{brief}\nRead `crates/example-runner-macagent-extra/src/lib.rs` and `crates/unplanned/src/lib.rs`."), &[], &context).unwrap_err();
    assert_eq!(
        refusal.paths,
        [
            "crates/example-runner-macagent-extra/src/lib.rs",
            "crates/unplanned/src/lib.rs"
        ]
    );
    assert!(refusal.value()["offending"]["checks"]
        .as_array()
        .unwrap()
        .iter()
        .any(|note| note.as_str().unwrap().contains("campaign slice S3")));
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn dispatch_existing_directory_precedes_campaign_plans() {
    let root = repo();
    std::fs::create_dir_all(root.join("src/opencode2")).unwrap();
    for file in ["install.ts", "types.ts"] {
        std::fs::write(root.join("src/opencode2").join(file), "export {};\n").unwrap();
    }
    commit_fixture(&root);
    let base = git(&root, &["rev-parse", "HEAD"]).unwrap();
    std::fs::remove_dir_all(root.join("src/opencode2")).unwrap();
    let context = DispatchReferenceContext {
        campaign_paths: BTreeMap::from([
            ("s14".into(), vec!["src/opencode2/**".into()]),
            ("s15".into(), vec!["src/opencode2/".into()]),
        ]),
        ..Default::default()
    };
    for path in ["src/opencode2", "src/opencode2/", "./src/opencode2/"] {
        let notes = crate::task_lifecycle::brief_validation::validate_dispatch(
            &root,
            &base,
            &format!("Read `{path}`."),
            &["src/auth.ts".into()],
            &context,
        )
        .unwrap();
        assert!(
            notes
                .iter()
                .all(|note| note.starts_with("Brief location note:")),
            "{path}: {notes:?}"
        );
    }
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn dispatch_package_file_citations_are_external() {
    let root = repo();
    for citation in [
        "`@earendil-works/pi-ai@1.4.0 dist/utils/retry.js`",
        "`@earendil-works/pi-ai@1.4.0` `dist/utils/retry.js`",
        "@earendil-works/pi-ai@1.4.0 dist/utils/retry.js",
        "`pi-ai@1.4.0 dist/utils/retry.js`",
    ] {
        let notes = validate_dispatch(&root, "HEAD", &format!("Read {citation}."), &[]).unwrap();
        assert!(notes.is_empty(), "{citation}: {notes:?}");
    }
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn dispatch_package_citation_does_not_hide_missing_repository_paths() {
    let root = repo();
    for brief in [
        "Read `@earendil-works/pi-ai@1.4.0 dist/utils/retry.js` and `src/missing.ts`.",
        "Read `pi-ai@1.4.0 dist/utils/retry.js`. Read `src/missing.ts`.",
        "Read `pi-ai@1.4.0`. `src/missing.ts` is also required.",
        "Read `src/missing.ts`.",
    ] {
        let refusal = validate_dispatch(&root, "HEAD", brief, &[]).unwrap_err();
        assert_eq!(refusal.code, "brief_references_missing");
        assert_eq!(refusal.paths, ["src/missing.ts"], "{brief}");
        assert!(refusal.gates.is_empty(), "{brief}: {refusal:?}");
        assert!(refusal.refs.is_empty(), "{brief}: {refusal:?}");
        assert!(refusal.warnings.is_empty(), "{brief}: {refusal:?}");
    }
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn dispatch_brief_versioned_ids_are_not_missing_paths() {
    let root = repo();
    let ids = "Use `prefrontal/worker.swe@1`, `prefrontal/sidekick.reader@1`, and `@cortexkit/persona-x@1.2.0`.";
    let notes = validate_dispatch(&root, "HEAD", ids, &[]).unwrap();
    assert!(notes.is_empty(), "{notes:?}");

    for missing in [
        "crates/prefrontal-base/src/missing.rs",
        "prefrontal@1/missing.rs",
        "prefrontal/worker.swe@latest",
    ] {
        let brief = format!("{ids} Read `prefrontal/worker.swe@1` `{missing}`.");
        let refusal = validate_dispatch(&root, "HEAD", &brief, &[]).unwrap_err();
        assert_eq!(refusal.code, "brief_references_missing");
        assert_eq!(refusal.paths, [missing], "{refusal:?}");
    }
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn dispatch_brief_versioned_paths_keep_location_notes() {
    let root = repo();
    for token in ["prefrontal/worker.swe@1", "@cortexkit/persona-x@1.2.0"] {
        let full = format!("fixtures/{token}");
        std::fs::create_dir_all(root.join(&full).parent().unwrap()).unwrap();
        std::fs::write(root.join(&full), "committed context\n").unwrap();
        commit_fixture(&root);

        let notes = validate_dispatch(&root, "HEAD", &format!("Read `{token}`."), &[]).unwrap();
        assert!(
            notes.contains(&format!("Brief location note: {token} found at {full}")),
            "{notes:?}"
        );
    }
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn dispatch_brief_crate_relative_paths_resolve_to_full_repository_paths() {
    let root = repo();
    let fixture = "crates/prefrontal-runners/src/persona/role/inventory/fixture_test.rs";
    let contract = "crates/prefrontal-core-module/tests/persona_material_contract.rs";
    let fixtures = [
            "crates/prefrontal-core-module/tests/it/role_migration_host_prompts/fixtures/main.rs",
            "crates/prefrontal-core-module/tests/it/role_migration_host_prompts/fixtures/mason.prefix.txt",
        ];
    for path in [fixture, contract].into_iter().chain(fixtures) {
        std::fs::create_dir_all(root.join(path).parent().unwrap()).unwrap();
        std::fs::write(root.join(path), "// committed context\n").unwrap();
    }
    commit_workspace(&root, &["crates/prefrontal-core-module"], &[]);
    commit_fixture(&root);

    // A file inside a crate resolves from that crate's root.
    let notes = validate_dispatch(
            &root,
            "HEAD",
            "Read `src/persona/role/inventory/fixture_test.rs` and `tests/persona_material_contract.rs`.",
            &[],
        )
        .unwrap();
    for (token, full) in [
        ("src/persona/role/inventory/fixture_test.rs", fixture),
        ("tests/persona_material_contract.rs", contract),
    ] {
        assert!(
            notes.contains(&format!("Brief location note: {token} found at {full}")),
            "{notes:?}"
        );
    }
    assert!(!warning(&notes).contains("paths absent"), "{notes:?}");

    // A directory inside a crate resolves because committed files live under it.
    let token = "tests/it/role_migration_host_prompts/fixtures";
    assert_eq!(
            validate_dispatch(&root, "HEAD", &format!("Read `{token}`."), &[]).unwrap(),
            [format!(
                "Brief location note: {token} found at crates/prefrontal-core-module/{token} (directory)"
            )]
        );
}

#[test]
fn dispatch_brief_crate_roots_come_from_the_workspace_members() {
    let root = repo();
    let member = "app/src/persona/fixture_test.rs";
    let library = "lib/core/tests/contract.rs";
    let excluded = "vendor/tool/src/persona/ledger_test.rs";
    let outside = "docs/src/persona/notes_test.rs";
    for path in [member, library, excluded, outside] {
        std::fs::create_dir_all(root.join(path).parent().unwrap()).unwrap();
        std::fs::write(root.join(path), "// committed context\n").unwrap();
    }
    // One literal member outside `crates/`, one glob member, and one
    // excluded directory that must not become a crate root.
    commit_workspace(&root, &["app", "lib/*", "vendor/*"], &["vendor/tool"]);
    commit_fixture(&root);

    // A member outside `crates/` resolves from its own root.
    let notes =
        validate_dispatch(&root, "HEAD", "Read `src/persona/fixture_test.rs`.", &[]).unwrap();
    assert_eq!(
        notes,
        [format!(
            "Brief location note: src/persona/fixture_test.rs found at {member}"
        )]
    );

    // A glob member resolves too, and the note names the full path.
    let notes = validate_dispatch(&root, "HEAD", "Read `tests/contract.rs`.", &[]).unwrap();
    assert_eq!(
        notes,
        [format!(
            "Brief location note: tests/contract.rs found at {library}"
        )]
    );

    // An excluded member and a directory outside every member are not
    // crate roots, so a path written from their roots does not resolve as
    // a crate path. The plain suffix rule still answers with the full
    // path, which is why `app/` and `lib/core/` above are the real test.
    for (path, found) in [
        ("src/persona/ledger_test.rs", excluded),
        ("src/persona/notes_test.rs", outside),
    ] {
        assert_eq!(
            validate_dispatch(&root, "HEAD", &format!("Read `{path}`."), &[]).unwrap(),
            [format!("Brief location note: {path} found at {found}")]
        );
    }
}

#[test]
fn dispatch_brief_without_a_workspace_has_no_crate_roots() {
    let root = repo();
    let path = "crates/prefrontal-core-module/tests/contract.rs";
    std::fs::create_dir_all(root.join(path).parent().unwrap()).unwrap();
    std::fs::write(root.join(path), "// committed context\n").unwrap();
    commit_fixture(&root);
    // The fixture repository has no root Cargo.toml, so no crate root is
    // added. A short path still resolves by its unique suffix, as it did
    // before crate-relative resolution existed.
    assert_eq!(
        validate_dispatch(&root, "HEAD", "Read `tests/contract.rs`.", &[]).unwrap(),
        [format!(
            "Brief location note: tests/contract.rs found at {path}"
        )]
    );
}

#[test]
fn dispatch_brief_crate_relative_suffix_resolves_but_ambiguous_glob_is_held() {
    let root = repo();
    let ambiguous = [
        "crates/alpha/agent_facts/runtime.rs",
        "crates/beta/agent_facts/runtime.rs",
    ];
    for path in ambiguous {
        std::fs::create_dir_all(root.join(path).parent().unwrap()).unwrap();
        std::fs::write(root.join(path), "// committed context\n").unwrap();
    }
    // An excluded member holding the same short name under a directory
    // no other path ends with, so only the member crates compete.
    std::fs::create_dir_all(root.join("tools/agent_facts")).unwrap();
    std::fs::write(root.join("tools/agent_facts/ledger.rs"), "// context\n").unwrap();
    commit_workspace(&root, &["crates/*", "tools/*"], &["tools/agent_facts"]);
    commit_fixture(&root);
    let notes = validate_dispatch(&root, "HEAD", "Read `agent_facts/runtime.rs`.", &[]).unwrap();
    assert_eq!(
            notes,
            ["Brief location note: agent_facts/runtime.rs matches crates/alpha/agent_facts/runtime.rs and crates/beta/agent_facts/runtime.rs"]
        );

    let refusal = validate_dispatch(&root, "HEAD", "Read `agent_facts/*.rs`.", &[]).unwrap_err();
    assert_eq!(refusal.code, "brief_references_missing");
    assert_eq!(refusal.paths, ["agent_facts/*.rs"]);
}

#[test]
fn dispatch_brief_outside_own_fence_is_held() {
    let root = repo();
    let brief = "Read `crates/new-crate/src/lib.rs`.";
    for fence in [
        "crates/elsewhere/",
        "crates/new-crate-extra/**",
        "crates/new-crate/src/other.rs",
    ] {
        let refusal = validate_dispatch(&root, "HEAD", brief, &[fence.into()]).unwrap_err();
        assert_eq!(refusal.paths, ["crates/new-crate/src/lib.rs"], "{fence}");
    }
    let refusal = validate_dispatch(
        &root,
        "HEAD",
        "Read `crates/new-crate-extra/src/lib.rs`.",
        &["crates/new-crate/".into()],
    )
    .unwrap_err();
    assert_eq!(refusal.paths, ["crates/new-crate-extra/src/lib.rs"]);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn dispatch_prose_dotted_words_are_not_path_candidates() {
    let root = repo();
    let brief = "Use Node.js and github.com, e.g. socket.io.";
    assert!(
        validate_dispatch(&root, "HEAD", brief, &[]).is_ok(),
        "{brief}"
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn dispatch_dotted_config_key_resolves_at_committed_base() {
    let root = repo();
    std::fs::write(root.join("project.yml"), "info:\n  properties: {}\n").unwrap();
    std::fs::write(root.join("other.toml"), "disjoint = true\n").unwrap();
    commit_fixture(&root);
    std::fs::write(root.join("project.yml"), "info:\n  propertiesExtra: {}\n").unwrap();
    let notes = validate_dispatch(
        &root,
        "HEAD",
        "Set `info.properties` in `project.yml`.",
        &[],
    )
    .unwrap();
    assert!(notes.is_empty(), "{notes:?}");
    let notes = validate_dispatch(&root, "HEAD", "Read `info.disjoint`.", &[]).unwrap();
    assert_eq!(notes.len(), 1, "{notes:?}");
    assert!(notes[0].contains("info.disjoint"), "{notes:?}");
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn dispatch_missing_op_refuses_in_prose_and_method_json() {
    let root = repo();
    for brief in [
        "Call the `fake.op` operation.",
        "Call the existing `fake.op`.",
        "Send RPC `fake.op`.",
        r#"Call with `{"method": "fake.op"}`."#,
        r#"{"method":"fake.op"}"#,
        r#"{"wire_ops":["fake.op"]}"#,
    ] {
        let refusal = validate_dispatch(&root, "HEAD", brief, &[]).unwrap_err();
        assert_eq!(refusal.code, "brief_references_missing", "{brief}");
        assert_eq!(refusal.wire_ops, ["fake.op"], "{brief}");
        assert!(refusal.symbols.is_empty(), "{brief}");
    }
    let brief = "Example payload:\n```json\n{\"method\":\"fake.op\"}\n```";
    assert!(validate_dispatch(&root, "HEAD", brief, &[]).is_ok());
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn dispatch_real_op_context_does_not_mark_nearby_member_as_an_op() {
    let root = repo();
    std::fs::write(root.join("ops.rs"), "const OP: &str = \"work.graph\";\n").unwrap();
    std::fs::write(root.join("Theme.swift"), "enum Theme { case system }\n").unwrap();
    commit_fixture(&root);
    assert!(crate::manager_runtime::ManagerRuntime::handles(
        "work.graph"
    ));
    let notes = validate_dispatch(
        &root,
        "HEAD",
        "Read `Theme.system` and `Theme.current`, then call op `work.graph`.",
        &[],
    )
    .unwrap();
    assert_eq!(notes.len(), 1, "{notes:?}");
    assert!(notes[0].contains("Theme.current"), "{notes:?}");
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn dispatch_git_config_keys_are_not_missing_wire_ops() {
    let root = repo();
    for key in ["http.sslCAInfo", "core.autoCrlf", "httpProxy.ca_file"] {
        let brief = format!("Set git's proxy CA/config with `{key}`.");
        let result = validate_dispatch(&root, "HEAD", &brief, &[]);
        assert!(result.is_ok(), "{brief}: {result:?}");
        assert_eq!(
            classify(key, true, false, false, &BTreeSet::new(), false),
            ReferenceKind::Dotted,
            "{key}"
        );
    }
    let refusal = validate_dispatch(
        &root,
        "HEAD",
        "Read `session.missing_op`. Use operation `future.api.missing_op`.",
        &[],
    )
    .unwrap_err();
    assert_eq!(refusal.code, "brief_references_missing");
    assert_eq!(refusal.wire_ops, ["future.api.missing_op"]);
    assert!(refusal.symbols.is_empty());
    assert!(refusal.paths.is_empty());
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn dispatch_registered_wire_ops_still_resolve() {
    let root = repo();
    let ops = [crate::head_reader::GRANT, "manager.run_sweep", "work.graph"];
    let source = ops
        .iter()
        .enumerate()
        .map(|(i, op)| format!("const OP_{i}: &str = {op:?};\n"))
        .collect::<String>();
    std::fs::write(root.join("ops.rs"), source).unwrap();
    commit_fixture(&root);
    for op in ops {
        assert!(crate::manager_runtime::ManagerRuntime::handles(op), "{op}");
        assert_eq!(
            classify(op, true, false, true, &BTreeSet::new(), false),
            ReferenceKind::WireOp,
            "{op}"
        );
        let result = validate_dispatch(&root, "HEAD", &format!("Call `{op}`."), &[]);
        assert!(result.is_ok(), "{op}: {result:?}");
    }
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn dispatch_inherited_from_basis_and_elicitation_freeze_are_identifiers() {
    let root = repo();
    let source = "crates/fusiform-protocol/src/money.rs";
    std::fs::create_dir_all(root.join(source).parent().unwrap()).unwrap();
    std::fs::write(root.join(source), "pub struct InheritedFrom { pub basis: String }\nconst OP: &str = \"elicitation.freeze\";\nmod module { pub fn op() {} }\n").unwrap();
    commit_fixture(&root);
    for brief in [
        "Read `InheritedFrom.basis` and `elicitation.freeze` and `module.op`.",
        r#"{"paths":["InheritedFrom.basis","elicitation.freeze"]}"#,
    ] {
        assert!(
            validate_dispatch(&root, "HEAD", brief, &[]).is_ok(),
            "{brief}"
        );
    }
    assert_eq!(
        classify(
            "InheritedFrom.basis",
            true,
            true,
            false,
            &BTreeSet::new(),
            false
        ),
        ReferenceKind::Field
    );
    assert_eq!(
        classify(
            "elicitation.freeze",
            true,
            false,
            false,
            &BTreeSet::new(),
            false
        ),
        ReferenceKind::Dotted
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn dispatch_missing_symbol_field_and_wire_op_are_held_at_checked_base() {
    let root = repo();
    std::fs::write(root.join("money.rs"), "pub struct InheritedFrom { pub basis_extra: String }\nconst OP: &str = \"elicitation.thaw\";\n").unwrap();
    commit_fixture(&root);
    // A dirty source file and substring matches cannot supply checked-base evidence.
    std::fs::write(root.join("money.rs"), "pub struct AbsentType {}\npub struct InheritedFrom { pub basis: String }\nconst OP: &str = \"elicitation.freeze\";\n").unwrap();
    let refusal = validate_dispatch(
        &root,
        "HEAD",
        "Read type `AbsentType`, field `InheritedFrom.basis`, and wire op `elicitation.freeze`.",
        &[],
    )
    .unwrap_err();
    assert!(refusal.paths.is_empty());
    assert_eq!(refusal.symbols, ["AbsentType", "InheritedFrom.basis"]);
    assert_eq!(refusal.wire_ops, ["elicitation.freeze"]);
    let offending = refusal.value()["offending"].to_string();
    for detail in [
        "Symbol AbsentType",
        "Field InheritedFrom.basis",
        "WireOp elicitation.freeze",
        "word-boundary",
        "literal wire op",
        "committed source",
    ] {
        assert!(offending.contains(detail), "{offending}");
    }
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn dispatch_brief_new_wire_op_in_acceptance_criteria_is_expected() {
    let root = repo();
    let brief = "## Steps\nWire `admin.gateway_create` into the dispatcher.\nCall the existing wire op `admin.gateway_create`.\n## Acceptance criteria\n- `admin.gateway_create` is a new op discriminator.";
    let result = validate_dispatch(&root, "HEAD", brief, &[]);
    assert!(result.is_ok(), "{result:?}");
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn dispatch_brief_introduced_identifiers_are_expected_throughout() {
    let root = repo();
    for (declaration, reference) in [
        ("Add wire op `x.y`.", "wire op `x.y`"),
        (
            "Add wire op `future.api.future_op`.",
            "wire op `future.api.future_op`",
        ),
        ("Adds wire op `x.y`.", "wire op `x.y`"),
        ("Introduce wire op `x.y`.", "wire op `x.y`"),
        ("Introduces wire op `x.y`.", "wire op `x.y`"),
        ("Create wire op `x.y`.", "wire op `x.y`"),
        ("Creates wire op `x.y`.", "wire op `x.y`"),
        ("Define wire op `x.y`.", "wire op `x.y`"),
        ("Defines wire op `x.y`.", "wire op `x.y`"),
        ("Declare wire op `x.y`.", "wire op `x.y`"),
        ("Declares wire op `x.y`.", "wire op `x.y`"),
        ("Add wire op\n`x.y`.", "wire op `x.y`"),
        ("Define a new type `NewThing`.", "type `NewThing`"),
        ("The type `NewThing`\nis a new type.", "type `NewThing`"),
        ("Define `struct Foo`.", "type `Foo`"),
        ("A new op `x.y` handles requests.", "wire op `x.y`"),
        ("A new field `Foo.bar` holds state.", "field `Foo.bar`"),
        ("The field `Foo.bar` is new.", "field `Foo.bar`"),
        (
            "The type `NewThing`, a new type, holds state.",
            "type `NewThing`",
        ),
    ] {
        let brief = format!("Read {reference}.\n{declaration}\nCall the existing {reference}.");
        let result = validate_dispatch(&root, "HEAD", &brief, &[]);
        assert!(result.is_ok(), "{brief}: {result:?}");
    }
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn dispatch_brief_new_section_identifiers_are_expected_throughout() {
    let root = repo();
    for heading in ["## New files", "Files to create:"] {
        let brief = format!("Read type `NewThing`, field `Foo.bar`, and wire op `x.y`.\n{heading}\n- type `NewThing`\n- field `Foo.bar`\n- wire op `x.y`\n## Steps\nCall the existing wire op `x.y`.");
        let result = validate_dispatch(&root, "HEAD", &brief, &[]);
        assert!(result.is_ok(), "{brief}: {result:?}");
    }
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn dispatch_brief_own_output_names_are_expected_but_not_other_identifiers() {
    let root = repo();
    for declaration in [
            "## Declared outputs\n- `NewThing`\n- `Foo.bar`\n- `fresh.op`\n- `future.api.future_op`\n## Steps",
            r#"Slice plan metadata: {"outputs":["NewThing","Foo.bar","fresh.op","future.api.future_op"]}"#,
            r#"Slice plan metadata: {"declared_outputs":["NewThing","Foo.bar","fresh.op","future.api.future_op"]}"#,
            r#"Slice plan metadata: {"generated_outputs":["NewThing","Foo.bar","fresh.op","future.api.future_op"]}"#,
        ] {
            let brief = format!("Read type `NewThing`, field `Foo.bar`, and wire ops `fresh.op` and `future.api.future_op`.\n{declaration}\nCall `fresh.op` and `future.api.future_op`.");
            let result = validate_dispatch(&root, "HEAD", &brief, &[]);
            assert!(result.is_ok(), "{brief}: {result:?}");
            let refusal = validate_dispatch(
                &root,
                "HEAD",
                &format!("{brief}\n## Required inputs\nRead type `OtherThing`, field `Foo.other`, and wire op `fresh.op_extra`."),
                &[],
            )
            .unwrap_err();
            assert_eq!(refusal.symbols, ["Foo.other", "OtherThing"], "{brief}");
            assert_eq!(refusal.wire_ops, ["fresh.op_extra"], "{brief}");
        }
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn dispatch_brief_unrelated_new_text_does_not_hide_missing_identifiers() {
    let root = repo();
    for brief in [
        "Read wire op `missing.op` and write a new file `docs/x.md`.",
        "A new op `fresh.op` handles requests. Read wire op `missing.op`.",
        "Add wire op `fresh.op`. Read wire op `missing.op`.",
        "Add wire op `missing.Op`. Read wire op `missing.op`.",
        "Read wire op `missing.op`; a new file `docs/x.md` holds notes.",
        "\"A new op `fresh.op` handles requests.\" Read wire op `missing.op`.",
        "A new op `fresh.op` handles requests\n\nRead wire op `missing.op`.",
        "- Add wire op `fresh.op`\n- Read wire op `missing.op`.",
        "## New files\n- `docs/x.md`\n## Steps\nRead wire op `missing.op`.",
    ] {
        let refusal = validate_dispatch(&root, "HEAD", brief, &[]).unwrap_err();
        assert_eq!(refusal.wire_ops, ["missing.op"], "{brief}");
        assert!(refusal.paths.is_empty(), "{brief}: {refusal:?}");
    }
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn dispatch_ledger_mod_rs_unique_suffix_still_resolves() {
    let root = repo();
    let source = "crates/prefrontal-runners/src/persona/ledger/mod.rs";
    std::fs::create_dir_all(root.join(source).parent().unwrap()).unwrap();
    std::fs::write(root.join(source), "// ledger\n").unwrap();
    commit_fixture(&root);
    let notes = validate_dispatch(&root, "HEAD", "Read `ledger/mod.rs`.", &[]).unwrap();
    assert!(notes.contains(&format!(
        "Brief location note: ledger/mod.rs found at {source}"
    )));
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn dispatch_dist_declarations_are_created_by_own_outputs_or_fence() {
    let root = repo();
    for brief in [
            "Read `dist/*.d.ts` and `dist/index.d.ts`.\n## Declared outputs\n- `dist/*.d.ts`\n## Gates\nRun tests.",
            "Read `dist/*.d.ts`.\nGenerate output `dist/*.d.ts`.",
            "Read `dist/*.d.ts` and `dist/index.d.ts`.\nSlice plan metadata: {\"outputs\":[\"dist/*.d.ts\"]}",
        ] {
            assert!(validate_dispatch(&root, "HEAD", brief, &[]).is_ok(), "{brief}");
        }
    for fence in ["dist/", "dist/**", "dist/*.d.ts"] {
        assert!(
            validate_dispatch(
                &root,
                "HEAD",
                "Read `dist/*.d.ts` and `dist/index.d.ts`.",
                &[fence.into()]
            )
            .is_ok(),
            "{fence}"
        );
    }
    for brief in ["Read `dist/*.d.ts`.", "Read `dist/missing.d.ts`."] {
        let refusal = validate_dispatch(&root, "HEAD", brief, &["elsewhere/".into()]).unwrap_err();
        assert_eq!(refusal.paths.len(), 1);
        assert!(refusal.value()["offending"]["checks"]
            .to_string()
            .contains("declared outputs and slice file fence"));
    }
    let refusal = validate_dispatch(
        &root,
        "HEAD",
        "Generate output `dist/*.d.ts`.\nRead `dist-extra/missing.d.ts`.",
        &[],
    )
    .unwrap_err();
    assert_eq!(refusal.paths, ["dist-extra/missing.d.ts"]);
    std::fs::remove_dir_all(root).unwrap();
}

fn nested_repo(parent: &Path, name: &str) -> PathBuf {
    let original = repo();
    let nested = parent.join(name);
    std::fs::rename(original, &nested).unwrap();
    nested.canonicalize().unwrap()
}

fn sibling_path_fixture() -> (PathBuf, PathBuf) {
    let workspace = repo();
    let root = nested_repo(&workspace, "worker");
    let dependency = workspace.join("commons/crates/cortexkit-role-routing/src");
    std::fs::create_dir_all(&dependency).unwrap();
    std::fs::write(dependency.join("lib.rs"), "pub struct Routing;\n").unwrap();
    std::fs::write(
        dependency.parent().unwrap().join("Cargo.toml"),
        "[package]\nname = \"cortexkit-role-routing\"\nversion = \"0.1.0\"\nedition = \"2021\"\n",
    )
    .unwrap();
    std::fs::create_dir_all(root.join("crates/local/src")).unwrap();
    std::fs::write(root.join("crates/local/src/lib.rs"), "").unwrap();
    std::fs::write(
            root.join("crates/local/Cargo.toml"),
            "[package]\nname = \"local\"\nversion = \"0.1.0\"\nedition = \"2021\"\n[dependencies]\ncortexkit-role-routing.workspace = true\n",
        )
        .unwrap();
    std::fs::write(
            root.join("Cargo.toml"),
            "[workspace]\nmembers = [\"crates/local\"]\n[workspace.dependencies]\ncortexkit-role-routing = { path = \"../commons/crates/cortexkit-role-routing\" }\n",
        )
        .unwrap();
    commit_fixture(&root);
    (workspace, root)
}

#[test]
fn dispatch_brief_cargo_sibling_path_resolves_without_hold() {
    let (workspace, root) = sibling_path_fixture();
    let notes = validate_dispatch(
        &root,
        "HEAD",
        "Read `crates/cortexkit-role-routing/` and `crates/cortexkit-role-routing/src/lib.rs`.",
        &[],
    )
    .unwrap();
    for path in [
        "crates/cortexkit-role-routing/",
        "crates/cortexkit-role-routing/src/lib.rs",
    ] {
        assert!(
            notes
                .iter()
                .any(|note| note.contains(path) && note.contains("external (sibling commons)")),
            "{notes:?}"
        );
    }
    assert!(!warning(&notes).contains("paths absent"));
    std::fs::remove_dir_all(workspace).unwrap();
}

#[test]
fn dispatch_brief_sibling_dependency_does_not_hide_missing_or_undeclared_paths() {
    let (workspace, root) = sibling_path_fixture();
    std::fs::create_dir_all(workspace.join("commons/crates/unrelated")).unwrap();
    std::fs::write(
        workspace.join("commons/crates/unrelated/lib.rs"),
        "pub struct Unrelated;\n",
    )
    .unwrap();
    let refusal = validate_dispatch(
        &root,
        "HEAD",
        "Read `crates/missing-crate/src/missing.rs` and `crates/unrelated/lib.rs`.",
        &[],
    )
    .unwrap_err();
    assert_eq!(refusal.code, "brief_references_missing");
    assert_eq!(
        refusal.paths,
        [
            "crates/missing-crate/src/missing.rs",
            "crates/unrelated/lib.rs"
        ]
    );
    std::fs::remove_dir_all(workspace).unwrap();
}

#[test]
fn dispatch_brief_sibling_dependencies_use_committed_manifests() {
    let (workspace, root) = sibling_path_fixture();
    let base = git(&root, &["rev-parse", "HEAD"]).unwrap();
    std::fs::write(root.join("Cargo.toml"), "[workspace]\n").unwrap();
    commit_fixture(&root);
    let path = "crates/cortexkit-role-routing/src/lib.rs";
    let brief = format!("Read `{path}`.");
    assert!(validate_dispatch(&root, &base, &brief, &[]).is_ok());
    std::fs::write(
            root.join("Cargo.toml"),
            "[workspace.dependencies]\nrouting = { path = \"../commons/crates/cortexkit-role-routing\" }\n",
        )
        .unwrap();
    let refusal = validate_dispatch(&root, "HEAD", &brief, &[]).unwrap_err();
    assert_eq!(refusal.code, "brief_references_missing");
    assert_eq!(refusal.paths, [path]);
    std::fs::remove_dir_all(workspace).unwrap();
}

#[test]
fn dispatch_brief_sibling_workspace_member_paths_respect_membership() {
    let (workspace, root) = sibling_path_fixture();
    std::fs::write(
        root.join("Cargo.toml"),
        "[workspace]\nmembers = [\"crates/*\"]\n",
    )
    .unwrap();
    std::fs::write(
            root.join("crates/local/Cargo.toml"),
            "[package]\nname = \"local\"\nversion = \"0.1.0\"\n[dependencies]\nrouting = { path = \"../../../commons/crates/cortexkit-role-routing\" }\n",
        )
        .unwrap();
    commit_fixture(&root);
    let notes =
        validate_dispatch(&root, "HEAD", "Read `crates/cortexkit-role-routing/`.", &[]).unwrap();
    assert!(notes
        .iter()
        .any(|note| note.contains("external (sibling commons)")));
    std::fs::write(
        root.join("Cargo.toml"),
        "[workspace]\nmembers = [\"crates/*\"]\nexclude = [\"crates/local\"]\n",
    )
    .unwrap();
    commit_fixture(&root);
    let refusal = validate_dispatch(&root, "HEAD", "Read `crates/cortexkit-role-routing/`.", &[])
        .unwrap_err();
    assert_eq!(refusal.code, "brief_references_missing");
    assert_eq!(refusal.paths, ["crates/cortexkit-role-routing/"]);
    std::fs::remove_dir_all(workspace).unwrap();
}

#[test]
fn dispatch_brief_sibling_paths_resolve_from_linked_worktrees() {
    let (workspace, root) = sibling_path_fixture();
    let worktree = workspace.join("task-worktrees/worker");
    std::fs::create_dir_all(worktree.parent().unwrap()).unwrap();
    git(
        &root,
        &[
            "worktree",
            "add",
            "--detach",
            worktree.to_str().unwrap(),
            "HEAD",
        ],
    )
    .unwrap();
    let notes = validate_dispatch(
        &worktree,
        "HEAD",
        "Read `crates/cortexkit-role-routing/`.",
        &[],
    )
    .unwrap();
    assert!(notes
        .iter()
        .any(|note| note.contains("external (sibling commons)")));
    std::fs::remove_dir_all(workspace).unwrap();
}

#[test]
fn dispatch_brief_node_sibling_links_resolve_without_hold() {
    for package in [
        r#"{"dependencies":{"routing":"file:../commons/crates/cortexkit-role-routing"}}"#,
        r#"{"devDependencies":{"routing":"link:../commons/crates/cortexkit-role-routing"}}"#,
        r#"{"dependencies":{"routing":"workspace:../commons/crates/cortexkit-role-routing"}}"#,
        r#"{"workspaces":["../commons/crates/*"],"dependencies":{"routing":"workspace:*"}}"#,
        r#"{"workspaces":{"packages":["../commons/crates/*"]}}"#,
    ] {
        let (workspace, root) = sibling_path_fixture();
        std::fs::remove_file(root.join("Cargo.toml")).unwrap();
        std::fs::write(root.join("package.json"), package).unwrap();
        commit_fixture(&root);
        let notes = validate_dispatch(&root, "HEAD", "Read `crates/cortexkit-role-routing/`.", &[])
            .unwrap();
        assert!(
            notes
                .iter()
                .any(|note| note.contains("external (sibling commons)")),
            "{package}: {notes:?}"
        );
        std::fs::remove_dir_all(workspace).unwrap();
    }
}

fn registry_dependency_fixture() -> PathBuf {
    let root = repo();
    std::fs::create_dir_all(root.join("crates/local")).unwrap();
    std::fs::write(root.join("crates/local/lib.rs"), "").unwrap();
    std::fs::write(
            root.join("Cargo.toml"),
            "[workspace.dependencies]\ncortexkit-role-routing = \"=0.3.1\"\n[workspace.metadata.dependencies]\nnot-a-dependency = \"1\"\n",
        )
        .unwrap();
    commit_fixture(&root);
    root
}

#[test]
fn dispatch_brief_registry_dependency_path_resolves_without_hold() {
    let root = registry_dependency_fixture();
    for path in [
        "crates/cortexkit-role-routing/",
        "cortexkit-role-routing/",
        "crates/cortexkit-role-routing/src/lib.rs",
    ] {
        let notes = validate_dispatch(&root, "HEAD", &format!("Read `{path}`."), &[]).unwrap();
        assert!(
            notes.contains(&format!(
                "Brief path note: {path}: external (dependency cortexkit-role-routing =0.3.1)"
            )),
            "{notes:?}"
        );
        assert!(!warning(&notes).contains("paths absent"));
    }
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn dispatch_brief_registry_dependency_requires_an_exact_declared_name() {
    let root = registry_dependency_fixture();
    let refusal = validate_dispatch(
        &root,
        "HEAD",
        "Read `crates/cortexkit-role-routing-extra/` and `crates/not-a-dependency/`.",
        &[],
    )
    .unwrap_err();
    assert_eq!(refusal.code, "brief_references_missing");
    assert_eq!(
        refusal.paths,
        [
            "crates/cortexkit-role-routing-extra/",
            "crates/not-a-dependency/"
        ]
    );
    let refusal = validate_dispatch(
        &root,
        "HEAD",
        "Run bash crates/cortexkit-role-routing/../../missing.sh",
        &[],
    )
    .unwrap_err();
    assert_eq!(refusal.code, "brief_references_missing");
    assert_eq!(
        refusal.gates,
        ["crates/cortexkit-role-routing/../../missing.sh"]
    );
    std::fs::remove_dir_all(root).unwrap();
}

fn commons_commit(root: &Path) -> String {
    std::fs::write(root.join("commons.rs"), "pub struct CommonsDependency;\n").unwrap();
    commit_fixture(root);
    git(root, &["rev-parse", "HEAD"]).unwrap()
}

#[test]
fn dispatch_commons_short_and_full_dependency_commits_resolve_in_workspace_sibling() {
    let workspace = repo();
    let broca = nested_repo(&workspace, "broca");
    let commons = nested_repo(&workspace, "commons");
    let commit = commons_commit(&commons);
    assert!(!commit_resolves(&broca, &commit));
    for reference in [&commit[..7], &commit] {
        let brief = format!(
            "Pin commons git = \"https://github.com/cortexkit/commons.git\", rev = `{reference}`."
        );
        let notes = validate_dispatch(&broca, "HEAD", &brief, &[]).unwrap();
        assert!(
            notes.contains(&format!(
                "Brief commit note: {reference} found in {}",
                commons.display()
            )),
            "{reference}: {notes:?}"
        );
    }
    let refusal = validate_dispatch(
        &broca,
        "HEAD",
        "Pin commons https://github.com/cortexkit/commons.git to `deadbeef`.",
        &[],
    )
    .unwrap_err();
    assert_eq!(refusal.refs, ["deadbeef"]);
    assert!(refusal
        .checks
        .iter()
        .any(|check| check.contains("git cat-file") && check.contains(commons.to_str().unwrap())));
    std::fs::remove_dir_all(workspace).unwrap();
}

#[test]
fn dispatch_explicit_short_hex_dependency_commits_are_checked() {
    let root = repo();
    for reference in ["0707916", "abcdefa"] {
        for brief in [
                format!("Pin commons git = \"https://github.com/cortexkit/commons.git\", rev = `{reference}`."),
                format!("Pin commons https://github.com/cortexkit/commons.git to `{reference}`."),
                format!("Use commit `{reference}`."),
                format!("Use COMMIT: `{reference}`."),
                format!("Use rev = \"{reference}\"."),
                format!("Use dependency-commit: `{reference}`."),
                format!(r#"{{"commit":"{reference}"}}"#),
                format!(r#"{{"rev":"{reference}"}}"#),
                format!(r#"{{"dependency_commits":["{reference}"]}}"#),
            ] {
                let refusal = validate_dispatch(&root, "HEAD", &brief, &[])
                    .expect_err(&brief);
                assert_eq!(refusal.refs, [reference], "{brief}");
            }
    }
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn dispatch_commons_commits_resolve_in_registered_project_roots() {
    let workspace = repo();
    let broca = nested_repo(&workspace, "broca");
    let external = repo();
    // The registry checkout is neither a workspace sibling nor a URL/name
    // mentioned in the brief. No fallback discovery may supply this commit.
    let registry_only = external.join("registry-only");
    std::fs::create_dir_all(&registry_only).unwrap();
    let commons = nested_repo(&registry_only, "dependency-checkout");
    let commit = commons_commit(&commons);
    use crate::projects_consumer::{
        EnumeratedProject, EnumeratedWorkspace, ProjectsEnumerateResult,
    };
    let registry = ProjectsEnumerateResult {
        generation: 1,
        workspaces: vec![EnumeratedWorkspace {
            workspace_id: "ws".into(),
            name: "workspace".into(),
            root: None,
        }],
        projects: [("broca", &broca), ("commons", &commons)]
            .into_iter()
            .map(|(id, root)| EnumeratedProject {
                rootless: false,
                project_id: id.into(),
                name: id.into(),
                workspace_id: Some("ws".into()),
                roots: vec![root.to_string_lossy().into_owned()],
                root_records: None,
                implicit: false,
                ref_kind: "registered".into(),
                device_fingerprint: None,
                last_route_activity_ms: None,
            })
            .collect(),
    };
    let brief = format!("Use commit `{}` and commit `{commit}`.", &commit[..7]);
    let without_registry = validate_dispatch(&broca, "HEAD", &brief, &[]).unwrap_err();
    assert_eq!(
        without_registry.refs,
        [&commit[..7], &commit],
        "neither commit should be discoverable without the registry"
    );
    let context = DispatchReferenceContext::from_registry(&broca, &brief, &registry);
    let notes = crate::task_lifecycle::brief_validation::validate_dispatch(
        &broca,
        "HEAD",
        &brief,
        &[],
        &context,
    )
    .expect("registered project roots should resolve both commit ids");
    for reference in [&commit[..7], &commit] {
        assert!(notes.contains(&format!(
            "Brief commit note: {reference} found in {}",
            commons.display()
        )));
    }
    std::fs::remove_dir_all(workspace).unwrap();
    std::fs::remove_dir_all(external).unwrap();
}

#[test]
fn dispatch_commons_commit_resolves_in_file_git_dependency_url() {
    let workspace = repo();
    let broca = nested_repo(&workspace, "broca");
    let external = repo();
    let commons = nested_repo(&external, "commons");
    let commit = commons_commit(&commons);
    std::fs::write(
        broca.join("Cargo.toml"),
        format!(
            "[dependencies]\ncommons = {{ git = \"file://{}\", rev = \"{commit}\" }}\n",
            commons.display()
        ),
    )
    .unwrap();
    commit_fixture(&broca);
    let notes = validate_dispatch(
        &broca,
        "HEAD",
        &format!("Pin the dependency to `{commit}`."),
        &[],
    )
    .unwrap();
    assert!(notes.contains(&format!(
        "Brief commit note: {commit} found in {}",
        commons.display()
    )));
    std::fs::remove_dir_all(workspace).unwrap();
    std::fs::remove_dir_all(external).unwrap();
}

#[test]
fn dispatch_escaped_whitespace_ends_path_tokens() {
    let root = repo();
    std::fs::create_dir_all(root.join("src")).unwrap();
    std::fs::write(root.join("src/main.rs"), "fn main() {}\n").unwrap();
    git(&root, &["add", "src/main.rs"]).unwrap();
    git(
        &root,
        &[
            "-c",
            "user.name=test",
            "-c",
            "user.email=test@example.com",
            "commit",
            "-m",
            "main",
        ],
    )
    .unwrap();
    for suffix in [
        r"\nfence",
        r")\nfence",
        r"]\nfence",
        r")\r\nfence",
        r"]\tfence",
    ] {
        let brief = format!("Read src/main.rs{suffix}");
        assert_eq!(tokens(&brief), ["Read", "src/main.rs"], "{brief}");
        assert!(
            validate_dispatch(&root, "HEAD", &brief, &[]).is_ok(),
            "{brief}"
        );
    }
    assert_eq!(tokens(r"main.rs)\nfence"), ["main.rs"]);
    let refusal =
        validate_dispatch(&root, "HEAD", r"Read src/missing.rs)\nfence", &[]).unwrap_err();
    assert_eq!(refusal.paths, ["src/missing.rs"]);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn dispatch_backticked_root_file_with_unlisted_extension_refuses() {
    let root = repo();
    let refusal = validate_dispatch(&root, "HEAD", "Read `missing.jcs`.", &[]).unwrap_err();
    assert_eq!(refusal.code, "brief_references_missing");
    assert_eq!(refusal.paths, ["missing.jcs"]);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn dispatch_unbackticked_root_file_is_prose() {
    let root = repo();
    assert!(validate_dispatch(&root, "HEAD", "Read missing.jcs.", &[]).is_ok());
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn dispatch_path_candidates_ignore_extension_lists_and_slash_prose() {
    let root = repo();
    for brief in [
        "Formats `.json`, `.jcs`, and `.sha256`.",
        "Formats .json/.jcs/.sha256 and `.json/.jcs/.sha256`.",
        "Resolve HOME/XDG settings for core/opencode/pi.",
        "Resolve `HOME/XDG` settings for `core/opencode/pi`.",
        "The send reaches `sendAnthropicRequest/native.retry`.",
        "The send reaches send_anthropic_request/native_client.retry_send.",
    ] {
        assert!(
            validate_dispatch(&root, "HEAD", brief, &[]).is_ok(),
            "{brief}"
        );
    }
    let top_level = BTreeSet::from(["src"]);
    assert!(!is_path("src/a file.rs", &top_level, false));
    assert!(!is_path("a file.rs", &top_level, false));
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn dispatch_slash_separated_wire_operations_are_not_paths() {
    let root = repo();
    let notes = validate_dispatch(
        &root,
        "HEAD",
        "Use the wire operations `apikey.create/key.create`.",
        &[],
    )
    .unwrap();
    assert!(notes.is_empty(), "{notes:?}");
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn dispatch_path_candidates_still_refuse_real_missing_files() {
    let root = repo();
    std::fs::create_dir_all(root.join("src")).unwrap();
    std::fs::write(root.join("src/lib.rs"), "").unwrap();
    std::fs::create_dir_all(root.join("crates")).unwrap();
    std::fs::write(root.join("crates/README.md"), "").unwrap();
    commit_fixture(&root);
    let refusal = validate_dispatch(
        &root,
        "HEAD",
        "Read `missing/file.json`, `missing/file.ts`, `missing.jcs`, and `src/missing.retry`. See `missing/config.retry/`.
         Read `./missing.md`, `crates/nonexistent/file.rs`, and `missing/icon.SVG`.",
        &[],
    )
    .unwrap_err();
    assert_eq!(refusal.code, "brief_references_missing");
    assert_eq!(
        refusal.paths,
        [
            "./missing.md",
            "crates/nonexistent/file.rs",
            "missing.jcs",
            "missing/config.retry/",
            "missing/file.json",
            "missing/file.ts",
            "missing/icon.SVG",
            "src/missing.retry",
        ]
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn dispatch_naming_a_carried_root_is_never_missing() {
    // Git ignores these roots, so the committed tree never has them. A brief
    // that names one says where the worker writes its report; a named file
    // under it must still exist to count.
    let root = repo();
    assert!(validate_dispatch(
            &root,
            "HEAD",
            "Write your report under `.cortexkit/internal-docs/`, and keep helpers in `.cortexkit/scripts`.",
            &[],
        )
        .is_ok());
    let refusal = validate_dispatch(
        &root,
        "HEAD",
        "Read `.cortexkit/internal-docs/investigations/absent.md`.",
        &[],
    )
    .unwrap_err();
    assert_eq!(
        refusal.paths,
        [".cortexkit/internal-docs/investigations/absent.md"]
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn dispatch_extensionless_paths_require_a_top_level_entry_at_base() {
    let root = repo();
    std::fs::create_dir_all(root.join("src")).unwrap();
    std::fs::write(root.join("src/existing"), "committed").unwrap();
    git(&root, &["add", "src"]).unwrap();
    git(
        &root,
        &[
            "-c",
            "user.name=test",
            "-c",
            "user.email=test@example.com",
            "commit",
            "-m",
            "top level fixture",
        ],
    )
    .unwrap();
    assert!(validate_dispatch(&root, "HEAD", "Read `src/existing`.", &[]).is_ok());
    let refusal = validate_dispatch(&root, "HEAD", "Read `src/missing`.", &[]).unwrap_err();
    assert_eq!(refusal.paths, ["src/missing"]);
    // A directory present only in the working tree cannot turn slash prose
    // into a reference at the earlier base.
    assert!(validate_dispatch(&root, "HEAD~1", "Read `src/missing`.", &[]).is_ok());
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn dispatch_checks_local_paths_scripts_and_refs_at_the_committed_base() {
    let root = repo();
    std::fs::create_dir_all(root.join("src")).unwrap();
    std::fs::create_dir_all(root.join("scripts")).unwrap();
    std::fs::write(root.join("src/dirty.rs"), "// dirty").unwrap();
    std::fs::write(root.join("scripts/dirty.sh"), "exit 0").unwrap();
    let refusal = validate_dispatch(
        &root,
        "HEAD",
        "Read `src/dirty.rs`. Run `bash scripts/dirty.sh`. Read branch `refs/heads/missing`.",
        &[],
    )
    .unwrap_err();
    assert_eq!(refusal.paths, ["src/dirty.rs"]);
    assert_eq!(refusal.gates, ["scripts/dirty.sh"]);
    assert_eq!(refusal.refs, ["refs/heads/missing"]);
    assert!(validate_dispatch(
        &root,
        "HEAD",
        "Create a new file `src/new.rs`.\nAcceptance:\nRead `src/new.rs`.",
        &[],
    )
    .is_ok());
    assert!(validate_dispatch(
        &root,
        "HEAD",
        &format!(
            "Read `git -C {} show refs/heads/missing:src/file.rs`.",
            prefrontal_test_support::test_absolute_path!("/other/repo")
        ),
        &[],
    )
    .is_ok());
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn dispatch_hex_tokens_found_in_committed_file_contents_are_not_missing_refs() {
    let root = repo();
    let tokens = ["c1c1c1c1", "d2d2d2d2"];
    std::fs::write(
        root.join("fingerprints.rs"),
        "const FIRST: &str = \"c1c1c1c1\";\nconst SECOND: &str = \"d2d2d2d2\";\n",
    )
    .unwrap();
    git(&root, &["add", "fingerprints.rs"]).unwrap();
    git(
        &root,
        &[
            "-c",
            "user.name=test",
            "-c",
            "user.email=test@example.com",
            "commit",
            "-m",
            "add pinned fingerprints",
        ],
    )
    .unwrap();
    for token in tokens {
        assert!(git(
            &root,
            &[
                "rev-parse",
                "--verify",
                "--end-of-options",
                &format!("{token}^{{commit}}"),
            ],
        )
        .is_none());
    }
    assert!(validate_dispatch(
        &root,
        "HEAD",
        "Keep the pinned values `c1c1c1c1` and `d2d2d2d2`.",
        &[],
    )
    .is_ok());
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn dispatch_ref_tokens_require_complete_namespace_or_hex() {
    let root = repo();
    assert!(
        crate::git_policy::internal_command(&root, std::ffi::OsStr::new("git"))
            .args(["branch", "-M", "fixture-base"])
            .status()
            .unwrap()
            .success()
    );
    for token in [
        "refs/",
        "refs/heads/",
        "refs/heads",
        "refs/heads/main/",
        "refs//main",
    ] {
        for spelling in [token.to_owned(), format!("`{token}`")] {
            let result = validate_dispatch(&root, "HEAD", &format!("Keep {spelling}."), &[]);
            assert!(result.is_ok(), "{spelling}: {result:?}");
            assert!(
                !result
                    .unwrap()
                    .iter()
                    .any(|note| note.starts_with("Brief ref note:")),
                "{spelling}"
            );
        }
    }
    for token in [
        "refs/heads/main",
        "refs/tags/release",
        "refs/remotes/origin/main",
        "refs/alfonso/task",
        "refs/custom/nested/name",
    ] {
        let refusal =
            validate_dispatch(&root, "HEAD", &format!("Keep {token}."), &[]).expect_err(token);
        assert_eq!(refusal.refs, [token], "{token}");
    }
    for token in ["deadbee", "0123456789abcdef0123456789abcdef01234567"] {
        assert!(validate_dispatch(&root, "HEAD", &format!("Keep {token}."), &[]).is_ok());
        let refusal =
            validate_dispatch(&root, "HEAD", &format!("Run `git show {token}`."), &[]).unwrap_err();
        assert_eq!(refusal.refs, [token], "{token}");
    }
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn dispatch_unlabelled_hex_token_is_prose_but_git_argument_is_held() {
    let root = repo();
    assert!(validate_dispatch(&root, "HEAD", "Keep `deadbeef`.", &[]).is_ok());
    let refusal = validate_dispatch(&root, "HEAD", "Run `git show deadbeef`.", &[]).unwrap_err();
    assert_eq!(refusal.code, "brief_references_missing");
    assert_eq!(refusal.refs, ["deadbeef"]);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn dispatch_external_model_revisions_and_digests_are_not_git_refs() {
    let root = repo();
    let hash = "7278e1e70fe206f11671096ffdd38061171dd6e5";
    assert!(!commit_resolves(&root, hash));
    for brief in [
            format!("The model is pinned to HF revision {hash}."),
            format!("The model is pinned to HF revision {hash}; see https://github.com/cortexkit/commons.git."),
            format!("The model is pinned to Hugging Face revision `{hash}`."),
            format!("Use model revision = {hash}."),
            format!("Read https://huggingface.co/Qwen/Qwen3-ASR-1.7B/commit/{hash}."),
            format!("Read https://huggingface.co/Qwen/Qwen3-ASR-1.7B/tree/{hash}."),
            format!("Use container digest sha256:{hash}0123456789abcdef01234567."),
        ] {
            let result = validate_dispatch(&root, "HEAD", &brief, &[]);
            assert!(result.is_ok(), "{brief}: {result:?}");
            assert!(ref_notes(&result.unwrap()).is_empty(), "{brief}");
        }
    for brief in [
        format!("The model is pinned to HF revision {hash}. Run `git show deadbeef`."),
        "Run `git checkout deadbeef`.".into(),
        "Use tag `missing-release`.".into(),
    ] {
        let refusal = validate_dispatch(&root, "HEAD", &brief, &[]).unwrap_err();
        assert_eq!(
            refusal.refs,
            [if brief.contains("missing-release") {
                "missing-release"
            } else {
                "deadbeef"
            }],
            "{brief}"
        );
    }
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn dispatch_documented_path_pins_require_a_resolvable_commit() {
    let root = repo();
    // A pin must resolve as a commit, even if its spelling is in the tree.
    std::fs::write(
        root.join("fingerprints.rs"),
        "const HASH: &str = \"deadbeef\";\n",
    )
    .unwrap();
    commit_fixture(&root);
    for brief in [
        "Read `worker@deadbeef:STRUCTURE.md`.",
        "Read `STRUCTURE.md` at worker commit deadbeef.",
        "Read `STRUCTURE.md` at worker@deadbeef.",
        "Pinned at worker commit deadbeef:\n- `STRUCTURE.md`",
    ] {
        let refusal = validate_dispatch(&root, "HEAD", brief, &[]).unwrap_err();
        assert_eq!(refusal.refs, ["deadbeef"], "{brief}");
    }
    let commit = git(&root, &["rev-parse", "HEAD"]).unwrap();
    assert!(validate_dispatch(
        &root,
        "HEAD",
        &format!("Read `worker@{commit}:STRUCTURE.md`."),
        &[]
    )
    .is_ok());
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn dispatch_unlabelled_decimal_number_is_not_a_commit_reference() {
    let root = repo();
    for brief in [
            "The daemon maximum reply body is 4194283 bytes.",
            "The daemon maximum reply body is 4194283 bytes; see https://github.com/cortexkit/commons.git.",
        ] {
            let result = validate_dispatch(&root, "HEAD", brief, &[]);
            assert!(result.is_ok(), "{brief}: {result:?}");
        }
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn dispatch_tagged_decimal_commit_is_still_checked() {
    let root = repo();
    let refusal = validate_dispatch(&root, "HEAD", "Use commit 1234567.", &[]).unwrap_err();
    assert_eq!(refusal.code, "brief_references_missing");
    assert_eq!(refusal.refs, ["1234567"]);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn dispatch_decimal_git_arguments_and_ranges_are_still_checked() {
    let root = repo();
    for brief in ["Run `git show 1234567`.", "Compare 1234567..HEAD."] {
        let refusal = validate_dispatch(&root, "HEAD", brief, &[]).unwrap_err();
        assert_eq!(refusal.code, "brief_references_missing", "{brief}");
        assert_eq!(refusal.refs, ["1234567"], "{brief}");
    }
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn dispatch_explicit_commit_and_dependency_pins_cannot_resolve_to_their_own_text() {
    let root = repo();
    std::fs::write(
        root.join("fingerprints.rs"),
        "const HASH: &str = \"deadbeef\";\n",
    )
    .unwrap();
    commit_fixture(&root);
    assert!(validate_dispatch(&root, "HEAD", "Keep the fingerprint `deadbeef`.", &[]).is_ok());
    let refusal = validate_dispatch(&root, "HEAD", "Use commit `deadbeef`.", &[]).unwrap_err();
    assert_eq!(refusal.refs, ["deadbeef"]);
    std::fs::write(root.join("Cargo.toml"), "[dependencies]\ncommons = { git = \"https://github.com/cortexkit/commons.git\", rev = \"deadbeef\" }\n").unwrap();
    commit_fixture(&root);
    let refusal =
        validate_dispatch(&root, "HEAD", "Keep the dependency pin `deadbeef`.", &[]).unwrap_err();
    assert_eq!(refusal.refs, ["deadbeef"]);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn dispatch_numeric_dependency_pin_cannot_resolve_to_its_manifest_text() {
    let root = repo();
    std::fs::write(root.join("Cargo.toml"), "[dependencies]\ncommons = { git = \"https://github.com/cortexkit/commons.git\", rev = \"0707916\" }\n").unwrap();
    commit_fixture(&root);
    let refusal =
        validate_dispatch(&root, "HEAD", "Keep the dependency pin `0707916`.", &[]).unwrap_err();
    assert_eq!(refusal.refs, ["0707916"]);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn dispatch_real_commit_prefix_still_resolves() {
    let root = repo();
    let commit = git(&root, &["rev-parse", "HEAD"]).unwrap();
    let prefix = &commit[..8];
    assert!(validate_dispatch(&root, "HEAD", &format!("Use commit `{prefix}`."), &[]).is_ok());
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn brief_dirty_checkout_does_not_supply_missing_gate() {
    let root = repo();
    std::fs::create_dir(root.join("scripts")).unwrap();
    std::fs::write(root.join("scripts/dirty.sh"), "exit 0").unwrap();
    assert!(
        warning(&validate(&root, "HEAD", "python3 scripts/dirty.sh").unwrap())
            .contains("scripts/dirty.sh is missing at the worker's base")
    );
    assert_eq!(
        validate(&root, "HEAD", "Read src/unknown.rs").unwrap(),
        ["src/unknown.rs"]
    );
    std::fs::remove_dir_all(root).unwrap();
}

/// A Markdown emphasis span that covers several words opens on the first token and
/// closes on the last, so neither end token is wrapped on its own. The markers must
/// still not become part of the path: these paths all exist at the base.
#[test]
fn emphasis_spanning_several_words_does_not_make_its_end_paths_absent() {
    let root = repo();
    std::fs::create_dir_all(root.join("crates/alpha/src")).unwrap();
    std::fs::create_dir_all(root.join("crates/beta/src")).unwrap();
    std::fs::write(root.join("crates/alpha/src/lib.rs"), "").unwrap();
    std::fs::write(root.join("crates/beta/src/lib.rs"), "").unwrap();
    commit_fixture(&root);
    // Control: the same sentences without emphasis are clean.
    for brief in [
        "Your area: crates/alpha and crates/beta.",
        "Read crates/alpha/src/lib.rs and crates/beta/src/lib.rs.",
    ] {
        assert!(
            validate(&root, "HEAD", brief).unwrap().is_empty(),
            "{brief}"
        );
        assert!(
            validate_dispatch(&root, "HEAD", brief, &[]).is_ok(),
            "{brief}"
        );
    }
    let mut failures = Vec::new();
    for brief in [
        "Your area: **crates/alpha and crates/beta**.",
        "Read **crates/alpha/src/lib.rs and crates/beta/src/lib.rs**.",
        "Read _crates/alpha/src/lib.rs, then crates/beta/src/lib.rs_.",
    ] {
        let notes = validate(&root, "HEAD", brief).unwrap();
        let dispatch =
            validate_dispatch(&root, "HEAD", brief, &[]).map_err(|refusal| refusal.paths);
        if !notes.is_empty() || dispatch.is_err() {
            failures.push(format!(
                "{brief}\n  launch notes: {notes:?}\n  dispatch: {dispatch:?}"
            ));
        }
    }
    std::fs::remove_dir_all(root).unwrap();
    assert!(failures.is_empty(), "\n{}", failures.join("\n"));
}

#[test]
fn brief_emphasis_preserves_literal_underscores() {
    let root = repo();
    std::fs::create_dir_all(root.join("_private")).unwrap();
    std::fs::write(root.join("_private/snake_case.rs"), "").unwrap();
    std::fs::write(root.join("__init__.py"), "").unwrap();
    commit_fixture(&root);

    for brief in [
        "Read _private/snake_case.rs and `__init__.py`.",
        "Read **_private/snake_case.rs and `__init__.py`**.",
        "Read __the files _private/snake_case.rs and `__init__.py`__.",
    ] {
        assert!(
            validate(&root, "HEAD", brief).unwrap().is_empty(),
            "{brief}"
        );
        assert!(
            validate_dispatch(&root, "HEAD", brief, &[])
                .unwrap()
                .is_empty(),
            "{brief}"
        );
    }
    assert_eq!(
        validate(&root, "HEAD", "Read _private/missing.rs.").unwrap(),
        ["_private/missing.rs"]
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn brief_emphasis_keeps_missing_paths_and_wildcards() {
    let root = repo();
    std::fs::create_dir_all(root.join("crates/alpha")).unwrap();
    std::fs::write(root.join("crates/alpha/lib.rs"), "").unwrap();
    commit_fixture(&root);

    let brief = "Read **crates/missing_first and crates/alpha and crates/missing**.";
    assert_eq!(
        validate(&root, "HEAD", brief).unwrap(),
        ["crates/missing", "crates/missing_first"]
    );
    assert_eq!(
        validate_dispatch(&root, "HEAD", brief, &[])
            .unwrap_err()
            .paths,
        ["crates/missing", "crates/missing_first"]
    );
    assert_eq!(
        tokens("**Read crates/** then crates/x.rs**."),
        ["Read", "crates/**", "then", "crates/x.rs"]
    );
    assert_eq!(
        tokens("`echo _private/snake_case.rs and data_ done`"),
        ["echo", "_private/snake_case.rs", "and", "data_", "done"]
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn brief_full_directory_with_trailing_slash_needs_no_location_note() {
    let root = repo();
    std::fs::create_dir_all(root.join("crates/alpha")).unwrap();
    std::fs::write(root.join("crates/alpha/lib.rs"), "").unwrap();
    commit_fixture(&root);

    for brief in ["Read `crates/`.", "Read _the files in crates/_."] {
        assert!(
            validate(&root, "HEAD", brief).unwrap().is_empty(),
            "{brief}"
        );
        assert!(
            validate_dispatch(&root, "HEAD", brief, &[])
                .unwrap()
                .is_empty(),
            "{brief}"
        );
    }
    std::fs::remove_dir_all(root).unwrap();
}
