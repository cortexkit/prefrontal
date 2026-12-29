use super::*;

fn layer() -> AuthoredLayer {
    AuthoredLayer {
        slug: "review".into(),
        title: "Review".into(),
        summary: "Review pull requests".into(),
        prompt: "Prefer concise verdicts.".into(),
        body: json!({"prompt":"prompt.md", "capabilities":[], "skills":[], "flows":[]}),
        requires: None,
    }
}

#[test]
fn baseless_uses_private_role_and_checks_own_prompt() {
    let cache = BlobCache::new(std::path::PathBuf::new());
    let installed = InstalledPackages::default();
    let mut input = layer();
    input.slug = "a".repeat(114);
    let package = compile(&input, &installed, &cache)
        .unwrap()
        .checked_package()
        .unwrap();
    let revision = local::revision(&package).unwrap();
    assert_eq!(
        revision.payload.role,
        format!("local.persona-{}", input.slug)
    );
    assert_eq!(revision.payload.layers.len(), 1);
    assert_eq!(revision.templates.render(&json!({})).unwrap(), input.prompt);
    assert_eq!(
        resolved_dependencies(&package).unwrap(),
        Some(ResolvedDependencies::default())
    );
    input.prompt = "{% if false %}{{ options['typo'] }}{% endif %}".into();
    let error = compile(&input, &installed, &cache).unwrap_err();
    assert_eq!(error.code, "persona_template_invalid");
    assert_eq!(
        error.detail.unwrap()["errors"][0]["kind"],
        "undeclared_option"
    );
}

#[test]
fn folder_skill_entries_do_not_become_package_dependencies() {
    let cache = BlobCache::new(std::path::PathBuf::new());
    let installed = InstalledPackages::default();
    let mut input = layer();
    input.body["skills"] = json!([
        {"skill":"no-such-folder", "need":"mandatory"},
        {"skill":"notes", "need":"recommended", "delivery":"pinned"},
        {"skill":"checklists", "need":"optional", "delivery":"search"}
    ]);
    let package = compile(&input, &installed, &cache)
        .unwrap()
        .checked_package()
        .unwrap();
    assert_eq!(package.body["skills"], input.body["skills"]);
    assert_eq!(package.closure["requires"], json!({}));
    assert!(local::revision(&package).unwrap().payload.skills.is_empty());
    assert_eq!(
        resolved_dependencies(&package).unwrap(),
        Some(ResolvedDependencies::default())
    );
    verify_dependencies(&package, &installed).unwrap();

    input.requires = Some(BTreeMap::from([("notes".into(), "1.0.0".into())]));
    let error = compile(&input, &installed, &cache).unwrap_err();
    assert_eq!(error.detail.unwrap()["field"], "requires.packages");
}

#[test]
fn folder_skill_entries_do_not_accept_paths_or_reserved_keys() {
    let cache = BlobCache::new(std::path::PathBuf::new());
    let installed = InstalledPackages::default();
    let mut input = layer();
    for invalid_id in [
        ".",
        "..",
        "notes/",
        "a/b",
        " notes",
        "notes@example",
        "github:notes",
        "skill/v1/fake",
        "tool-plugin-notes-v1",
    ] {
        input.body["skills"] = json!([{"skill":invalid_id, "need":"mandatory"}]);
        let error = compile(&input, &installed, &cache).unwrap_err();
        assert_eq!(
            error.detail.unwrap()["field"],
            "body.skills[].skill",
            "{invalid_id}"
        );
    }
    input.body["skills"] =
        json!([{"skill":"notes", "need":"mandatory", "content_sha256":"a".repeat(64)}]);
    let error = compile(&input, &installed, &cache).unwrap_err();
    assert_eq!(
        error.detail.unwrap()["field"],
        "body.skills[].content_sha256"
    );
}

#[test]
fn composing_on_a_legacy_alias_requires_the_catalog_parent() {
    let cache = BlobCache::new(std::path::PathBuf::new());
    let installed = InstalledPackages::default();
    let mut authored = layer();
    for extends in ["base", "swe-head"] {
        authored.body["extends"] = json!(extends);
        let error = compile(&authored, &installed, &cache).unwrap_err();
        assert_eq!(error.code, "persona_base_unsupported");
    }
}
