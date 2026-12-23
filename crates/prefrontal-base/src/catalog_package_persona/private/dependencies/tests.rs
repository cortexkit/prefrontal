use super::super::{build, AuthoredLayer, Draft};
use super::*;
use crate::catalog_blob::digest;
use crate::catalog_consumer::tests::tar;

const VERSION: &str = "1.2.3";
const BASE: &str = "@cortexkit/persona-base";
const CHILD: &str = "@example/persona-child";
const FLOW: &str = "@example/flow-hello";
const SKILL: &str = "@example/skill-helper";
const GITHUB: &str = "github:owner/repo#helper";

fn pin(kind: PackageKind, name: &str) -> CatalogPin {
    CatalogPin {
        name: name.into(),
        version: VERSION.into(),
        kind,
        incarnation: None,
        manifest_sha256: String::new(),
        archive_sha256: String::new(),
        publisher_fingerprint: String::new(),
        publisher: None,
        root: false,
        github: None,
    }
}

fn persona(
    cache: &BlobCache,
    name: &str,
    mut body: Value,
    requires: Value,
    prompt: &str,
) -> CatalogPin {
    let mut pin = pin(PackageKind::Persona, name);
    for (field, default) in [
        ("prompt", json!("PROMPT.md")),
        ("capabilities", json!([])),
        ("flows", json!([])),
        ("skills", json!([])),
    ] {
        body.as_object_mut()
            .unwrap()
            .entry(field)
            .or_insert(default);
    }
    let manifest = serde_json::to_vec(&json!({"schema":"ck-package/v1", "name": name, "version":VERSION,
        "kind":"persona", "license":"MIT", "summary":"Test persona", "source":"https://example.test/",
        "forked_from":{"name":"@example/persona-source","version":"1.0.0"},
        "requires":{"capabilities":[], "packages":requires}, "body":body,
        "files":[{"path":"PROMPT.md", "bytes":prompt.len(), "sha256":digest(prompt.as_bytes())}]})).unwrap();
    let archive = tar(&[("ck.json", &manifest), ("PROMPT.md", prompt.as_bytes())]);
    pin.manifest_sha256 = digest(&manifest);
    pin.archive_sha256 = digest(&archive);
    super::super::super::package::validate_install_package(&pin, &manifest, &archive)
        .unwrap_or_else(|error| panic!("invalid catalog fixture {name}: {error:?}"));
    cache.store(&pin.manifest_sha256, &manifest).unwrap();
    cache.store(&pin.archive_sha256, &archive).unwrap();
    pin
}

/// Flows come from Automations' list, never as a pin.
fn active<'a>(installed: &'a InstalledPackages, packages: &'a [CatalogPin]) -> ActivePins<'a> {
    let (flows, pins): (Vec<_>, Vec<_>) = packages
        .iter()
        .partition(|package| package.kind == PackageKind::Flow);
    let flows = flows.into_iter().map(|flow| {
        let listed = crate::catalog_consumer::InstalledFlow {
            version: flow.version.clone(),
            title: None,
            summary: None,
        };
        (flow.name.clone(), listed)
    });
    ActivePins {
        installed,
        pins: pins
            .into_iter()
            .map(|pin| (pin.name.as_str(), pin))
            .collect(),
        flows: Some(Arc::new(flows.collect())),
    }
}

fn authored(extends: &str) -> AuthoredLayer {
    AuthoredLayer {
        slug: "private".into(),
        title: "Private".into(),
        summary: "Summary".into(),
        prompt: "Private {{ options.length }}".into(),
        requires: None,
        body: json!({"extends":extends, "prompt":"prompt.md", "capabilities":[],"skills":[],"flows":[]}),
    }
}

#[test]
fn freezes_ancestors_and_all_flow_and_skill_pins_from_dependency_only_layers() {
    let root = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let cache = BlobCache::new(root.path().join("blobs"));
    let installed = InstalledPackages::default();
    let commit = "1".repeat(40);
    let hash = "2".repeat(64);
    let mut git = pin(PackageKind::Skill, GITHUB);
    git.version = commit.clone();
    git.github = Some(
        serde_json::from_value(json!({"name":GITHUB,"commit":commit,"content_sha256":hash}))
            .unwrap(),
    );
    let base = persona(
        &cache,
        BASE,
        json!({"options":[{"id":"length", "title":"Length", "default":"short",
        "values":[{"id":"short","title":"Short"},{"id":"long","title":"Long"}]}],
        "flows":[{"flow":FLOW,"need":"mandatory"}], "skills":[{"skill":GITHUB,"need":"optional",
            "delivery":"search","commit":commit,"content_sha256":hash}]}),
        json!({(FLOW):"=1.2.3"}),
        "Base",
    );
    let child = persona(
        &cache,
        CHILD,
        json!({"extends":BASE,"skills":[{"skill":SKILL,"need":"recommended","delivery":"pinned"}]}),
        json!({(BASE):"^1.2.0", (SKILL):"=1.2.3"}),
        "Child\n",
    );
    let mut all = vec![
        base,
        child,
        pin(PackageKind::Flow, FLOW),
        pin(PackageKind::Skill, SKILL),
        git,
    ];
    let pins = active(&installed, &all);
    let read = read_layer(CHILD, VERSION, &pins, &cache).unwrap();
    assert_eq!(read.title, CHILD);
    assert_eq!(read.prompt, "Child\n");
    assert_eq!(
        read.requires,
        BTreeMap::from([
            (BASE.into(), VERSION.into()),
            (SKILL.into(), VERSION.into())
        ])
    );
    assert!(
        read_layer(BASE, VERSION, &pins, &cache)
            .unwrap()
            .legacy_persona_base
    );
    let input = authored(CHILD);
    let (package, option_provenance) = build(
        &input,
        "local:persona-private".into(),
        Some(CHILD),
        &pins,
        &cache,
    )
    .unwrap();
    let revision = crate::persona::private::revision(&package).unwrap();
    assert_eq!(revision.payload.role, "local.persona-private");
    assert_eq!(
        revision.payload.manifest["catalog_flows"][0]["need"],
        "mandatory"
    );
    assert_eq!(revision.payload.skills[0].name, SKILL);
    assert_eq!(
        revision
            .templates
            .render(&json!({"options":{"length":"long"}}))
            .unwrap(),
        "Base\nChild\nPrivate long"
    );
    assert_eq!(package.body, input.body);
    assert_eq!(package.closure["requires"], json!({(CHILD): VERSION}));
    let resolved = resolved_dependencies(&package).unwrap().unwrap();
    assert_eq!(
        resolved.packages,
        [BASE, CHILD, FLOW, SKILL]
            .into_iter()
            .map(|name| (name.into(), VERSION.into()))
            .collect()
    );
    assert_eq!(
        resolved.github_skills,
        vec![GitHubSkill {
            name: GITHUB.into(),
            commit: commit.clone(),
            content_sha256: hash
        }]
    );
    assert!(verify(&resolved, &pins).is_ok());
    assert!(Draft {
        package,
        revision,
        option_provenance
    }
    .finish()
    .is_ok());

    let no_flow: Vec<_> = all.iter().filter(|pin| pin.name != FLOW).cloned().collect();
    let error = verify(&resolved, &active(&installed, &no_flow)).unwrap_err();
    assert_eq!(error.code, "persona_dependency_missing");
    assert_eq!(
        error.detail.unwrap(),
        json!({"package":FLOW,"version":VERSION})
    );
    let mut newer = all.clone();
    for package in &mut newer[..4] {
        package.version = "2.0.0".into();
    }
    newer[4].version = "4".repeat(40);
    newer[4].github = Some(
        serde_json::from_value(
            json!({"name":GITHUB,"commit":"4".repeat(40),"content_sha256":"3".repeat(64)}),
        )
        .unwrap(),
    );
    assert!(
        verify(&resolved, &active(&installed, &newer)).is_ok(),
        "updates of what a persona names must not take the persona away"
    );
    let mut unread = active(&installed, &all);
    unread.flows = None;
    let error = verify(&resolved, &unread).unwrap_err();
    assert_eq!(error.code, "catalog_read_pending");
    assert_eq!(
        error.detail.unwrap(),
        json!({"package":FLOW,"retry_after_ms":1000})
    );
    let no_skill: Vec<_> = all
        .iter()
        .filter(|pin| pin.name != GITHUB)
        .cloned()
        .collect();
    let error = verify(&resolved, &active(&installed, &no_skill)).unwrap_err();
    assert_eq!(
        error.detail.unwrap(),
        json!({"package":GITHUB,"version":commit})
    );
    all[0].version = "2.0.0".into();
    let error = read_layer(CHILD, VERSION, &active(&installed, &all), &cache).unwrap_err();
    assert_eq!(
        error.detail.unwrap(),
        json!({"package":BASE,"version":"^1.2.0"})
    );
}

#[test]
fn refuses_catalog_roles_delegates_and_a_fourth_ancestor() {
    let root = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let cache = BlobCache::new(root.path().join("blobs"));
    let installed = InstalledPackages::default();
    let role = "@example/role-worker";
    let delegated = "@example/persona-delegated";
    let role_based = "@example/persona-role-based";
    let mut all = vec![
        pin(PackageKind::Role, role),
        persona(
            &cache,
            delegated,
            json!({"delegates_to":{"prefrontal/worker.swe@1":role}}),
            json!({(role):"=1.2.3"}),
            "Delegate",
        ),
        persona(
            &cache,
            role_based,
            json!({"extends":role}),
            json!({(role):"=1.2.3"}),
            "Role based",
        ),
    ];
    let names = [
        "@example/persona-1",
        "@example/persona-2",
        "@example/persona-3",
        "@example/persona-4",
    ];
    for (i, name) in names.iter().enumerate() {
        let (body, requires) = i.checked_sub(1).map_or((json!({}), json!({})), |parent| {
            (
                json!({"extends":names[parent]}),
                json!({(names[parent]):"=1.2.3"}),
            )
        });
        all.push(persona(&cache, name, body, requires, name));
    }
    let pins = active(&installed, &all);
    for (head, unsupported) in [(delegated, delegated), (role_based, role)] {
        let error = read_layer(head, VERSION, &pins, &cache).unwrap_err();
        assert_eq!(error.code, "persona_base_unsupported");
        assert_eq!(error.detail.unwrap(), json!({"package":unsupported}));
    }
    let compile = |name| {
        let mut input = authored(name);
        input.prompt = "Own prompt".into();
        let (package, option_provenance) = build(
            &input,
            "local:persona-private".into(),
            Some(name),
            &pins,
            &cache,
        )?;
        let revision = crate::persona::private::revision(&package)?;
        Draft {
            package,
            revision,
            option_provenance,
        }
        .finish()
    };
    assert!(compile(names[2]).is_ok());
    let error = compile(names[3]).unwrap_err();
    assert_eq!(error.code, "persona_chain_too_deep");
    assert_eq!(error.detail.unwrap(), json!({"depth":4}));
    assert_eq!(
        compile(role_based).unwrap_err().code,
        "persona_base_unsupported"
    );
}

#[test]
fn a_prerelease_of_a_later_version_is_not_another_major_version() {
    for (old, new, expected) in [
        ("1.2.3", "1.3.0", true),
        ("1.2.3", "1.3.0-beta.1", true),
        ("1.2.3", "2.0.0", false),
        ("1.2.3", "2.0.0-beta.1", false),
        ("2.0.0-beta.1", "2.0.0-beta.2", true),
        // `^` treats each minor version before 1.0.0 as a major one.
        ("0.1.0", "0.1.1", true),
        ("0.1.0", "0.2.0", false),
    ] {
        let version = |text| semver::Version::parse(text).unwrap();
        assert_eq!(
            compatible(&version(old), &version(new)),
            expected,
            "{old} to {new}"
        );
    }
}
