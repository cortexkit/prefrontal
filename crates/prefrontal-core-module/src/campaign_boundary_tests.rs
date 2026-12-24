use proc_macro2::{Delimiter, Span, TokenStream, TokenTree};
use std::{collections::BTreeSet, fs, path::Path};
use syn::UseTree;

const CAMPAIGN_DIRS: &[&str] = &["campaign", "consult", "spec", "gather_evidence"];
const CAMPAIGN_FILES: &[&str] = &["campaign_waits.rs", "gather_prompt.rs"];

fn is_campaign_module(name: &str) -> bool {
    CAMPAIGN_DIRS.contains(&name)
        || CAMPAIGN_FILES
            .iter()
            .any(|file| file.strip_suffix(".rs") == Some(name))
}

fn ident(token: &TokenTree) -> Option<String> {
    let TokenTree::Ident(name) = token else {
        return None;
    };
    Some(name.to_string().trim_start_matches("r#").to_owned())
}

fn followed_by_colons(tokens: &[TokenTree], index: usize) -> bool {
    matches!(tokens.get(index + 1), Some(TokenTree::Punct(p)) if p.as_char() == ':')
        && matches!(tokens.get(index + 2), Some(TokenTree::Punct(p)) if p.as_char() == ':')
}

fn group_roots(group: syn::UseGroup, report: &mut impl FnMut(String, Span, Option<String>)) {
    for item in group.items {
        match item {
            UseTree::Path(path) => report(path.ident.to_string(), path.ident.span(), None),
            UseTree::Name(name) => report(name.ident.to_string(), name.ident.span(), None),
            UseTree::Rename(rename) => report(
                rename.ident.to_string(),
                rename.ident.span(),
                Some(rename.rename.to_string()),
            ),
            UseTree::Group(group) => group_roots(group, report),
            UseTree::Glob(glob) => report("*".into(), glob.star_token.span, None),
        }
    }
}

fn scan(tokens: TokenStream, aliases: &mut BTreeSet<String>, violations: &mut Vec<String>) {
    let tokens: Vec<_> = tokens.into_iter().collect();
    for (index, token) in tokens.iter().enumerate() {
        if let TokenTree::Group(group) = token {
            // Macro bodies also contain Rust paths; comments and literals cannot
            // produce identifier tokens, even when they contain canonical paths.
            scan(group.stream(), aliases, violations);
        }
        let Some(root) = ident(token) else { continue };
        if root == "crate" && tokens.get(index + 1).and_then(ident).as_deref() == Some("as") {
            if let Some(alias) = tokens.get(index + 2).and_then(ident) {
                aliases.insert(alias);
            }
        }
        let crate_root = root == "crate" || aliases.contains(&root);
        if !(crate_root || matches!(root.as_str(), "super" | "self"))
            || !followed_by_colons(&tokens, index)
        {
            continue;
        }
        let mut report = |name: String, span: Span, alias: Option<String>| {
            let name = name.trim_start_matches("r#");
            if crate_root && name == "self" {
                if let Some(alias) = alias {
                    aliases.insert(alias.trim_start_matches("r#").to_owned());
                }
            }
            if is_campaign_module(name) || (name == "*" && crate_root) {
                violations.push(format!("line {}: {root}::{name}", span.start().line));
            }
        };
        match tokens.get(index + 3) {
            Some(TokenTree::Group(group)) if group.delimiter() == Delimiter::Brace => {
                if let Ok(UseTree::Group(tree)) =
                    syn::parse2(TokenStream::from(TokenTree::Group(group.clone())))
                {
                    group_roots(tree, &mut report);
                }
            }
            Some(TokenTree::Ident(name)) => report(name.to_string(), name.span(), None),
            Some(TokenTree::Punct(star)) if star.as_char() == '*' => {
                report("*".into(), star.span(), None);
            }
            _ => {}
        }
    }
}

fn upward_paths(source: &str) -> Vec<String> {
    let tokens: TokenStream = source
        .parse()
        .expect("tokenize Rust source for campaign census");
    let mut aliases = BTreeSet::new();
    let mut paths = Vec::new();
    scan(tokens.clone(), &mut aliases, &mut paths);
    if !aliases.is_empty() {
        // An alias can be declared after the path that uses it.
        paths.clear();
        scan(tokens, &mut aliases, &mut paths);
    }
    paths
}

fn scan_directory(root: &Path, directory: &Path, count: &mut usize, violations: &mut Vec<String>) {
    for entry in fs::read_dir(directory).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            scan_directory(root, &path, count, violations);
        } else if path.extension().is_some_and(|ext| ext == "rs") {
            *count += 1;
            let source = fs::read_to_string(&path).unwrap();
            violations.extend(
                upward_paths(&source)
                    .into_iter()
                    .map(|edge| format!("{}:{edge}", path.strip_prefix(root).unwrap().display())),
            );
        }
    }
}

fn names_campaign_dependency(manifest: &toml::Table, workspace_deps: &toml::Table) -> bool {
    const CAMPAIGN: &str = "prefrontal-campaign";
    for section in ["dependencies", "dev-dependencies", "build-dependencies"] {
        if let Some(deps) = manifest.get(section).and_then(toml::Value::as_table) {
            for (name, dep) in deps {
                let dep = if dep.get("workspace").and_then(toml::Value::as_bool) == Some(true) {
                    workspace_deps.get(name).unwrap_or(dep)
                } else {
                    dep
                };
                if dep
                    .get("package")
                    .and_then(toml::Value::as_str)
                    .unwrap_or(name)
                    == CAMPAIGN
                {
                    return true;
                }
            }
        }
    }
    manifest
        .get("target")
        .and_then(toml::Value::as_table)
        .is_some_and(|targets| {
            targets
                .values()
                .filter_map(toml::Value::as_table)
                .any(|target| names_campaign_dependency(target, workspace_deps))
        })
}

#[test]
fn base_has_no_upward_campaign_edges() {
    let workspace_deps = toml::from_str(
        r#"renamed = { package = "prefrontal-campaign", path = "crates/prefrontal-campaign" }"#,
    )
    .unwrap();
    for manifest in [
        "[dependencies]\nprefrontal-campaign = { path = '../prefrontal-campaign' }",
        "[dev-dependencies]\nrenamed.workspace = true",
        "[target.'cfg(unix)'.build-dependencies]\nrenamed.package = 'prefrontal-campaign'",
    ] {
        assert!(names_campaign_dependency(
            &toml::from_str(manifest).unwrap(),
            &workspace_deps,
        ));
    }
    let workspace: toml::Value = toml::from_str(include_str!("../../../Cargo.toml")).unwrap();
    for (name, manifest) in [
        ("ground", include_str!("../../prefrontal-ground/Cargo.toml")),
        (
            "runners",
            include_str!("../../prefrontal-runners/Cargo.toml"),
        ),
        ("base", include_str!("../../prefrontal-base/Cargo.toml")),
    ] {
        assert!(
            !names_campaign_dependency(
                &toml::from_str(manifest).unwrap(),
                workspace["workspace"]["dependencies"].as_table().unwrap(),
            ),
            "{name} has a Cargo dependency on campaign",
        );
    }

    for source in [
        "use crate::spec as specs;",
        "pub use crate::{clock, consult::{self, budget}};",
        "fn f() { let _ = super::super::campaign_waits::wait; }",
        "macro_rules! f { () => { $crate::gather_prompt::build() }; }",
        "use base::gather_evidence; use crate as base;",
        "use base::campaign; use crate::{self as base, clock};",
    ] {
        assert!(!upward_paths(source).is_empty(), "missed: {source}");
    }
    assert!(upward_paths(
        r#"
        pub mod campaign;
        use prefrontal_core::{campaign::spec, consult};
        const CATALOG_PATH: &str = "crate::spec::producer";
        // use crate::campaign;
    "#
    )
    .is_empty());

    let mut violations = Vec::new();
    for name in ["prefrontal-ground", "prefrontal-runners", "prefrontal-base"] {
        let root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("..")
            .join(name)
            .join("src");
        let mut count = 0;
        scan_directory(&root, &root, &mut count, &mut violations);
        assert!(count > 0, "no {name} sources scanned");
    }
    violations.sort();
    assert!(
        violations.is_empty(),
        "base names campaign modules:\n{}",
        violations.join("\n")
    );
}
