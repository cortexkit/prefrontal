use quote::ToTokens;
use std::{fs, path::Path};
use syn::{spanned::Spanned, visit::Visit, Item, UseTree};

const CONSTRUCTORS: &[&str] = &[
    "Command::new",
    "Command::git",
    "Command::git_with_executable",
];

#[derive(Default)]
struct Scanner {
    violations: Vec<String>,
    constructors: usize,
}

fn test_only(item: &Item) -> bool {
    let attrs = match item {
        Item::Mod(x) => &x.attrs,
        Item::Fn(x) => &x.attrs,
        Item::Impl(x) => &x.attrs,
        Item::Use(x) => &x.attrs,
        Item::Macro(x) => &x.attrs,
        _ => return false,
    };
    attrs.iter().any(|a| {
        let text = a.meta.to_token_stream().to_string().replace(' ', "");
        matches!(
            text.as_str(),
            "cfg(test)" | r#"cfg(any(test,feature="test-support"))"#
        ) || all_requires_test(&text)
    })
}

/// `cfg(all(test, windows))` and the like compile only under test, so a
/// platform-specific test module counts as test code too.
fn all_requires_test(text: &str) -> bool {
    let Some(inner) = text
        .strip_prefix("cfg(all(")
        .and_then(|rest| rest.strip_suffix("))"))
    else {
        return false;
    };
    let mut depth = 0;
    let mut start = 0;
    for (index, ch) in inner.char_indices() {
        match ch {
            '(' => depth += 1,
            ')' => depth -= 1,
            ',' if depth == 0 => {
                if &inner[start..index] == "test" {
                    return true;
                }
                start = index + 1;
            }
            _ => {}
        }
    }
    &inner[start..] == "test"
}

fn imported_paths(tree: &UseTree, prefix: &str, paths: &mut Vec<String>) {
    match tree {
        UseTree::Path(p) => imported_paths(&p.tree, &format!("{prefix}{}::", p.ident), paths),
        UseTree::Name(n) => paths.push(format!("{prefix}{}", n.ident)),
        UseTree::Rename(n) => paths.push(format!("{prefix}{}", n.ident)),
        UseTree::Glob(_) => paths.push(format!("{prefix}*")),
        UseTree::Group(g) => {
            for t in &g.items {
                imported_paths(t, prefix, paths);
            }
        }
    }
}

impl Scanner {
    fn macro_imports(&mut self, tokens: proc_macro2::TokenStream) {
        let tokens: Vec<_> = tokens.into_iter().collect();
        for (index, token) in tokens.iter().enumerate() {
            if let proc_macro2::TokenTree::Group(group) = token {
                self.macro_imports(group.stream());
            }
            if matches!(token, proc_macro2::TokenTree::Ident(name) if name == "use") {
                let statement: proc_macro2::TokenStream = tokens[index..].iter().take_while(|token| {
                    !matches!(token, proc_macro2::TokenTree::Punct(p) if p.as_char() == ';')
                }).cloned().chain(std::iter::once(proc_macro2::TokenTree::Punct(proc_macro2::Punct::new(';', proc_macro2::Spacing::Alone)))).collect();
                if let Ok(item) = syn::parse2::<syn::ItemUse>(statement) {
                    self.visit_item_use(&item);
                }
            }
        }
    }
    fn raw_path(&mut self, path: &str, line: usize) {
        if path == "process::Command"
            || path.ends_with("::process::Command")
            || path.starts_with("process::Command::")
            || path.contains("::process::Command::")
            || path.contains("prefrontal_process::native_git_command")
        {
            self.violations.push(format!(
                "line {line}: {path}: use prefrontal_process's disclaimed builder"
            ));
        }
    }
}

impl<'ast> Visit<'ast> for Scanner {
    fn visit_item(&mut self, item: &'ast Item) {
        if !test_only(item) {
            syn::visit::visit_item(self, item);
        }
    }
    fn visit_item_use(&mut self, item: &'ast syn::ItemUse) {
        let mut paths = Vec::new();
        imported_paths(&item.tree, "", &mut paths);
        for path in paths {
            self.raw_path(&path, item.span().start().line);
            if path == "process"
                || path == "process::*"
                || path.ends_with("::process")
                || path.ends_with("::process::*")
            {
                self.violations.push(format!(
                    "line {}: raw process namespace import {path}",
                    item.span().start().line
                ));
            }
        }
    }
    fn visit_path(&mut self, path: &'ast syn::Path) {
        self.raw_path(
            &path.to_token_stream().to_string().replace(' ', ""),
            path.span().start().line,
        );
        syn::visit::visit_path(self, path);
    }
    fn visit_expr_call(&mut self, call: &'ast syn::ExprCall) {
        let path = call.func.to_token_stream().to_string().replace(' ', "");
        if CONSTRUCTORS
            .iter()
            .any(|&constructor| path.ends_with(constructor))
        {
            self.constructors += 1;
        }
        syn::visit::visit_expr_call(self, call);
    }
    fn visit_macro(&mut self, mac: &'ast syn::Macro) {
        // Core's composition root expands domain declarations from macro_rules
        // bodies. Visit those tokens too; an AST-only scan would miss their spawns.
        let text = mac.tokens.to_string().replace(' ', "");
        self.macro_imports(mac.tokens.clone());
        self.raw_path(&text, mac.span().start().line);
        self.constructors += CONSTRUCTORS
            .iter()
            .map(|constructor| text.matches(&format!("{constructor}(")).count())
            .sum::<usize>();
    }
}

fn scan(source: &str) -> Scanner {
    let syntax = syn::parse_file(source).expect("parse Rust source for spawn census");
    let mut scanner = Scanner::default();
    scanner.visit_file(&syntax);
    scanner
}

fn walk(path: &Path, files: &mut Vec<std::path::PathBuf>) {
    for entry in fs::read_dir(path).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            if path
                .file_name()
                .is_some_and(|name| name != "runtime_tests" && name != "test_runtime")
            {
                walk(&path, files);
            }
        } else if path.extension().is_some_and(|e| e == "rs") {
            let name = path.file_name().unwrap().to_string_lossy();
            if name != "tests.rs" && !name.ends_with("_tests.rs") {
                files.push(path);
            }
        }
    }
}

fn walk_test_sources(path: &Path, files: &mut Vec<std::path::PathBuf>) {
    for entry in fs::read_dir(path).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            walk_test_sources(&path, files);
        } else if path.extension().is_some_and(|extension| extension == "rs") {
            files.push(path);
        }
    }
}

fn test_target_path_violations(source: &str) -> Vec<&'static str> {
    let mut violations = Vec::new();
    let cargo_binary_paths = source.matches("CARGO_BIN_EXE_").count();
    let staged_cargo_paths = source.matches("stage_test_binary(").count();
    if cargo_binary_paths != staged_cargo_paths {
        violations.push("Cargo-provided test binaries must pass through stage_test_binary");
    }

    let current_executables = source.matches("current_exe()").count();
    let module_or_disclaimed_source = source.contains("\"program\"")
        || source.contains("subc.jsonc")
        || source.contains("prefrontal_process");
    let staged_current_executables = source.matches("stage_disclaimed_binary(").count();
    if module_or_disclaimed_source && current_executables != staged_current_executables {
        violations.push(
            "test executables used as disclaimed children or supervised modules must pass through stage_disclaimed_binary",
        );
    }

    let names_cargo_output = source.contains("target/debug")
        || source.contains("target/release")
        || source.contains("CARGO_TARGET_DIR")
        || source.contains(".join(\"target\")")
        || source.contains(".join(\"target/");
    if source.contains("\"program\"")
        && names_cargo_output
        && !source.contains("stage_test_binary(")
        && !source.contains("stage_disclaimed_binary(")
        && !source.contains("cached_sibling_binary_with_target(")
        && !source.contains("build_sibling_binary(")
    {
        violations.push("module program paths must not point directly into Cargo target output");
    }
    violations
}

#[test]
fn census_detector_rejects_raw_builders_including_aliases_and_macros() {
    for source in [
        "fn f() { std::process::Command::new(\"sh\"); }",
        "fn f() { tokio::process::Command::new(\"sh\"); }",
        "fn f() { prefrontal_process::native_git_command(); }",
        "use std::process::{Stdio, Command as Native}; fn f() { Native::new(\"sh\"); }",
        "use tokio::process::*; fn f() { Command::new(\"sh\"); }",
        "use std as native; use native::{process::Command}; fn f() { Command::new(\"sh\"); }",
        "use tokio as native; use native::process as proc; fn f() { proc::Command::new(\"sh\"); }",
        "macro_rules! f { () => { fn f() { std::process::Command::new(\"sh\"); } }; }",
        "macro_rules! f { () => { fn f() { use std::{process::{Stdio, Command as Native}}; Native::new(\"sh\"); } }; }",
        "macro_rules! f { () => { fn f() { use tokio::{process::Command}; Command::new(\"sh\"); } }; }",
    ] {
        assert!(
            !scan(source).violations.is_empty(),
            "missed raw spawn: {source}"
        );
    }
    assert!(scan("use prefrontal_process::Command; fn f() { Command::new(\"sh\"); } #[cfg(test)] mod tests { use std::process::Command; }").violations.is_empty());
    assert!(scan("#[cfg(all(test, windows))] mod tests { fn f() { std::process::Command::new(\"cmd.exe\"); } }").violations.is_empty());
    assert!(!scan(
        "#[cfg(all(testing, windows))] mod m { fn f() { std::process::Command::new(\"sh\"); } }"
    )
    .violations
    .is_empty());
    let git = scan("fn f() { prefrontal_process::Command::git(); prefrontal_process::Command::git_with_executable(\"git\"); } macro_rules! git { () => { prefrontal_process::Command::git(); }; }");
    assert!(git.violations.is_empty());
    assert_eq!(git.constructors, 3);
}

#[test]
fn runtime_process_constructors_use_disclaimed_helper() {
    let crates = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
    let mut files = Vec::new();
    // Include delegated launches: worktree isolation's copy and diff backends
    // launch git in cortexkit-cow.
    for package in [
        "prefrontal-core-module",
        "prefrontal-ground",
        "prefrontal-runners",
        "prefrontal-base",
        "prefrontal-campaign",
        "prefrontal-core",
        "prefrontal-core-store",
        "cortexkit-cow",
    ] {
        walk(&crates.join(package).join("src"), &mut files);
    }
    assert!(
        files.len() > 300,
        "spawn census must inspect the production tree"
    );
    let mut failures = Vec::new();
    let mut constructors = 0;
    for file in files {
        let scanner = scan(&fs::read_to_string(&file).unwrap());
        constructors += scanner.constructors;
        failures.extend(
            scanner
                .violations
                .into_iter()
                .map(|v| format!("{}: {v}", file.display())),
        );
    }
    // A scan that suddenly finds far fewer launches has stopped seeing them, and
    // would pass every rule. The floor is a little under today's number.
    assert!(
        constructors >= 40,
        "spawn census found only {constructors} runtime constructors"
    );
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[test]
fn disclaimed_test_binaries_are_staged_before_launch() {
    let crates = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
    let mut files = Vec::new();
    for package in ["prefrontal-core-module", "prefrontal-runtime-tests"] {
        let before = files.len();
        walk_test_sources(&crates.join(package).join("tests"), &mut files);
        assert!(
            files.len() > before,
            "spawn source scan must inspect the test files of {package}"
        );
    }

    let mut failures = Vec::new();
    for file in files {
        let source = fs::read_to_string(&file).unwrap();
        failures.extend(
            test_target_path_violations(&source)
                .into_iter()
                .map(|violation| format!("{}: {violation}", file.display())),
        );
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[test]
fn test_binary_path_scan_rejects_unstaged_launches() {
    assert!(
        !test_target_path_violations("let module = env!(\"CARGO_BIN_EXE_ck-core\");").is_empty()
    );
    assert!(!test_target_path_violations(
        "json!({\"program\": std::env::current_exe().unwrap()});"
    )
    .is_empty());
    assert!(
        !test_target_path_violations("json!({\"program\": \"target/debug/ck-core\"});").is_empty()
    );

    assert!(test_target_path_violations(
        "stage_test_binary(Path::new(env!(\"CARGO_BIN_EXE_ck-core\")));"
    )
    .is_empty());
    assert!(test_target_path_violations(
        "let executable = stage_disclaimed_binary(&std::env::current_exe().unwrap()); json!({\"program\": executable});"
    )
    .is_empty());
}
