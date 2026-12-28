use quote::ToTokens;
use std::{
    fs,
    path::{Path, PathBuf},
};
use syn::{
    parse_file, spanned::Spanned, visit::Visit, Expr, ExprMethodCall, ItemMod, LitStr, Macro,
    Path as SynPath,
};

struct Scanner {
    violations: Vec<(usize, String)>,
}

impl Scanner {
    fn check_tokens(&mut self, tokens: proc_macro2::TokenStream, line: usize, removal: bool) {
        let text = tokens.to_string();
        let mentions = text.contains("SUBC_LAUNCH_NONCE") || text.contains("SUBC_LAUNCH_NONCE_ENV");
        if mentions && !removal {
            self.violations.push((
                line,
                format!("direct launch nonce environment read; use subc_os::launch_nonce()"),
            ));
        }
    }
}

impl<'ast> Visit<'ast> for Scanner {
    fn visit_item_mod(&mut self, node: &'ast ItemMod) {
        if node.attrs.iter().any(|attr| {
            attr.path().is_ident("cfg") && attr.meta.to_token_stream().to_string().contains("test")
        }) {
            return;
        }
        syn::visit::visit_item_mod(self, node);
    }
    fn visit_expr(&mut self, node: &'ast Expr) {
        if let Expr::Call(call) = node {
            let path = call.func.to_token_stream().to_string().replace(' ', "");
            if path.ends_with("::remove_var") || path.ends_with("::env_remove") {
                return;
            }
            let args = call.args.to_token_stream();
            if path.ends_with("::var")
                || path.ends_with("::var_os")
                || path.ends_with("::vars")
                || path.ends_with("::vars_os")
            {
                self.check_tokens(args, call.span().start().line, false);
            } else if args.to_string().contains("SUBC_LAUNCH_NONCE")
                || args.to_string().contains("SUBC_LAUNCH_NONCE_ENV")
            {
                self.check_tokens(args, call.span().start().line, false);
            }
        }
        syn::visit::visit_expr(self, node);
    }
    fn visit_expr_method_call(&mut self, node: &'ast ExprMethodCall) {
        let text = node.to_token_stream().to_string();
        if text.contains("vars")
            && (text.contains("SUBC_LAUNCH_NONCE") || text.contains("SUBC_LAUNCH_NONCE_ENV"))
        {
            self.violations.push((
                node.span().start().line,
                "direct launch nonce environment read; use subc_os::launch_nonce()".into(),
            ));
        }
        syn::visit::visit_expr_method_call(self, node);
    }
    fn visit_lit_str(&mut self, node: &'ast LitStr) {
        syn::visit::visit_lit_str(self, node);
    }
    fn visit_path(&mut self, node: &'ast SynPath) {
        syn::visit::visit_path(self, node);
    }
    fn visit_macro(&mut self, node: &'ast Macro) {
        let name = node
            .path
            .segments
            .last()
            .map(|s| s.ident.to_string())
            .unwrap_or_default();
        if name == "env" || name == "option_env" {
            self.check_tokens(node.tokens.clone(), node.span().start().line, false);
        }
        syn::visit::visit_macro(self, node);
    }
}

fn walk(dir: &Path, files: &mut Vec<PathBuf>) {
    for entry in fs::read_dir(dir).unwrap().flatten() {
        let path = entry.path();
        if path.is_dir() {
            walk(&path, files);
        } else if path.extension().is_some_and(|e| e == "rs")
            && path
                .file_name()
                .is_some_and(|n| n != "tests.rs" && !n.to_string_lossy().ends_with("_tests.rs"))
        {
            files.push(path);
        }
    }
}

fn scan_source(source: &str) -> Result<Vec<(usize, String)>, syn::Error> {
    let syntax = parse_file(source)?;
    // The scanner looks for this exact substring in token spellings. Keep
    // checking that every file parses, but don't walk trees that can't match.
    if !source.contains("SUBC_LAUNCH_NONCE") {
        return Ok(Vec::new());
    }
    let mut scanner = Scanner {
        violations: Vec::new(),
    };
    scanner.visit_file(&syntax);
    Ok(scanner.violations)
}

#[test]
fn launch_nonce_detector_reports_planted_reads() {
    let reads = [
        ("env::var", r#"std::env::var("SUBC_LAUNCH_NONCE")"#),
        ("env::var_os", r#"std::env::var_os("SUBC_LAUNCH_NONCE")"#),
        ("env::vars", "read(std::env::vars(), SUBC_LAUNCH_NONCE_ENV)"),
        (
            "env::vars_os",
            "read(std::env::vars_os(), SUBC_LAUNCH_NONCE_ENV)",
        ),
        ("string literal argument", r#"read("SUBC_LAUNCH_NONCE")"#),
        ("env!", r#"env!("SUBC_LAUNCH_NONCE")"#),
        ("option_env!", r#"option_env!("SUBC_LAUNCH_NONCE")"#),
        ("constant argument", "read(SUBC_LAUNCH_NONCE_ENV)"),
        (
            "qualified path argument",
            "read(crate::SUBC_LAUNCH_NONCE_ENV)",
        ),
        (
            "method call",
            "std::env::vars().find(|(key, _)| key == SUBC_LAUNCH_NONCE_ENV)",
        ),
    ];
    for (form, expression) in reads {
        let source = format!("fn planted() {{ let _ = {expression}; }}");
        assert!(
            !scan_source(&source).unwrap().is_empty(),
            "launch nonce detector missed planted {form} read"
        );
    }
    assert!(
        scan_source("fn allowed() { let _ = subc_os::launch_nonce(); }")
            .unwrap()
            .is_empty(),
        "launch nonce detector rejected the shared accessor"
    );
}

#[test]
fn production_sources_use_launch_nonce_accessor() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .to_path_buf();
    let mut files = Vec::new();
    walk(&root.join("crates"), &mut files);
    let mut failures = Vec::new();
    let mut visited = 0;
    for file in files {
        if !file
            .strip_prefix(root.join("crates"))
            .unwrap()
            .components()
            .any(|part| part.as_os_str() == "src" || part.as_os_str() == "prefrontal-runtime-tests")
        {
            continue;
        }
        let source = fs::read_to_string(&file).unwrap();
        let violations = scan_source(&source).unwrap_or_else(|error| {
            panic!("{}: cannot parse Rust source: {error}", file.display())
        });
        visited += 1;
        // This constructor shows the vault the launch nonce. See `vault_connection`.
        if source.contains("ClaustrumCredentialResolver::new(") {
            failures.push(format!(
                "{}: open the vault with VaultConnection or ClaustrumCredentialResolver::with_consumer",
                file.display()
            ));
        }
        for (line, message) in violations {
            failures.push(format!("{}:{line}: {message}", file.display()));
        }
    }
    // The production tree has 586 eligible files; allow modest shrinkage, not an empty scan.
    const MIN_PRODUCTION_FILES: usize = 550;
    assert!(
        visited >= MIN_PRODUCTION_FILES,
        "launch nonce scan visited {visited} production files; expected at least {MIN_PRODUCTION_FILES}"
    );
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}
