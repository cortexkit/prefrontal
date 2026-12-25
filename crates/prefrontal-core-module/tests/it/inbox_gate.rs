//! Campaign gate for moving producer families to the agent inbox.
//!
//! The family manifest (`prefrontal_core_module::inbox::manifest`) has one row
//! per producer family. This test enumerates every legacy injection call site
//! in non-test source under `crates/` and checks that each
//! row's status matches the code:
//! - a `Moved` row whose site still exists fails, naming the site;
//! - a `Pending` or `Excluded` row whose site no longer exists fails;
//! - an enumerated site no row lists fails;
//! - a row without a group fails;
//! - once group (f) turns on `CAMPAIGN_COMPLETE_CHECK`, any `Pending` row fails.
//!
//! A call site is keyed by (file, enclosing function, token). Standalone SQL
//! under a crate's `src/` uses `<sql>` in place of a function. The tokens are:
//! - the effect-type literals `"prompt_session"`, `"notify_parent"`,
//!   `"renudge_parent"` and their SQL spellings `'prompt_session'`,
//!   `'notify_parent'`, `'renudge_parent'`;
//! - the identifiers `PROMPT_SESSION_EFFECT_TYPE`, `WAKE_EFFECT_TYPES`,
//!   `queue_agent_delivery_with_session`, `OP_SESSION_SEND`, `create_for_source`
//!   and the llm-runner consumer's send entry points `send_worker_turn`,
//!   `send_frozen`, `send_recorded`, `send_for_run`, `send_inheriting_tools`,
//!   `send_with_tool_declarations` and `send_short_*`;
//! - a call to `enqueue_wake_fire`, keyed with the `WakeSourceKind::<Variant>`
//!   found in its arguments, so two families calling it in one file have
//!   distinct keys. A call without a literal kind is keyed
//!   `enqueue_wake_fire(?)`.
//!
//! Bare `send` is not a token: channel, socket and trait `send` calls share the
//! name. That is why the consumer's own `send` is named `send_worker_turn`.
//!
//! Not enumerated: `tests/` directories, `#[cfg(test)]` modules and items
//! (including test files a `#[cfg(test)] mod x;` pulls in), `#[test]`
//! functions, `*.test.ts` files, comments, `use` imports, the manifest itself,
//! and the defining item of a token (a `fn` of that name, or a `const`/`static`
//! of that name with its initializer).
//!
//! Rust is parsed with `syn`. TypeScript has few sites, so it is scanned
//! textually after removing comments, and its enclosing function is the nearest
//! less-indented function, method or declaration header above the hit.

use prefrontal_core_module::inbox::family_a::CoreTemplates;
use prefrontal_core_module::inbox::manifest::{
    self, FamilyRow, Group, Site, Status, CAMPAIGN_COMPLETE_CHECK,
};
use prefrontal_core_module::inbox::render::{RenderMode, TemplateCatalog};
use proc_macro2::{Delimiter, Span, TokenStream, TokenTree};
use serde_json::Map;
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use syn::visit::Visit;

/// Effect types whose literals are tokens, in both quoting forms.
const EFFECT_TYPES: [&str; 3] = ["prompt_session", "notify_parent", "renudge_parent"];

/// Identifier tokens. `send_short_*` is matched by prefix in [`ident_token`].
const IDENT_TOKENS: &[&str] = &[
    "PROMPT_SESSION_EFFECT_TYPE",
    "WAKE_EFFECT_TYPES",
    "queue_agent_delivery_with_session",
    "OP_SESSION_SEND",
    "send_worker_turn",
    "send_frozen",
    "send_recorded",
    "send_for_run",
    "send_inheriting_tools",
    "send_with_tool_declarations",
    "create_for_source",
];
const SEND_SHORT_PREFIX: &str = "send_short_";
const ENQUEUE_WAKE_FIRE: &str = "enqueue_wake_fire";
/// The key of an `enqueue_wake_fire` call whose kind is not a literal path.
const ENQUEUE_NON_LITERAL: &str = "enqueue_wake_fire(?)";

fn ident_token(name: &str) -> bool {
    IDENT_TOKENS.contains(&name)
        || (name.len() > SEND_SHORT_PREFIX.len() && name.starts_with(SEND_SHORT_PREFIX))
}

/// One enumerated occurrence of a token.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Hit {
    file: String,
    function: String,
    token: String,
    line: usize,
}

type Key = (String, String, String);

impl Hit {
    fn key(&self) -> Key {
        (self.file.clone(), self.function.clone(), self.token.clone())
    }
}

fn site_key(site: &Site) -> Key {
    (
        site.file.to_string(),
        site.function.to_string(),
        site.token.to_string(),
    )
}

// ---------------------------------------------------------------------------
// Collecting source files
// ---------------------------------------------------------------------------

fn repository_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .expect("repository root")
}

/// Source files under `dir`, as (repository-relative path, text). Skips build
/// output, installed dependencies, hidden directories and `tests/`-style
/// directories.
fn source_files(root: &Path, dir: &Path, out: &mut Vec<(String, String)>) {
    let entries = std::fs::read_dir(dir).unwrap_or_else(|error| panic!("{dir:?}: {error}"));
    for entry in entries {
        let entry = entry.expect("directory entry");
        let path = entry.path();
        let name = entry.file_name().to_string_lossy().into_owned();
        let kind = entry.file_type().expect("file type");
        if kind.is_dir() {
            if name.starts_with('.')
                || matches!(name.as_str(), "target" | "node_modules" | "dist")
                || TEST_DIRECTORIES.contains(&name.as_str())
            {
                continue;
            }
            source_files(root, &path, out);
        } else if kind.is_file()
            && (is_rust(&name) || is_typescript(&name) || name.ends_with(".sql"))
        {
            let relative = path
                .strip_prefix(root)
                .expect("path under the repository root")
                .to_string_lossy()
                .replace('\\', "/");
            if name.ends_with(".sql") && !is_live_sql(&relative) {
                continue;
            }
            let text =
                std::fs::read_to_string(&path).unwrap_or_else(|error| panic!("{path:?}: {error}"));
            out.push((relative, text));
        }
    }
}

fn is_rust(name: &str) -> bool {
    name.ends_with(".rs")
}

fn is_live_sql(path: &str) -> bool {
    let mut parts = path.splitn(4, '/');
    parts.next() == Some("crates")
        && parts.nth(1) == Some("src")
        && path.ends_with(".sql")
        // Startup index definitions are schema, like the migrations they came
        // from: an index predicate names a kind without sending one.
        && !path.starts_with("crates/prefrontal-core-store/src/startup_indexes/")
}

const TEST_DIRECTORIES: [&str; 5] = [
    "tests",
    "test",
    "__tests__",
    "runtime_tests",
    "test_runtime",
];

/// The manifest spells every site's token as a string literal; it is the
/// table of call sites, not one of them.
const MANIFEST_DIRECTORY: &str = "crates/prefrontal-runners/src/inbox/manifest/";

fn in_test_directory(path: &str) -> bool {
    let mut components: Vec<&str> = path.split('/').collect();
    components.pop();
    components
        .iter()
        .any(|component| TEST_DIRECTORIES.contains(component))
}

fn is_typescript(name: &str) -> bool {
    let typescript = [".ts", ".tsx", ".mts", ".cts"]
        .iter()
        .any(|suffix| name.ends_with(suffix));
    typescript
        && !name.ends_with(".d.ts")
        && ![".test.ts", ".test.tsx", ".spec.ts", ".spec.tsx"]
            .iter()
            .any(|suffix| name.ends_with(suffix))
}

/// Every scanned source file in the repository, read once per test binary.
fn repository_files() -> &'static [(String, String)] {
    static FILES: OnceLock<Vec<(String, String)>> = OnceLock::new();
    FILES.get_or_init(|| {
        let root = repository_root();
        let mut files = Vec::new();
        source_files(&root, &root.join("crates"), &mut files);
        files.sort();
        files
    })
}

/// Every enumerated site in the repository, scanned once per test binary.
fn repository_hits() -> &'static [Hit] {
    static HITS: OnceLock<Vec<Hit>> = OnceLock::new();
    HITS.get_or_init(|| {
        scan(repository_files())
            .unwrap_or_else(|errors| panic!("scan failed:\n{}", errors.join("\n")))
    })
}

// ---------------------------------------------------------------------------
// Enumeration
// ---------------------------------------------------------------------------

/// Enumerate every site in `files` (repository-relative path, text). A Rust
/// file that does not parse is an error rather than a silent skip. Files under
/// a test directory are skipped here as well as by the directory walk, so a
/// fixture path gets the same treatment as a file on disk.
fn scan(files: &[(String, String)]) -> Result<Vec<Hit>, Vec<String>> {
    let mut errors = Vec::new();
    let mut parsed = BTreeMap::new();
    let mut hits = Vec::new();
    for (path, text) in files {
        if in_test_directory(path) || path.starts_with(MANIFEST_DIRECTORY) {
            continue;
        }
        if is_rust(path) {
            match syn::parse_file(text) {
                Ok(file) => {
                    parsed.insert(path.clone(), file);
                }
                Err(error) => errors.push(format!("{path}: does not parse: {error}")),
            }
        } else if is_typescript(path) {
            scan_typescript(path, text, &mut hits);
        } else if is_live_sql(path) {
            scan_sql(path, text, &mut hits);
        }
    }
    let test_only = test_only_files(&parsed);
    for (path, file) in &parsed {
        if test_only.contains(path) {
            continue;
        }
        let mut scanner = RustScan {
            file: path,
            context: Vec::new(),
            owners: Vec::new(),
            hits: &mut hits,
        };
        scanner.visit_file(file);
    }
    if !errors.is_empty() {
        return Err(errors);
    }
    hits.sort();
    Ok(hits)
}

/// `#[cfg(test)]`, or `#[cfg(all(..., test, ...))]`: compiled only for tests.
fn cfg_test(attrs: &[syn::Attribute]) -> bool {
    attrs.iter().any(|attr| {
        if !attr.path().is_ident("cfg") {
            return false;
        }
        let syn::Meta::List(list) = &attr.meta else {
            return false;
        };
        cfg_predicate_is_test(&compact(&list.tokens))
    })
}

fn compact(tokens: &TokenStream) -> String {
    tokens
        .to_string()
        .chars()
        .filter(|c| !c.is_whitespace())
        .collect()
}

/// `test`, or `all(...)` naming `test` with no `not(...)`.
fn cfg_predicate_is_test(predicate: &str) -> bool {
    matches!(predicate, "test" | r#"any(test,feature="test-support")"#)
        || (predicate.starts_with("all(")
            && !predicate.contains("not(")
            && predicate
                .split(|c: char| !(c.is_alphanumeric() || c == '_'))
                .any(|word| word == "test"))
}

/// The tokens inside `#[...]` mark a test-only item: `cfg(test)` (or an
/// `all(...)` with `test`), `test`, or a path ending in `::test`.
fn attribute_is_test(tokens: &TokenStream) -> bool {
    let text = compact(tokens);
    let path = text.split('(').next().unwrap_or_default();
    if path == "cfg" {
        return text
            .strip_prefix("cfg(")
            .and_then(|rest| rest.strip_suffix(')'))
            .is_some_and(cfg_predicate_is_test);
    }
    path == "test" || path.ends_with("::test")
}

/// A test-only item: `#[cfg(test)]`, or a test function (`#[test]`,
/// `#[tokio::test]`, ...).
fn test_item(attrs: &[syn::Attribute]) -> bool {
    cfg_test(attrs)
        || attrs.iter().any(|attr| {
            attr.path()
                .segments
                .last()
                .is_some_and(|segment| segment.ident == "test")
        })
}

/// Files compiled only for tests: those a `#[cfg(test)] mod x;` declares, and
/// every file declared from such a file.
fn test_only_files(parsed: &BTreeMap<String, syn::File>) -> BTreeSet<String> {
    let mut edges = Vec::new();
    for (path, file) in parsed {
        EdgeCollector {
            path,
            inline: Vec::new(),
            test_depth: 0,
            parsed,
            edges: &mut edges,
        }
        .visit_file(file);
    }
    let mut test_only = BTreeSet::new();
    loop {
        let mut changed = false;
        for (parent, child, declared_test) in &edges {
            if (*declared_test || test_only.contains(parent)) && test_only.insert(child.clone()) {
                changed = true;
            }
        }
        if !changed {
            return test_only;
        }
    }
}

/// Collects, for one file, every (declaring file, loaded file, loaded only
/// for tests) edge: out-of-line `mod x;` declarations and `include!` calls.
struct EdgeCollector<'a> {
    path: &'a str,
    /// Enclosing inline modules, which shape where `mod x;` looks for its file.
    inline: Vec<String>,
    /// Depth of enclosing `#[cfg(test)]` modules and test items.
    test_depth: usize,
    parsed: &'a BTreeMap<String, syn::File>,
    edges: &'a mut Vec<(String, String, bool)>,
}

impl EdgeCollector<'_> {
    fn edge(&mut self, child: Option<String>, test: bool) {
        if let Some(child) = child {
            self.edges.push((self.path.to_string(), child, test));
        }
    }

    fn in_test<F: FnOnce(&mut Self)>(&mut self, test: bool, walk: F) {
        self.test_depth += usize::from(test);
        walk(self);
        self.test_depth -= usize::from(test);
    }
}

impl<'ast> Visit<'ast> for EdgeCollector<'_> {
    fn visit_item_mod(&mut self, module: &'ast syn::ItemMod) {
        let test = cfg_test(&module.attrs);
        let name = module.ident.to_string();
        match &module.content {
            Some((_, items)) => self.in_test(test, |collector| {
                collector.inline.push(name);
                for item in items {
                    collector.visit_item(item);
                }
                collector.inline.pop();
            }),
            None => {
                let child = module_file(self.path, &self.inline, &name, &module.attrs, self.parsed);
                let test = test || self.test_depth > 0;
                self.edge(child, test);
            }
        }
    }

    fn visit_item_fn(&mut self, function: &'ast syn::ItemFn) {
        self.in_test(test_item(&function.attrs), |collector| {
            syn::visit::visit_item_fn(collector, function)
        });
    }

    fn visit_impl_item_fn(&mut self, function: &'ast syn::ImplItemFn) {
        self.in_test(test_item(&function.attrs), |collector| {
            syn::visit::visit_impl_item_fn(collector, function)
        });
    }

    fn visit_item_impl(&mut self, item: &'ast syn::ItemImpl) {
        self.in_test(cfg_test(&item.attrs), |collector| {
            syn::visit::visit_item_impl(collector, item)
        });
    }

    fn visit_macro(&mut self, mac: &'ast syn::Macro) {
        let test = self.test_depth > 0;
        if mac.path.is_ident("include") {
            let child = included_file(self.path, &mac.tokens, self.parsed);
            self.edge(child, test);
        } else {
            // Test files often wrap their bodies in `macro_rules!`, which
            // `syn` does not parse; find `include!(...)` among the tokens.
            let mut nested = Vec::new();
            nested_includes(mac.tokens.clone(), &mut nested);
            for tokens in nested {
                let child = included_file(self.path, &tokens, self.parsed);
                self.edge(child, test);
            }
        }
    }
}

/// The argument tokens of every `include!(...)` inside `tokens`.
fn nested_includes(tokens: TokenStream, out: &mut Vec<TokenStream>) {
    let trees: Vec<TokenTree> = tokens.into_iter().collect();
    for (index, tree) in trees.iter().enumerate() {
        match tree {
            TokenTree::Group(group) => nested_includes(group.stream(), out),
            TokenTree::Ident(ident) if ident == "include" => {
                if let (Some(TokenTree::Punct(bang)), Some(TokenTree::Group(arguments))) =
                    (trees.get(index + 1), trees.get(index + 2))
                {
                    if bang.as_char() == '!' {
                        out.push(arguments.stream());
                    }
                }
            }
            _ => {}
        }
    }
}

/// The file an `include!` loads: a literal path relative to the including
/// file, or `concat!(env!("CARGO_MANIFEST_DIR"), "/<path>")` under the crate.
fn included_file(
    path: &str,
    tokens: &TokenStream,
    parsed: &BTreeMap<String, syn::File>,
) -> Option<String> {
    let file = Path::new(path);
    let mut literals = Vec::new();
    string_literals(tokens.clone(), &mut literals);
    let target = literals.last()?;
    let candidate = if compact(tokens).contains("CARGO_MANIFEST_DIR") {
        let parts: Vec<&str> = path.split('/').collect();
        let crate_dir = parts.iter().position(|part| *part == "crates")? + 2;
        Path::new(&parts[..crate_dir].join("/")).join(target.trim_start_matches('/'))
    } else {
        file.parent()?.join(target)
    };
    Some(normalize(&candidate)).filter(|candidate| parsed.contains_key(candidate))
}

fn string_literals(tokens: TokenStream, out: &mut Vec<String>) {
    for tree in tokens {
        match tree {
            TokenTree::Group(group) => string_literals(group.stream(), out),
            TokenTree::Literal(literal) => {
                if let syn::Lit::Str(value) = syn::Lit::new(literal) {
                    out.push(value.value());
                }
            }
            _ => {}
        }
    }
}

/// The file an out-of-line module declaration loads, if it is among `parsed`.
fn module_file(
    path: &str,
    inline: &[String],
    name: &str,
    attrs: &[syn::Attribute],
    parsed: &BTreeMap<String, syn::File>,
) -> Option<String> {
    let file = Path::new(path);
    let dir = file.parent().unwrap_or(Path::new(""));
    let file_name = file.file_name()?.to_str()?;
    let explicit = attrs.iter().find_map(|attr| match &attr.meta {
        syn::Meta::NameValue(pair) if pair.path.is_ident("path") => match &pair.value {
            syn::Expr::Lit(syn::ExprLit {
                lit: syn::Lit::Str(value),
                ..
            }) => Some(value.value()),
            _ => None,
        },
        _ => None,
    });
    let owns_directory = matches!(file_name, "mod.rs" | "lib.rs" | "main.rs")
        || dir.to_string_lossy().ends_with("src/bin");
    let mut base = if owns_directory {
        dir.to_path_buf()
    } else {
        dir.join(file.file_stem()?)
    };
    for module in inline {
        base.push(module);
    }
    if let Some(explicit) = explicit {
        // `#[path]` outside any inline module is relative to the declaring
        // file's directory; inside one, to that module's directory.
        let base = if inline.is_empty() {
            dir.to_path_buf()
        } else {
            base
        };
        return Some(normalize(&base.join(explicit))).filter(|path| parsed.contains_key(path));
    }
    [
        base.join(format!("{name}.rs")),
        base.join(name).join("mod.rs"),
    ]
    .iter()
    .map(|candidate| normalize(candidate))
    .find(|candidate| parsed.contains_key(candidate))
}

/// `a/b/../c` as `a/c`, with `/` separators.
fn normalize(path: &Path) -> String {
    let mut parts: Vec<String> = Vec::new();
    for component in path.components() {
        match component {
            std::path::Component::ParentDir => {
                parts.pop();
            }
            std::path::Component::CurDir => {}
            other => parts.push(other.as_os_str().to_string_lossy().into_owned()),
        }
    }
    parts.join("/")
}

/// Walks one non-test Rust file.
struct RustScan<'a> {
    file: &'a str,
    /// Enclosing function (or `const`/`static`) names, innermost last.
    context: Vec<String>,
    /// Enclosing `impl` self types and traits, innermost last.
    owners: Vec<String>,
    hits: &'a mut Vec<Hit>,
}

impl RustScan<'_> {
    fn function(&self) -> String {
        self.context
            .last()
            .cloned()
            .unwrap_or_else(|| "<module>".to_string())
    }

    fn record(&mut self, token: String, line: usize) {
        let function = self.function();
        self.hits.push(Hit {
            file: self.file.to_string(),
            function,
            token,
            line,
        });
    }

    fn literal(&mut self, value: &str, span: Span) {
        // Most literals are not effect names. Build the search strings once
        // and resolve source locations only for matches.
        static SPELLINGS: OnceLock<[(String, String); EFFECT_TYPES.len()]> = OnceLock::new();
        let spellings = SPELLINGS.get_or_init(|| {
            EFFECT_TYPES
                .map(|effect_type| (format!("\"{effect_type}\""), format!("'{effect_type}'")))
        });
        for (effect_type, (quoted, sql)) in EFFECT_TYPES.into_iter().zip(spellings) {
            if value == effect_type || value.contains(quoted.as_str()) {
                self.record(quoted.clone(), span.start().line);
            }
            if value.contains(sql.as_str()) {
                self.record(sql.clone(), span.start().line);
            }
        }
    }

    fn ident(&mut self, ident: &proc_macro2::Ident) {
        let name = ident.to_string();
        if ident_token(&name) {
            self.record(name, ident.span().start().line);
        }
    }

    fn enqueue(&mut self, kinds: BTreeSet<String>, line: usize) {
        if kinds.is_empty() {
            self.record(ENQUEUE_NON_LITERAL.to_string(), line);
        }
        for kind in kinds {
            self.record(format!("{ENQUEUE_WAKE_FIRE}(WakeSourceKind::{kind})"), line);
        }
    }

    /// Macro bodies are not parsed by `syn`, so walk their tokens. Many
    /// runtime files define their methods inside one `macro_rules!` body, so
    /// the walk follows `fn <name> ... { body }` and `impl <Type> { ... }` to key
    /// sites by their function, skips the name after `fn` (a definition), and
    /// skips the body of an item marked `#[cfg(test)]` or `#[test]`.
    fn tokens(&mut self, stream: TokenStream) {
        let trees: Vec<TokenTree> = stream.into_iter().collect();
        let mut pending_fn: Option<String> = None;
        let mut pending_impl: Option<String> = None;
        let mut in_impl_header = false;
        let mut angle_depth = 0usize;
        let mut pending_test = false;
        let mut index = 0;
        while index < trees.len() {
            let tree = &trees[index];
            index += 1;
            match tree {
                TokenTree::Punct(punct) if punct.as_char() == '#' => {
                    if let Some(TokenTree::Group(attribute)) = trees.get(index) {
                        if attribute.delimiter() == Delimiter::Bracket {
                            pending_test |= attribute_is_test(&attribute.stream());
                            index += 1;
                        }
                    }
                }
                TokenTree::Punct(punct) if punct.as_char() == ';' => {
                    pending_fn = None;
                    pending_impl = None;
                    in_impl_header = false;
                    pending_test = false;
                }
                TokenTree::Punct(punct) if in_impl_header && punct.as_char() == '<' => {
                    angle_depth += 1;
                }
                TokenTree::Punct(punct) if in_impl_header && punct.as_char() == '>' => {
                    angle_depth = angle_depth.saturating_sub(1);
                }
                TokenTree::Ident(ident) if ident == "fn" => {
                    if let Some(TokenTree::Ident(name)) = trees.get(index) {
                        pending_fn = Some(name.to_string());
                        index += 1;
                    }
                }
                TokenTree::Ident(ident) if ident == "impl" => {
                    in_impl_header = true;
                    angle_depth = 0;
                    pending_impl = None;
                }
                TokenTree::Ident(ident) if in_impl_header && ident == "for" => {
                    pending_impl = None;
                }
                TokenTree::Ident(ident) if in_impl_header && ident == "where" => {
                    in_impl_header = false;
                }
                TokenTree::Ident(ident) if in_impl_header => {
                    if angle_depth == 0 && pending_impl.is_none() {
                        pending_impl = Some(ident.to_string());
                    }
                }
                TokenTree::Group(group) if group.delimiter() == Delimiter::Brace => {
                    let skip = std::mem::take(&mut pending_test);
                    in_impl_header = false;
                    let function = pending_fn.take();
                    let owner = pending_impl.take();
                    if skip {
                        continue;
                    }
                    match (function, owner) {
                        (Some(function), _) => {
                            let name = match self.owners.last() {
                                Some(owner) => format!("{owner}::{function}"),
                                None => function,
                            };
                            self.within(name, |scan| scan.tokens(group.stream()));
                        }
                        (None, Some(owner)) => {
                            self.owners.push(owner);
                            self.tokens(group.stream());
                            self.owners.pop();
                        }
                        (None, None) => self.tokens(group.stream()),
                    }
                }
                TokenTree::Group(group) => self.tokens(group.stream()),
                TokenTree::Ident(ident) if ident == ENQUEUE_WAKE_FIRE => {
                    if let Some(TokenTree::Group(arguments)) = trees.get(index) {
                        if arguments.delimiter() == Delimiter::Parenthesis {
                            let mut kinds = BTreeSet::new();
                            kinds_in_tokens(arguments.stream(), &mut kinds);
                            self.enqueue(kinds, ident.span().start().line);
                        }
                    }
                }
                TokenTree::Ident(ident) => self.ident(ident),
                TokenTree::Literal(literal) => {
                    if let syn::Lit::Str(value) = syn::Lit::new(literal.clone()) {
                        self.literal(&value.value(), literal.span());
                    }
                }
                TokenTree::Punct(_) => {}
            }
        }
    }

    fn within<F: FnOnce(&mut Self)>(&mut self, name: String, walk: F) {
        self.context.push(name);
        walk(self);
        self.context.pop();
    }

    fn owned(&self, name: &syn::Ident) -> String {
        match self.owners.last() {
            Some(owner) => format!("{owner}::{name}"),
            None => name.to_string(),
        }
    }
}

/// `WakeSourceKind::<Variant>` paths among `stream`'s tokens.
fn kinds_in_tokens(stream: TokenStream, kinds: &mut BTreeSet<String>) {
    let trees: Vec<TokenTree> = stream.into_iter().collect();
    for (index, tree) in trees.iter().enumerate() {
        match tree {
            TokenTree::Group(group) => kinds_in_tokens(group.stream(), kinds),
            TokenTree::Ident(ident) if ident == "WakeSourceKind" => {
                if let (
                    Some(TokenTree::Punct(first)),
                    Some(TokenTree::Punct(second)),
                    Some(TokenTree::Ident(variant)),
                ) = (
                    trees.get(index + 1),
                    trees.get(index + 2),
                    trees.get(index + 3),
                ) {
                    if first.as_char() == ':' && second.as_char() == ':' {
                        kinds.insert(variant.to_string());
                    }
                }
            }
            _ => {}
        }
    }
}

/// `WakeSourceKind::<Variant>` paths anywhere in a call's arguments.
#[derive(Default)]
struct KindCollector {
    kinds: BTreeSet<String>,
}

impl<'ast> Visit<'ast> for KindCollector {
    fn visit_path(&mut self, path: &'ast syn::Path) {
        let segments: Vec<_> = path.segments.iter().collect();
        if segments.len() >= 2 && segments[segments.len() - 2].ident == "WakeSourceKind" {
            self.kinds
                .insert(segments[segments.len() - 1].ident.to_string());
        }
        syn::visit::visit_path(self, path);
    }

    fn visit_macro(&mut self, mac: &'ast syn::Macro) {
        kinds_in_tokens(mac.tokens.clone(), &mut self.kinds);
    }
}

fn kinds_in_arguments<'a>(arguments: impl IntoIterator<Item = &'a syn::Expr>) -> BTreeSet<String> {
    let mut collector = KindCollector::default();
    for argument in arguments {
        collector.visit_expr(argument);
    }
    collector.kinds
}

fn type_name(ty: &syn::Type) -> String {
    match ty {
        syn::Type::Path(path) => path
            .path
            .segments
            .last()
            .map(|segment| segment.ident.to_string())
            .unwrap_or_default(),
        syn::Type::Reference(reference) => type_name(&reference.elem),
        other => quote::quote!(#other).to_string().replace(' ', ""),
    }
}

impl<'ast> Visit<'ast> for RustScan<'_> {
    // Attributes hold doc comments and cfg predicates, not call sites.
    fn visit_attribute(&mut self, _: &'ast syn::Attribute) {}

    // Imports are not call sites.
    fn visit_item_use(&mut self, _: &'ast syn::ItemUse) {}

    // Type definitions hold no call sites.
    fn visit_item_struct(&mut self, _: &'ast syn::ItemStruct) {}
    fn visit_item_enum(&mut self, _: &'ast syn::ItemEnum) {}
    fn visit_item_union(&mut self, _: &'ast syn::ItemUnion) {}
    fn visit_item_type(&mut self, _: &'ast syn::ItemType) {}

    fn visit_item_mod(&mut self, module: &'ast syn::ItemMod) {
        if !cfg_test(&module.attrs) {
            syn::visit::visit_item_mod(self, module);
        }
    }

    // The signature is the function's defining item; only the body is walked.
    fn visit_item_fn(&mut self, function: &'ast syn::ItemFn) {
        if test_item(&function.attrs) {
            return;
        }
        self.within(function.sig.ident.to_string(), |scan| {
            scan.visit_block(&function.block)
        });
    }

    fn visit_item_impl(&mut self, item: &'ast syn::ItemImpl) {
        if cfg_test(&item.attrs) {
            return;
        }
        self.owners.push(type_name(&item.self_ty));
        for item in &item.items {
            self.visit_impl_item(item);
        }
        self.owners.pop();
    }

    fn visit_impl_item_fn(&mut self, function: &'ast syn::ImplItemFn) {
        if test_item(&function.attrs) {
            return;
        }
        let name = self.owned(&function.sig.ident);
        self.within(name, |scan| scan.visit_block(&function.block));
    }

    fn visit_item_trait(&mut self, item: &'ast syn::ItemTrait) {
        if cfg_test(&item.attrs) {
            return;
        }
        self.owners.push(item.ident.to_string());
        for item in &item.items {
            self.visit_trait_item(item);
        }
        self.owners.pop();
    }

    fn visit_trait_item_fn(&mut self, function: &'ast syn::TraitItemFn) {
        if test_item(&function.attrs) {
            return;
        }
        if let Some(block) = &function.default {
            let name = self.owned(&function.sig.ident);
            self.within(name, |scan| scan.visit_block(block));
        }
    }

    fn visit_item_const(&mut self, item: &'ast syn::ItemConst) {
        if test_item(&item.attrs) || ident_token(&item.ident.to_string()) {
            return;
        }
        if self.context.is_empty() {
            self.within(item.ident.to_string(), |scan| scan.visit_expr(&item.expr));
        } else {
            self.visit_expr(&item.expr);
        }
    }

    fn visit_item_static(&mut self, item: &'ast syn::ItemStatic) {
        if test_item(&item.attrs) || ident_token(&item.ident.to_string()) {
            return;
        }
        if self.context.is_empty() {
            self.within(item.ident.to_string(), |scan| scan.visit_expr(&item.expr));
        } else {
            self.visit_expr(&item.expr);
        }
    }

    fn visit_impl_item_const(&mut self, item: &'ast syn::ImplItemConst) {
        if test_item(&item.attrs) || ident_token(&item.ident.to_string()) {
            return;
        }
        if self.context.is_empty() {
            let name = self.owned(&item.ident);
            self.within(name, |scan| scan.visit_expr(&item.expr));
        } else {
            self.visit_expr(&item.expr);
        }
    }

    fn visit_trait_item_const(&mut self, item: &'ast syn::TraitItemConst) {
        if test_item(&item.attrs) || ident_token(&item.ident.to_string()) {
            return;
        }
        if let Some((_, expr)) = &item.default {
            let name = self.owned(&item.ident);
            self.within(name, |scan| scan.visit_expr(expr));
        }
    }

    fn visit_item_macro(&mut self, item: &'ast syn::ItemMacro) {
        if test_item(&item.attrs) {
            return;
        }
        match &item.ident {
            // A `macro_rules!` body expands wherever the macro is used; its
            // sites are keyed to the macro.
            Some(name) => self.within(format!("{name}!"), |scan| {
                scan.tokens(item.mac.tokens.clone())
            }),
            None => self.tokens(item.mac.tokens.clone()),
        }
    }

    fn visit_macro(&mut self, mac: &'ast syn::Macro) {
        self.tokens(mac.tokens.clone());
    }

    fn visit_lit_str(&mut self, literal: &'ast syn::LitStr) {
        self.literal(&literal.value(), literal.span());
    }

    fn visit_ident(&mut self, ident: &'ast proc_macro2::Ident) {
        self.ident(ident);
    }

    fn visit_expr_method_call(&mut self, call: &'ast syn::ExprMethodCall) {
        if call.method == ENQUEUE_WAKE_FIRE {
            let kinds = kinds_in_arguments(&call.args);
            self.enqueue(kinds, call.method.span().start().line);
        }
        syn::visit::visit_expr_method_call(self, call);
    }

    fn visit_expr_call(&mut self, call: &'ast syn::ExprCall) {
        if let syn::Expr::Path(path) = &*call.func {
            if let Some(last) = path.path.segments.last() {
                if last.ident == ENQUEUE_WAKE_FIRE {
                    let kinds = kinds_in_arguments(&call.args);
                    self.enqueue(kinds, last.ident.span().start().line);
                }
                if last.ident == "post"
                    && path
                        .path
                        .segments
                        .iter()
                        .rev()
                        .nth(1)
                        .is_some_and(|module| module.ident == "family_f")
                {
                    if let Some(syn::Expr::Lit(syn::ExprLit {
                        lit: syn::Lit::Str(family),
                        ..
                    })) = call.args.iter().nth(1)
                    {
                        if family.value() == "worktree_include_copy_notice" {
                            self.record(
                                format!("family_f::post({:?})", family.value()),
                                family.span().start().line,
                            );
                        }
                    }
                }
            }
        }
        syn::visit::visit_expr_call(self, call);
    }
}

// ---------------------------------------------------------------------------
// Standalone SQL and TypeScript
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, PartialEq, Eq)]
enum CommentSyntax {
    Sql,
    TypeScript,
}

/// `text` with every comment replaced by spaces; newlines and string literals
/// are kept, so line numbers and quoted tokens survive.
fn strip_comments(text: &str, syntax: CommentSyntax) -> String {
    #[derive(Clone, Copy, PartialEq)]
    enum State {
        Code,
        LineComment,
        BlockComment,
        Text(char),
    }
    let chars: Vec<char> = text.chars().collect();
    let mut out = String::with_capacity(text.len());
    let mut state = State::Code;
    let mut index = 0;
    let line_comment = match syntax {
        CommentSyntax::Sql => '-',
        CommentSyntax::TypeScript => '/',
    };
    while index < chars.len() {
        let current = chars[index];
        let next = chars.get(index + 1).copied();
        match state {
            State::Code => match (current, next) {
                (a, Some(b)) if a == line_comment && b == line_comment => {
                    state = State::LineComment;
                    out.push_str("  ");
                    index += 1;
                }
                ('/', Some('*')) => {
                    state = State::BlockComment;
                    out.push_str("  ");
                    index += 1;
                }
                ('"' | '\'' | '`', _) => {
                    state = State::Text(current);
                    out.push(current);
                }
                _ => out.push(current),
            },
            State::LineComment => {
                if current == '\n' {
                    state = State::Code;
                    out.push('\n');
                } else {
                    out.push(' ');
                }
            }
            State::BlockComment => {
                if current == '*' && next == Some('/') {
                    state = State::Code;
                    out.push_str("  ");
                    index += 1;
                } else {
                    out.push(if current == '\n' { '\n' } else { ' ' });
                }
            }
            State::Text(quote) => {
                out.push(current);
                if current == '\\' && syntax == CommentSyntax::TypeScript {
                    if let Some(next) = next {
                        out.push(next);
                        index += 1;
                    }
                } else if current == quote
                    || (syntax == CommentSyntax::TypeScript && current == '\n' && quote != '`')
                {
                    state = State::Code;
                }
            }
        }
        index += 1;
    }
    out
}

fn scan_sql(path: &str, text: &str, hits: &mut Vec<Hit>) {
    let tokens = EFFECT_TYPES.map(|effect| format!("'{effect}'"));
    let code = strip_comments(text, CommentSyntax::Sql);
    for (offset, line) in code.lines().enumerate() {
        for token in &tokens {
            if line.contains(token.as_str()) {
                hits.push(Hit {
                    file: path.to_owned(),
                    function: "<sql>".to_owned(),
                    token: token.clone(),
                    line: offset + 1,
                });
            }
        }
    }
}

fn indentation(line: &str) -> usize {
    line.len() - line.trim_start().len()
}

const TYPESCRIPT_KEYWORDS: &[&str] = &[
    "if", "for", "while", "switch", "catch", "return", "function", "await", "new", "typeof",
    "else", "do", "try", "with", "super", "this", "throw", "case", "yield", "void",
];

/// The declared name when `line` starts a function, method or declaration.
fn typescript_header(line: &str) -> Option<String> {
    let headers = typescript_header_patterns();
    for pattern in headers {
        if let Some(captures) = pattern.captures(line) {
            let name = captures.name("name")?.as_str();
            if !TYPESCRIPT_KEYWORDS.contains(&name) {
                return Some(name.to_string());
            }
        }
    }
    None
}

fn typescript_header_patterns() -> &'static [regex::Regex] {
    static PATTERNS: OnceLock<Vec<regex::Regex>> = OnceLock::new();
    PATTERNS.get_or_init(|| {
        [
            r"^\s*(export\s+)?(default\s+)?(async\s+)?function\s*\*?\s*(?P<name>[A-Za-z_$][\w$]*)",
            r"^\s*(export\s+)?(declare\s+)?(abstract\s+)?(type|interface|class|enum|namespace)\s+(?P<name>[A-Za-z_$][\w$]*)",
            r"^\s*(export\s+)?(const|let|var)\s+(?P<name>[A-Za-z_$][\w$]*)\s*(:[^=]+)?=\s*(async\s+)?(function\b|\(|[A-Za-z_$][\w$]*\s*=>)",
            r"^\s*(?P<name>[A-Za-z_$][\w$]*)\s*:\s*(async\s+)?(function\b|\([^)]*\)\s*(:[^=]+)?=>)",
            r"^\s*((public|private|protected|static|async|readonly|override|get|set)\s+)*(?P<name>[A-Za-z_$][\w$]*)\s*(<[^>]*>)?\s*\(.*[({]\s*$",
        ]
        .iter()
        .map(|pattern| regex::Regex::new(pattern).unwrap())
        .collect()
    })
}

/// The nearest enclosing function or declaration of line `index`: walk up to
/// each less-indented line in turn (its ancestors in formatted code) and take
/// the first that declares a name. A line opening with `)` closes a multi-line
/// signature, so its header is the line above at the same indentation.
fn typescript_enclosing(lines: &[&str], index: usize) -> String {
    let mut level = indentation(lines[index]);
    let mut row = index;
    while row > 0 && level > 0 {
        row -= 1;
        let line = lines[row];
        if line.trim().is_empty() || indentation(line) >= level {
            continue;
        }
        level = indentation(line);
        let mut header = line;
        if line.trim_start().starts_with(')') {
            if let Some(start) = lines[..row]
                .iter()
                .rev()
                .find(|above| !above.trim().is_empty() && indentation(above) == level)
            {
                header = start;
            }
        }
        if let Some(name) = typescript_header(header) {
            return name;
        }
    }
    "<module>".to_string()
}

fn scan_typescript(path: &str, text: &str, hits: &mut Vec<Hit>) {
    let code = strip_comments(text, CommentSyntax::TypeScript);
    let lines: Vec<&str> = code.lines().collect();
    for (index, line) in lines.iter().enumerate() {
        let mut tokens = Vec::new();
        for effect_type in EFFECT_TYPES {
            for token in [format!("\"{effect_type}\""), format!("'{effect_type}'")] {
                if line.contains(&token) {
                    tokens.push(token);
                }
            }
        }
        for word in line.split(|c: char| !(c.is_ascii_alphanumeric() || c == '_' || c == '$')) {
            if ident_token(word) {
                tokens.push(word.to_string());
            }
        }
        if tokens.is_empty() {
            continue;
        }
        let function = typescript_enclosing(&lines, index);
        for token in tokens {
            hits.push(Hit {
                file: path.to_string(),
                function: function.clone(),
                token,
                line: index + 1,
            });
        }
    }
}

// ---------------------------------------------------------------------------
// Checking the manifest against the enumeration
// ---------------------------------------------------------------------------

/// The columns of a row the gate reads.
#[derive(Clone, Debug)]
struct RowView {
    family: String,
    group: Option<Group>,
    status: Status,
    sites: Vec<Key>,
}

fn view(row: &FamilyRow) -> RowView {
    RowView {
        family: row.family.to_string(),
        group: row.group,
        status: row.status,
        sites: row.sites.iter().map(site_key).collect(),
    }
}

fn manifest_views() -> Vec<RowView> {
    manifest::rows().into_iter().map(view).collect()
}

fn status_word(status: Status) -> &'static str {
    match status {
        Status::Pending => "pending",
        Status::Moved => "moved",
        Status::Excluded => "excluded",
    }
}

/// Every way `rows` disagree with `hits`; empty when the manifest matches.
fn check(rows: &[RowView], hits: &[Hit]) -> Vec<String> {
    let mut problems = Vec::new();
    let mut found: BTreeMap<Key, &Hit> = BTreeMap::new();
    for hit in hits {
        found.entry(hit.key()).or_insert(hit);
    }
    let mut owners: BTreeMap<&Key, &str> = BTreeMap::new();
    let mut families = BTreeSet::new();
    for row in rows {
        let family = row.family.as_str();
        if !families.insert(family) {
            problems.push(format!("family `{family}` has more than one row"));
        }
        match (row.group, row.status) {
            (None, status) => problems.push(format!(
                "row `{family}` is {} without a group",
                status_word(status)
            )),
            (Some(Group::Excluded(reason)), Status::Excluded) => {
                if reason.trim().is_empty() {
                    problems.push(format!("row `{family}` is excluded without a reason"));
                }
            }
            (Some(Group::Excluded(_)), status) => problems.push(format!(
                "row `{family}` has an excluded group but is {}",
                status_word(status)
            )),
            (Some(group), Status::Excluded) => problems.push(format!(
                "row `{family}` is excluded but belongs to group ({})",
                group.label()
            )),
            _ => {}
        }
        for key in &row.sites {
            let (file, function, token) = key;
            if let Some(other) = owners.insert(key, family) {
                problems.push(format!(
                    "{file} `{function}` {token} is listed by rows `{other}` and `{family}`"
                ));
            }
            // A native inbox producer must exist; legacy sites on moved rows
            // must still be absent. Keep their token formats disjoint.
            if token.starts_with("family_f::post(") {
                if row.status != Status::Moved || !found.contains_key(key) {
                    problems.push(format!("row `{family}` does not have its native inbox call site: {file} in `{function}`: {token}"));
                }
                continue;
            }
            match (row.status, found.get(key)) {
                (Status::Moved, Some(hit)) => problems.push(format!(
                    "row `{family}` is moved but its call site remains: {}:{} in `{function}`: {token}",
                    hit.file, hit.line
                )),
                (Status::Pending | Status::Excluded, None) => problems.push(format!(
                    "row `{family}` is {} but its call site no longer resolves: {file} in `{function}`: {token}",
                    status_word(row.status)
                )),
                _ => {}
            }
        }
    }
    for (key, hit) in &found {
        if owners.contains_key(key) {
            continue;
        }
        if hit.token == ENQUEUE_NON_LITERAL {
            problems.push(format!(
                "enqueue_wake_fire without a literal WakeSourceKind at {}:{} in `{}`: \
                 a manifest row must name this function with token `{ENQUEUE_NON_LITERAL}`",
                hit.file, hit.line, hit.function
            ));
        } else {
            problems.push(format!(
                "unlisted call site {}:{} in `{}`: {}",
                hit.file, hit.line, hit.function, hit.token
            ));
        }
    }
    problems
}

/// The campaign-complete check: every family has moved.
fn campaign_complete(rows: &[RowView]) -> Vec<String> {
    rows.iter()
        .filter(|row| row.status == Status::Pending)
        .map(|row| format!("campaign incomplete: row `{}` is still pending", row.family))
        .collect()
}

/// The full gate on `hits`: per-row checks, plus the campaign-complete check
/// once it is turned on.
fn gate(rows: &[RowView], hits: &[Hit], complete_check: bool) -> Vec<String> {
    let mut problems = check(rows, hits);
    if complete_check {
        problems.extend(campaign_complete(rows));
    }
    problems
}

// ---------------------------------------------------------------------------
// The gate
// ---------------------------------------------------------------------------

#[test]
fn manifest_rows_match_the_enumerated_call_sites() {
    let hits = repository_hits();
    let rows = manifest_views();
    let problems = gate(&rows, hits, CAMPAIGN_COMPLETE_CHECK);
    assert!(
        problems.is_empty(),
        "{} gate problems:\n{}",
        problems.len(),
        problems.join("\n")
    );
    // The check above passes only if every listed site resolves, so a scan
    // that found nothing would fail it; these keep the manifest itself whole.
    for group in [Group::A, Group::B, Group::C, Group::D, Group::E, Group::F] {
        assert!(
            rows.iter().any(|row| row.group == Some(group)),
            "no row in group ({})",
            group.label()
        );
    }
    assert!(rows
        .iter()
        .any(|row| matches!(row.group, Some(Group::Excluded(_)))));
}

// ---------------------------------------------------------------------------
// The campaign-complete check
// ---------------------------------------------------------------------------

fn row(
    family: &str,
    group: Option<Group>,
    status: Status,
    sites: &[(&str, &str, &str)],
) -> RowView {
    RowView {
        family: family.to_string(),
        group,
        status,
        sites: sites
            .iter()
            .map(|(file, function, token)| {
                (file.to_string(), function.to_string(), token.to_string())
            })
            .collect(),
    }
}

#[test]
fn manifest_gate_detects_unlisted_effect_reads_in_live_sql() {
    let path = "crates/example/src/receipts.sql";
    let hits = scan(&[
        (
            path.into(),
            "-- 'prompt_session'\n/* 'renudge_parent' */\nSELECT 'notify_parent';".into(),
        ),
        (
            "crates/example/migrations/123_receipts.sql".into(),
            "SELECT 'prompt_session';".into(),
        ),
    ])
    .unwrap();
    assert_eq!(hits.len(), 1, "{hits:?}");
    assert_eq!(hits[0].line, 3);
    assert_eq!(hits[0].file, path);
    assert_eq!(hits[0].function, "<sql>");
    assert_eq!(hits[0].token, "'notify_parent'");
    assert_eq!(gate(&[], &hits, false).len(), 1);
    let listed = row(
        "receipt_reader",
        Some(Group::Excluded("only reads existing effects")),
        Status::Excluded,
        &[(path, "<sql>", "'notify_parent'")],
    );
    assert!(gate(&[listed], &hits, false).is_empty());
}

#[test]
fn the_campaign_complete_check_fails_while_any_row_is_pending() {
    let pending = [
        row("moved_family", Some(Group::A), Status::Moved, &[]),
        row("pending_family", Some(Group::F), Status::Pending, &[]),
        row(
            "kept_path",
            Some(Group::Excluded("reader")),
            Status::Excluded,
            &[],
        ),
    ];
    assert_eq!(
        gate(&pending, &[], true),
        vec!["campaign incomplete: row `pending_family` is still pending".to_string()]
    );
    // Off, the same rows pass: that is the state until group (f) lands.
    assert!(gate(&pending, &[], false).is_empty());
    let done = [
        row("moved_family", Some(Group::A), Status::Moved, &[]),
        row("pending_family", Some(Group::F), Status::Moved, &[]),
        row(
            "kept_path",
            Some(Group::Excluded("reader")),
            Status::Excluded,
            &[],
        ),
    ];
    assert!(gate(&done, &[], true).is_empty());
    // The production manifest is complete, unlike the deliberately pending
    // fixture above. Future pending rows must fail the campaign gate.
    assert!(CAMPAIGN_COMPLETE_CHECK);
    assert!(campaign_complete(&manifest_views()).is_empty());
}

#[test]
fn the_campaign_complete_check_stays_off_until_group_f_has_moved() {
    let rows = manifest::rows();
    let group_f_moved = rows
        .iter()
        .filter(|row| row.group == Some(Group::F))
        .all(|row| row.status == Status::Moved);
    assert_eq!(
        CAMPAIGN_COMPLETE_CHECK, group_f_moved,
        "group (f)'s slice moves its rows and turns the campaign-complete check on together"
    );
}

// ---------------------------------------------------------------------------
// Template ids
// ---------------------------------------------------------------------------

/// Every way the manifest's template ids are wrong. An id is
/// `<family>.<name>.v<N>`, unique across the manifest; an excluded row names
/// none; and once a row has moved, `catalog` renders each of its ids in both
/// render modes.
fn template_problems(rows: &[&FamilyRow], catalog: &dyn TemplateCatalog) -> Vec<String> {
    let mut problems = Vec::new();
    let mut seen = BTreeSet::new();
    for row in rows {
        let ids: Vec<&str> = row
            .templates
            .iter()
            .copied()
            .chain(row.peer.iter().map(|rendition| rendition.template))
            .collect();
        if row.status == Status::Excluded && !ids.is_empty() {
            problems.push(format!("excluded row `{}` names templates", row.family));
        }
        for id in ids {
            if !seen.insert(id) {
                problems.push(format!("template `{id}` is named twice"));
            }
            let well_formed = id
                .strip_prefix(&format!("{}.", row.family))
                .and_then(|rest| rest.rsplit_once(".v"))
                .is_some_and(|(name, version)| {
                    !name.is_empty()
                        && !version.is_empty()
                        && version.chars().all(|c| c.is_ascii_digit())
                });
            if !well_formed {
                problems.push(format!(
                    "template `{id}` of row `{}` is not `{}.<name>.v<N>`",
                    row.family, row.family
                ));
            }
            if row.status == Status::Moved {
                for mode in [RenderMode::Busy, RenderMode::Idle] {
                    if catalog.render(id, &Map::new(), mode).is_none() {
                        problems.push(format!(
                            "moved row `{}` names template `{id}`, which the catalog does not render ({mode:?})",
                            row.family
                        ));
                    }
                }
            }
        }
    }
    problems
}

/// The template catalog production uses: the inbox scheduler
/// (`manager_runtime.rs`) and the inbox tools (`main.rs`) both render with
/// core's `CoreTemplates`. A family slice that registers templates adds them
/// there, and this check sees them here.
fn production_catalog() -> impl TemplateCatalog {
    CoreTemplates::without_store()
}

#[test]
fn the_catalog_test_checks_every_manifest_template_id() {
    let rows = manifest::rows();
    let ids = rows
        .iter()
        .map(|row| row.templates.len() + row.peer.len())
        .sum::<usize>();
    assert!(ids > 0, "the manifest names no template ids");
    let problems = template_problems(&rows, &production_catalog());
    assert!(problems.is_empty(), "{problems:#?}");

    // A moved row whose template the catalog lacks, a malformed id and a
    // duplicate each fail.
    const MOVED: FamilyRow = FamilyRow {
        family: "fixture_family",
        group: Some(Group::A),
        status: Status::Moved,
        templates: &[
            "fixture_family.notice.v1",
            "fixture_family.notice.v1",
            "notice",
        ],
        ..manifest::EXCLUDED
    };
    let problems = template_problems(&[&MOVED], &production_catalog());
    assert!(problems.contains(&"template `fixture_family.notice.v1` is named twice".to_string()));
    assert!(problems.contains(
        &"template `notice` of row `fixture_family` is not `fixture_family.<name>.v<N>`"
            .to_string()
    ));
    assert!(problems.contains(&"moved row `fixture_family` names template `fixture_family.notice.v1`, which the catalog does not render (Busy)".to_string()));
}
