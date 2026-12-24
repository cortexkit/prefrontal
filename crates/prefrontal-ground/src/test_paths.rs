//! Filesystem isolation shared by unit tests and dependency-built integration tests.

use std::path::{Path, PathBuf};

fn fenced_root() -> Option<&'static Path> {
    if crate::test_mode::active() {
        Some(prefrontal_core_store::enable_test_ambient_root())
    } else {
        prefrontal_core_store::test_ambient_root()
    }
}

pub fn scratch_path(name: &str) -> Option<PathBuf> {
    fenced_root().map(|root| root.join("ambient").join(name))
}

/// When a test ambient root is active, ignore the operator's config while allowing
/// explicit scratch-backed XDG fixtures used by configuration-loading tests.
#[doc(hidden)]
pub fn prefrontal_config_path() -> Option<PathBuf> {
    let scratch = fenced_root()?;
    let config_home = std::env::var_os("XDG_CONFIG_HOME")
        .and_then(|path| config_home_in_scratch(scratch, &PathBuf::from(path)))
        .unwrap_or_else(|| scratch.join("ambient/config"));
    Some(
        config_home
            .join("cortexkit")
            .join(crate::core_config::paths::config_file_name()),
    )
}

fn config_home_in_scratch(scratch: &Path, config_home: &Path) -> Option<PathBuf> {
    let canonical_scratch = scratch.canonicalize().ok()?;
    let canonical_home = config_home.canonicalize().ok()?;
    let relative = canonical_home.strip_prefix(canonical_scratch).ok()?;
    Some(scratch.join(relative))
}

/// Immutable test executables share paths across nextest's separate processes.
/// Derive their parent from the ambient scratch fence, never a production root.
/// The existing stable-bin subtree is exempt from the scratch age sweep so one
/// process cannot remove a script while another process is about to execute it.
pub fn shared_scratch_path(name: &str) -> Option<PathBuf> {
    fenced_root().map(|root| {
        root.parent()
            .expect("process scratch root must have a shared parent")
            .join(prefrontal_core_store::STABLE_BIN_DIR)
            .join(name)
    })
}

pub fn refuse_default_worktree_root() {
    assert!(
        scratch_path("worktrees").is_none(),
        "tests must not resolve the production worktree container: call ManagerRuntime::fenced_for_tests() or set WorktreesConfig.root to an explicit scratch directory (not None or auto)"
    );
}

#[cfg(test)]
mod tests {
    use proc_macro2::{TokenStream, TokenTree};
    use std::path::Path;
    use syn::visit::Visit;

    #[test]
    fn prefrontal_config_fence_accepts_only_real_scratch_descendants() {
        let scratch = prefrontal_test_support::ScratchDir::new("config-fence");
        let config_home = scratch.path().join("xdg");
        std::fs::create_dir(&config_home).unwrap();
        assert_eq!(
            super::config_home_in_scratch(scratch.path(), &config_home),
            Some(config_home.clone())
        );
        let outside = prefrontal_test_support::ScratchDir::new("outside-config-fence");
        assert_eq!(
            super::config_home_in_scratch(scratch.path(), outside.path()),
            None
        );
        #[cfg(unix)]
        {
            let alias = scratch.path().join("alias");
            std::os::unix::fs::symlink(scratch.path(), &alias).unwrap();
            assert_eq!(
                super::config_home_in_scratch(&alias, &config_home),
                Some(alias.join("xdg"))
            );
            let escape = scratch.path().join("escape");
            std::os::unix::fs::symlink(outside.path(), &escape).unwrap();
            assert_eq!(super::config_home_in_scratch(scratch.path(), &escape), None);
        }
    }

    // Token groups also cover constructors inside the domain test macros, which
    // an expression-only AST visitor would silently miss.
    fn constructors(
        tokens: TokenStream,
        path: &Path,
        count: &mut usize,
        failures: &mut Vec<String>,
    ) {
        let tokens: Vec<_> = tokens.into_iter().collect();
        for (index, token) in tokens.iter().enumerate() {
            if let TokenTree::Group(group) = token {
                constructors(group.stream(), path, count, failures);
            }
            if !matches!(token, TokenTree::Ident(name) if name == "ManagerRuntime") {
                continue;
            }
            let Some(
                [TokenTree::Punct(a), TokenTree::Punct(b), TokenTree::Ident(name), TokenTree::Group(_)],
            ) = tokens.get(index + 1..index + 5)
            else {
                continue;
            };
            if a.as_char() != ':' || b.as_char() != ':' || !name.to_string().starts_with("new") {
                continue;
            }
            *count += 1;
            if matches!(
                name.to_string().as_str(),
                "new_for_tests" | "new_with_cooldown_for_tests"
            ) {
                continue;
            }
            if !matches!(tokens.get(index + 5..index + 7), Some([TokenTree::Punct(dot), TokenTree::Ident(method)]) if dot.as_char() == '.' && method == "fenced_for_tests")
            {
                failures.push(format!(
                    "{}: ManagerRuntime::{name} lacks fenced_for_tests()",
                    path.display()
                ));
            }
        }
    }

    struct Census<'a> {
        path: &'a Path,
        testing: bool,
        count: &'a mut usize,
        failures: &'a mut Vec<String>,
    }

    fn is_test(attrs: &[syn::Attribute]) -> bool {
        use quote::ToTokens;
        attrs.iter().any(|attr| {
            let text = attr.to_token_stream().to_string();
            text.contains("test") && !text.contains("not (test)")
        })
    }

    impl<'ast> Visit<'ast> for Census<'_> {
        fn visit_item_mod(&mut self, item: &'ast syn::ItemMod) {
            let before = self.testing;
            self.testing |= is_test(&item.attrs);
            syn::visit::visit_item_mod(self, item);
            self.testing = before;
        }
        fn visit_item_fn(&mut self, item: &'ast syn::ItemFn) {
            use quote::ToTokens;
            if self.testing || is_test(&item.attrs) {
                constructors(item.to_token_stream(), self.path, self.count, self.failures);
            }
        }
        fn visit_item_impl(&mut self, item: &'ast syn::ItemImpl) {
            use quote::ToTokens;
            if self.testing || is_test(&item.attrs) {
                constructors(item.to_token_stream(), self.path, self.count, self.failures);
            }
        }
        fn visit_item_macro(&mut self, item: &'ast syn::ItemMacro) {
            if self.testing || item.mac.tokens.to_string().contains("# [test]") {
                constructors(
                    item.mac.tokens.clone(),
                    self.path,
                    self.count,
                    self.failures,
                );
            }
        }
    }

    fn walk(path: &Path, count: &mut usize, failures: &mut Vec<String>) {
        if path.is_dir() {
            for entry in std::fs::read_dir(path).unwrap() {
                walk(&entry.unwrap().path(), count, failures);
            }
        } else if path.extension().is_some_and(|ext| ext == "rs") {
            let source = std::fs::read_to_string(path).unwrap();
            let ast = syn::parse_file(&source)
                .unwrap_or_else(|error| panic!("{}: {error}", path.display()));
            let testing = path.components().any(|part| part.as_os_str() == "tests")
                || path
                    .file_name()
                    .unwrap()
                    .to_string_lossy()
                    .contains("tests");
            Census {
                path,
                testing,
                count,
                failures,
            }
            .visit_file(&ast);
        }
    }

    #[test]
    fn runtime_constructor_census_requires_explicit_scratch_fences() {
        let crates = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
        let mut count = 0;
        let mut failures = Vec::new();
        for package in ["prefrontal-core-module", "prefrontal-core-store"] {
            for directory in ["src", "tests"] {
                walk(
                    &crates.join(package).join(directory),
                    &mut count,
                    &mut failures,
                );
            }
        }
        assert!(
            count >= 60,
            "constructor census missed test modules/macros: {count}"
        );
        assert!(failures.is_empty(), "{}", failures.join("\n"));
    }
}

/// Compare current identity emissions with a frozen sample without rewriting its bytes.
#[cfg(any(test, feature = "test-support"))]
pub fn current_sample_identity(value: &serde_json::Value) -> serde_json::Value {
    use serde_json::Value;
    fn name(value: &str) -> String {
        if let Some(suffix) = value.strip_prefix(prefrontal_core::LEGACY_MODULE_ID) {
            if suffix.is_empty() || suffix.starts_with([':', '.', '/']) {
                return format!("{}{suffix}", prefrontal_core::MODULE_ID);
            }
        }
        if value == format!("reserved:{}", prefrontal_core::LEGACY_MODULE_ID) {
            return format!("reserved:{}", prefrontal_core::MODULE_ID);
        }
        value.to_owned()
    }
    match value {
        Value::String(value) => Value::String(name(value)),
        Value::Array(values) => Value::Array(values.iter().map(current_sample_identity).collect()),
        Value::Object(values) => Value::Object(
            values
                .iter()
                .map(|(key, value)| (name(key), current_sample_identity(value)))
                .collect(),
        ),
        _ => value.clone(),
    }
}
