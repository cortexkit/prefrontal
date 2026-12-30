use super::*;

use std::path::Path;

use serde_json::json;
use syn::visit::{self, Visit};

#[test]
fn flow_stamps_are_refused_even_without_a_flow_id() {
    let flow = test_stamp(Some("flow-test"));
    let head = test_stamp(None);
    // Presence is enough, independent of scope kind, agent identity, or id length.
    assert!(check_stamp(Some(&test_stamp(Some(""))), "broca").is_err());
    assert!(check_stamp(None, "broca").is_ok());
    assert!(core_scope_selector("ref", 1, &flow.attributes, "basal").is_err());
    assert!(core_scope_selector("ref", 1, &head.attributes, "basal").is_ok());
}

fn is_test(attrs: &[syn::Attribute]) -> bool {
    attrs.iter().any(|a| {
        use quote::ToTokens;
        a.path().is_ident("test")
            || matches!(
                a.meta
                    .to_token_stream()
                    .to_string()
                    .replace(' ', "")
                    .as_str(),
                "cfg(test)" | r#"cfg(any(test,feature="test-support"))"#
            )
    })
}

#[derive(Default)]
struct Imports(std::collections::BTreeMap<String, String>);
impl Imports {
    fn collect(&mut self, tree: &syn::UseTree, prefix: &str) {
        match tree {
            syn::UseTree::Path(path) => {
                self.collect(&path.tree, &format!("{prefix}{}::", path.ident))
            }
            syn::UseTree::Name(name) => {
                self.0
                    .insert(name.ident.to_string(), format!("{prefix}{}", name.ident));
            }
            syn::UseTree::Rename(name) => {
                self.0
                    .insert(name.rename.to_string(), format!("{prefix}{}", name.ident));
            }
            syn::UseTree::Group(group) => {
                for tree in &group.items {
                    self.collect(tree, prefix);
                }
            }
            syn::UseTree::Glob(_) => {
                for name in ["ScopeStamp", "ScopeSelector", "ScopeRecord"] {
                    self.0
                        .entry(name.into())
                        .or_insert_with(|| format!("{prefix}{name}"));
                }
            }
        }
    }
    fn canonical(&self, path: &syn::Path) -> String {
        let mut segments = path.segments.iter();
        let first = segments.next().unwrap().ident.to_string();
        let mut canonical = self.0.get(&first).cloned().unwrap_or(first);
        for segment in segments {
            canonical.push_str(&format!("::{}", segment.ident));
        }
        canonical
    }
}
impl<'ast> Visit<'ast> for Imports {
    fn visit_item_mod(&mut self, node: &'ast syn::ItemMod) {
        if !is_test(&node.attrs) {
            visit::visit_item_mod(self, node);
        }
    }
    fn visit_item_fn(&mut self, node: &'ast syn::ItemFn) {
        if !is_test(&node.attrs) {
            visit::visit_item_fn(self, node);
        }
    }
    fn visit_item_use(&mut self, node: &'ast syn::ItemUse) {
        self.collect(&node.tree, "");
    }
}

#[derive(Default)]
struct Census {
    path: String,
    function: String,
    violations: Vec<String>,
    scoped_wire_opens: usize,
    guarded_wire_opens: usize,
    guarded_plexus_calls: usize,
    guarded_routing_calls: usize,
    stamped_entries: usize,
    imports: Imports,
    stamp_guards: std::collections::BTreeSet<String>,
    context_guards: std::collections::BTreeSet<String>,
    attribute_guards: std::collections::BTreeSet<String>,
    head_checked_opens: std::collections::BTreeSet<String>,
}
impl Census {
    fn scan_macro_tokens(&mut self, tokens: proc_macro2::TokenStream) {
        // Runtime modules also use macro_rules to inject methods into the
        // manager. Syn does not visit those method bodies, so inspect their
        // token trees for transport invocations, ignoring strings/comments.
        let tokens: Vec<_> = tokens.into_iter().collect();
        for (index, token) in tokens.iter().enumerate() {
            if let proc_macro2::TokenTree::Group(group) = token {
                self.scan_macro_tokens(group.stream());
            }
            if let proc_macro2::TokenTree::Ident(name) = token {
                let preceded_by_access = index > 0
                    && matches!(&tokens[index - 1], proc_macro2::TokenTree::Punct(p) if ['.', ':'].contains(&p.as_char()));
                let invoked = matches!(tokens.get(index + 1), Some(proc_macro2::TokenTree::Group(group)) if group.delimiter() == proc_macro2::Delimiter::Parenthesis);
                if preceded_by_access
                    && invoked
                    && self.path != "crates/prefrontal-ground/src/route_open.rs"
                {
                    self.scoped_transport_call(&name.to_string());
                }
            }
        }
    }
    fn routing_adapter_receiver(&self, name: &str) -> Option<&'static str> {
        if self.path != "crates/prefrontal-runners/src/routing_cooldown.rs" {
            return None;
        }
        match (self.function.as_str(), name) {
            ("send_with_timeout", "call_scoped_with_timeout") => Some("lease"),
            ("call_scoped", "call_scoped_with_timeout")
            | ("call_scoped_with_timeout", "call_scoped") => Some("self"),
            _ => None,
        }
    }
    fn route_open_wrapper(&self, path: &syn::Path) -> Option<&'static str> {
        let canonical = self.imports.canonical(path);
        [
            "open_route",
            "open_route_scoped",
            "call",
            "call_with_reply",
            "subscribe",
        ]
        .into_iter()
        .find(|name| {
            canonical == format!("route_open::{name}")
                || canonical.ends_with(&format!("::route_open::{name}"))
        })
    }
    fn scoped_transport_call(&mut self, name: &str) {
        if name == "open_route_scoped" {
            self.scoped_wire_opens += 1;
        }
        if name.contains("_scoped")
            && ["open_route", "call", "request", "subscribe", "send", "bind"]
                .iter()
                .any(|prefix| name.starts_with(prefix))
        {
            if self.path == "crates/prefrontal-ground/src/outbound_scope.rs"
                && self.function == "wire_open"
                && name == "open_route_scoped"
            {
                self.guarded_wire_opens += 1;
            } else if self.path == "crates/prefrontal-ground/src/outbound_scope.rs"
                && self.function == "core_plexus_call_scoped"
                && ["call_scoped", "call_scoped_with_progress"].contains(&name)
            {
                // These are adapter delegations, not wire opens. The common
                // wrapper checks saved authority before either delegation;
                // the census below requires that check as well as the sole
                // guarded wire open used by the production Plexus transport.
                self.guarded_plexus_calls += 1;
            } else if self.routing_adapter_receiver(name).is_some() {
                // A per-project lease delegates the original selector to
                // RoutingLink through deadline adapters. Only the lease call
                // is counted; its wire open still uses the common guard.
                if self.function == "send_with_timeout" {
                    self.guarded_routing_calls += 1;
                }
            } else {
                self.refuse("scoped transport call bypasses outbound_scope");
            }
        }
        if name == "with_scope" {
            self.refuse("outbound stamp bypasses outbound_scope");
        }
    }
    fn refuse(&mut self, reason: impl std::fmt::Display) {
        self.violations
            .push(format!("{}::{}: {reason}", self.path, self.function));
    }
    fn check_original_stamp(
        &mut self,
        node: &syn::ExprMethodCall,
        index: usize,
        expected: proc_macro2::TokenStream,
    ) {
        self.check_original_stamp_args(&node.method, node.args.iter(), index, expected);
    }
    fn check_original_stamp_args<'a>(
        &mut self,
        name: impl std::fmt::Display,
        args: impl IntoIterator<Item = &'a syn::Expr>,
        index: usize,
        expected: proc_macro2::TokenStream,
    ) {
        use quote::ToTokens;
        if args
            .into_iter()
            .nth(index)
            .map(|arg| arg.to_token_stream().to_string())
            != Some(expected.to_string())
        {
            self.refuse(format!("{name} must pass the original transport stamp"));
        }
    }
    fn scan(&mut self, path: &Path, root: &Path) {
        let mut entries: Vec<_> = std::fs::read_dir(path)
            .unwrap()
            .map(|e| e.unwrap().path())
            .collect();
        entries.sort();
        for file in entries {
            let name = file.file_name().unwrap().to_string_lossy();
            // A `<module>_tests/` folder holds the files of a `<module>_tests.rs`
            // test module, so it is test code like that file.
            if file.is_dir()
                && ![
                    "tests",
                    "fixtures",
                    "runtime_tests",
                    "test_runtime",
                    "test_support",
                ]
                .contains(&name.as_ref())
                && !name.ends_with("_tests")
            {
                self.scan(&file, root);
            } else if file.extension().is_some_and(|e| e == "rs")
                && name != "tests.rs"
                && !name.ends_with("_tests.rs")
            {
                self.path = file
                    .strip_prefix(root)
                    .unwrap()
                    .to_string_lossy()
                    .replace(std::path::MAIN_SEPARATOR, "/");
                let source = syn::parse_file(&std::fs::read_to_string(file).unwrap()).unwrap();
                // A file whose module is test-only says so with an inner
                // `#![cfg(test)]`; it is test code like a `_tests.rs` file.
                if is_test(&source.attrs) {
                    continue;
                }
                self.imports = Imports::default();
                self.imports.visit_file(&source);
                self.visit_file(&source);
            }
        }
    }
}
impl<'ast> Visit<'ast> for Census {
    fn visit_expr_if(&mut self, node: &'ast syn::ExprIf) {
        if !is_test(&node.attrs) {
            visit::visit_expr_if(self, node);
        }
    }
    fn visit_item_macro(&mut self, node: &'ast syn::ItemMacro) {
        if is_test(&node.attrs) {
            return;
        }
        let label = format!(
            "macro:{}",
            node.ident
                .as_ref()
                .map_or("anonymous".into(), ToString::to_string)
        );
        let previous = std::mem::replace(&mut self.function, label);
        visit::visit_item_macro(self, node);
        self.function = previous;
    }
    fn visit_macro(&mut self, node: &'ast syn::Macro) {
        self.scan_macro_tokens(node.tokens.clone());
    }
    fn visit_item_mod(&mut self, node: &'ast syn::ItemMod) {
        if !is_test(&node.attrs) {
            visit::visit_item_mod(self, node);
        }
    }
    fn visit_item_fn(&mut self, node: &'ast syn::ItemFn) {
        if is_test(&node.attrs) {
            return;
        }
        let previous = std::mem::replace(&mut self.function, node.sig.ident.to_string());
        visit::visit_item_fn(self, node);
        self.function = previous;
    }
    fn visit_impl_item_fn(&mut self, node: &'ast syn::ImplItemFn) {
        if is_test(&node.attrs) {
            return;
        }
        let previous = std::mem::replace(&mut self.function, node.sig.ident.to_string());
        visit::visit_impl_item_fn(self, node);
        self.function = previous;
    }
    fn visit_trait_item_fn(&mut self, node: &'ast syn::TraitItemFn) {
        let previous = std::mem::replace(&mut self.function, node.sig.ident.to_string());
        visit::visit_trait_item_fn(self, node);
        self.function = previous;
    }
    fn visit_expr_struct(&mut self, node: &'ast syn::ExprStruct) {
        // The wake-policy store has an unrelated ScopeStamp. Resolve import
        // aliases so only SUBC's wire scopes are part of this boundary.
        let name = self.imports.canonical(&node.path);
        if [
            "subc_client_rs::ScopeSelector",
            "subc_protocol::scope::ScopeStamp",
        ]
        .contains(&name.as_str())
            && self.path != "crates/prefrontal-ground/src/outbound_scope.rs"
        {
            self.refuse(format!("outbound {name} must be built by outbound_scope"));
        }
        // The reviewed flow builder registers Basal alone and is guarded again
        // before scope.sync. It does not create outbound selectors: flow-stamped
        // provider opens still have to pass the unchanged outbound_scope guard.
        if name == "subc_protocol::scope::ScopeRecord"
            && !(self.path == "crates/prefrontal-runners/src/scope_owner.rs"
                && ["scope_record", "flow_scope_record"].contains(&self.function.as_str()))
        {
            self.refuse("new scope-record builders require outbound scope review");
        }
        visit::visit_expr_struct(self, node);
    }
    fn visit_expr_call(&mut self, node: &'ast syn::ExprCall) {
        if let syn::Expr::Path(path) = &*node.func {
            use quote::{quote, ToTokens};
            let name = path.path.segments.last().unwrap().ident.to_string();
            let canonical = self.imports.canonical(&path.path);
            let wrapper = self.route_open_wrapper(&path.path);
            // route_open.rs is the transport implementation, like the SDK below it.
            // Everywhere else its free functions receive the same boundary checks as
            // the corresponding SDK method, including import aliases.
            if self.path != "crates/prefrontal-ground/src/route_open.rs" {
                self.scoped_transport_call(wrapper.unwrap_or(name.as_str()));
            }
            if self.path == "crates/prefrontal-ground/src/outbound_scope.rs"
                && self.function == "wire_open"
                && wrapper == Some("open_route_scoped")
            {
                self.check_original_stamp_args(
                    "open_route_scoped",
                    node.args.iter(),
                    3,
                    quote!(self.selector.clone()),
                );
            }
            if self.path == "crates/prefrontal-base/src/head_tools/transport.rs"
                && canonical == "Self::scoped_open"
            {
                if node.args.to_token_stream().to_string()
                    != quote!(module, context, projected).to_string()
                {
                    self.refuse("head-tool opening must check the original relay context");
                }
                self.head_checked_opens.insert(self.function.clone());
            }
            // Both callers of the manager's operations pass the caller's own stamp on.
            if canonical.ends_with("management_request::manager::serve") {
                let expected = if self.path == "crates/prefrontal-core-module/src/authority.rs" {
                    quote!(route.and_then(|route| route.scope.as_ref()))
                } else {
                    quote!(route.scope.as_ref())
                };
                self.check_original_stamp_args("manager::serve", node.args.iter(), 1, expected);
                self.stamped_entries += 1;
            }
            if canonical == "crate::outbound_scope::check_stamp" {
                self.stamp_guards
                    .insert(format!("{}::{}", self.path, self.function));
            }
            if [
                "crate::outbound_scope::check_attributes",
                "check_attributes",
            ]
            .contains(&canonical.as_str())
            {
                self.attribute_guards
                    .insert(format!("{}::{}", self.path, self.function));
            }
            if [
                "crate::outbound_scope::check_relay_context",
                "check_relay_context",
            ]
            .contains(&canonical.as_str())
            {
                self.context_guards
                    .insert(format!("{}::{}", self.path, self.function));
            }
        }
        visit::visit_expr_call(self, node);
    }

    fn visit_expr_method_call(&mut self, node: &'ast syn::ExprMethodCall) {
        use quote::{quote, ToTokens};
        let name = node.method.to_string();
        if self.path != "crates/prefrontal-ground/src/route_open.rs" {
            self.scoped_transport_call(&name);
        }
        if self.path == "crates/prefrontal-ground/src/outbound_scope.rs"
            && self.function == "wire_open"
            && name == "open_route_scoped"
        {
            self.check_original_stamp(node, 2, quote!(self.selector.clone()));
        }
        if let Some(receiver) = self.routing_adapter_receiver(&name) {
            if node.receiver.to_token_stream().to_string() != receiver
                || node
                    .args
                    .iter()
                    .nth(1)
                    .map(|arg| arg.to_token_stream().to_string())
                    .as_deref()
                    != Some("scope")
            {
                self.refuse("routing adapter must forward the original scope selector");
            }
        }
        if matches!(
            self.path.as_str(),
            "crates/prefrontal-core-module/src/main.rs"
                | "crates/prefrontal-core-module/src/authority.rs"
                | "crates/prefrontal-core-module/src/forwarding_tool_runtime.rs"
                | "crates/prefrontal-core-module/src/runner_head_tool_runtime.rs"
                | "crates/prefrontal-core-module/src/tool_call_dispatch.rs"
        ) {
            if name == "web_search_call" {
                self.refuse("transport relay dropped its scope");
            }
            let index = match name.as_str() {
                "web_search_call_scoped" => Some(0),
                _ => None,
            };
            // A sidekick program call carries the caller's stamp as the
            // `stamp` field of the route it passes first, not as its own
            // argument; check that field the same way.
            if name == "sidekick_program_tool_call" {
                use quote::ToTokens;
                let stamp = match node.args.first() {
                    Some(syn::Expr::Struct(route)) => route.fields.iter().find_map(|field| {
                        matches!(&field.member, syn::Member::Named(ident) if ident == "stamp")
                            .then(|| field.expr.to_token_stream().to_string())
                    }),
                    _ => None,
                };
                if stamp != Some(quote!(route.scope.as_ref()).to_string()) {
                    self.refuse(format!(
                        "{} must pass the original transport stamp",
                        node.method
                    ));
                }
                self.stamped_entries += 1;
            }
            if let Some(index) = index {
                let expected = if self.path == "crates/prefrontal-core-module/src/main.rs" {
                    quote!(route_context
                        .as_ref()
                        .and_then(|route| route.scope.as_ref()))
                } else {
                    quote!(route.scope.as_ref())
                };
                self.check_original_stamp(node, index, expected);
                self.stamped_entries += 1;
            }
        }
        // Search adapters must pass the caller's scope unchanged.
        let relay_adapter = match (self.path.as_str(), name.as_str()) {
            (
                "crates/prefrontal-core-module/src/manager_runtime/relay_tools.rs",
                "sidekick_reader_web_search_call",
            ) => Some((0, quote!(scope))),
            _ => None,
        };
        if let Some((index, expected)) = relay_adapter {
            self.check_original_stamp(node, index, expected);
        }
        visit::visit_expr_method_call(self, node);
    }
}

#[test]
fn census_ignores_test_only_transport_branches_but_checks_production_branches() {
    let source = syn::parse_file(
        r#"
        fn scoped_raw_call() {
            #[cfg(test)]
            if let Test(transport) = connections {
                transport.call_scoped();
            }
            if enabled {
                transport.call_scoped();
            }
        }
        "#,
    )
    .unwrap();
    let mut census = Census {
        path: "crates/prefrontal-runners/src/llm_runner_consumer/mod.rs".into(),
        ..Census::default()
    };
    census.visit_file(&source);
    assert_eq!(
        census.violations,
        ["crates/prefrontal-runners/src/llm_runner_consumer/mod.rs::scoped_raw_call: scoped transport call bypasses outbound_scope"]
    );
}

#[test]
fn routing_deadline_adapters_must_forward_the_original_scope() {
    for (function, method, expected_receiver) in [
        ("send_with_timeout", "call_scoped_with_timeout", "lease"),
        ("call_scoped", "call_scoped_with_timeout", "self"),
        ("call_scoped_with_timeout", "call_scoped", "self"),
    ] {
        for receiver in [expected_receiver, "other"] {
            for scope in ["scope", "replacement"] {
                let source = syn::parse_file(&format!(
                    "impl Link {{ fn {function}(&self) {{ {receiver}.{method}(body, {scope}, timeout); }} }}"
                ))
                .unwrap();
                let mut census = Census {
                    path: "crates/prefrontal-runners/src/routing_cooldown.rs".into(),
                    ..Census::default()
                };
                census.visit_file(&source);
                assert_eq!(
                    census.violations.is_empty(),
                    receiver == expected_receiver && scope == "scope",
                    "{function}: {receiver}.{method}(body, {scope}, timeout)",
                );
                assert_eq!(
                    census.guarded_routing_calls,
                    usize::from(function == "send_with_timeout"),
                );
            }
        }
    }
}

#[test]
fn census_rejects_dropped_or_replaced_stamps_at_controlled_relay_calls() {
    for (path, prefix, original, replaced) in [
        (
            "crates/prefrontal-core-module/src/forwarding_tool_runtime.rs",
            "web_search_call_scoped(",
            "route.scope.as_ref()",
            "route.scope.as_ref().or(other_stamp)",
        ),
        (
            "crates/prefrontal-core-module/src/manager_runtime/relay_tools.rs",
            "sidekick_reader_web_search_call(",
            "scope",
            "other_stamp",
        ),
    ] {
        for stamp in [original, "None", replaced] {
            let source = syn::parse_file(&format!(
                "fn forward() {{ relay.{prefix}{stamp}, params, budget); }}"
            ))
            .unwrap();
            let mut census = Census {
                path: path.into(),
                ..Census::default()
            };
            census.visit_file(&source);
            assert_eq!(
                census.violations.is_empty(),
                stamp == original,
                "{prefix}{stamp}, …)"
            );
        }
    }
}

#[test]
fn census_checks_route_open_free_function_wrappers() {
    let outside = syn::parse_file(
        r#"
        fn bypass() {
            route_open::open_route_scoped(consumer, target, identity, other_selector, options);
        }
        "#,
    )
    .unwrap();
    let mut census = Census {
        path: "crates/prefrontal-ground/src/remote_workspaces.rs".into(),
        ..Census::default()
    };
    census.visit_file(&outside);
    assert_eq!(
        census.violations,
        ["crates/prefrontal-ground/src/remote_workspaces.rs::bypass: scoped transport call bypasses outbound_scope"]
    );
    assert_eq!(census.scoped_wire_opens, 1);
    assert_eq!(census.guarded_wire_opens, 0);

    for selector in ["self.selector.clone()", "other_selector"] {
        let source = syn::parse_file(&format!(
            "fn wire_open(&self) {{ crate::route_open::open_route_scoped(consumer, target, identity, {selector}, options); }}"
        ))
        .unwrap();
        let mut census = Census {
            path: "crates/prefrontal-ground/src/outbound_scope.rs".into(),
            ..Census::default()
        };
        census.visit_file(&source);
        assert_eq!(census.scoped_wire_opens, 1);
        assert_eq!(census.guarded_wire_opens, 1);
        if selector == "self.selector.clone()" {
            assert!(census.violations.is_empty());
        } else {
            assert_eq!(
                census.violations,
                ["crates/prefrontal-ground/src/outbound_scope.rs::wire_open: open_route_scoped must pass the original transport stamp"]
            );
        }
    }
}

/// Walk production Rust ASTs, not a hand-maintained list of snippets. New
/// scoped sends must use the guarded transport; forwarding and management
/// routes must retain their stamp until the relay's admission check.
#[test]
fn outbound_scoped_route_census_requires_the_guard_and_original_stamp() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let mut census = Census::default();
    for source in [
        "crates/prefrontal-ground/src",
        "crates/prefrontal-runners/src",
        "crates/prefrontal-base/src",
        "crates/prefrontal-campaign/src",
        "crates/prefrontal-core-module/src",
    ] {
        census.scan(&root.join(source), &root);
    }
    assert!(
        census.violations.is_empty(),
        "{}",
        census.violations.join("\n")
    );
    assert_eq!(
        census.guarded_wire_opens, 1,
        "the scoped transport must have exactly one guarded open"
    );
    assert_eq!(census.scoped_wire_opens, census.guarded_wire_opens);
    for site in [
        "crates/prefrontal-ground/src/outbound_scope.rs::new",
        "crates/prefrontal-ground/src/consent_client.rs::open_scoped",
    ] {
        assert!(census.attribute_guards.contains(site), "{site}");
    }
    assert_eq!(
        census.head_checked_opens,
        std::collections::BTreeSet::from([
            "open_route".into(),
            "call_with_result_capability".into()
        ])
    );
    assert_eq!(
        census.guarded_plexus_calls, 2,
        "review new scoped adapter delegations"
    );
    assert_eq!(
        census.guarded_routing_calls, 1,
        "review new scoped routing lease delegations"
    );
    for site in [
        "crates/prefrontal-ground/src/outbound_scope.rs::relay_scope_selector",
        "crates/prefrontal-ground/src/outbound_scope.rs::core_plexus_call_scoped",
        "crates/prefrontal-core-module/src/sidekick_lanes_runtime.rs::sidekick_reader_web_search_call",
        "crates/prefrontal-ground/src/web_search_relay/mod.rs::call_scoped_with_progress",
        "crates/prefrontal-ground/src/web_search_relay/mod.rs::call_scoped",
        "crates/prefrontal-ground/src/web_search_relay/transport.rs::send",
        "crates/prefrontal-ground/src/web_search_relay/transport.rs::call",
        "crates/prefrontal-base/src/head_tools/transport.rs::scoped_open",
    ] {
        assert!(
            census.context_guards.contains(site),
            "{site}: saved scope must be checked before the send fence, route reuse or forwarding"
        );
    }
    assert_eq!(
        census.stamped_entries, 4,
        "review every new transport relay entry for scope preservation"
    );
    assert_eq!(
        census.stamp_guards,
        std::collections::BTreeSet::from([
            "crates/prefrontal-core-module/src/sidekick_lanes_runtime.rs::sidekick_reader_web_search_call".into(),
            "crates/prefrontal-base/src/head_tools/mod.rs::serve".into(),
        ]),
        "every scoped relay must call the common guard"
    );
}

#[test]
fn a_context_saved_under_the_old_module_id_opens_on_the_current_owner() {
    let saved = |module_id: &str| prefrontal_core_store::relay_record::RelayContext {
        session: "ses_head".into(),
        harness: "opencode2".into(),
        project_root: "/repo".into(),
        project_id: None,
        facts: json!({}),
        scope: Some(json!({
            "owner": {"kind": "reserved", "module_id": module_id},
            "ref": "5c0be00000000000000000000000a001",
            "scope_epoch": 3,
            "kind": "head",
        })),
        origin: None,
    };
    let current = Principal::Reserved {
        module_id: prefrontal_core::MODULE_ID.into(),
    };
    for module_id in [
        prefrontal_core::LEGACY_MODULE_ID,
        prefrontal_core::MODULE_ID,
    ] {
        let selector = relay_scope_selector(&saved(module_id), "cerebellum")
            .unwrap()
            .expect("a complete saved scope opens scoped");
        assert_eq!(
            selector,
            ScopeSelector::new(
                current.clone(),
                "5c0be00000000000000000000000a001".to_string(),
                Some(3)
            )
        );
    }
    let other = relay_scope_selector(&saved("aft"), "cerebellum")
        .unwrap()
        .unwrap();
    assert_eq!(
        other,
        ScopeSelector::new(
            Principal::Reserved {
                module_id: "aft".into()
            },
            "5c0be00000000000000000000000a001".to_string(),
            Some(3)
        )
    );
}
