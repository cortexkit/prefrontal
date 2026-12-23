//! Catalog template policy and the shared persona renderer adapter.
//!
//! Core owns the catalog's dependency, reference, contract and byte ceilings.
//! Template execution and value semantics belong to `cortexkit-persona`.

use minijinja::Environment;
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};

use super::role::check::{walk_template_ast, CheckContext};
use super::role::contract::catalog::{
    catalog_context, ROLE_FRONTMATTER_PRESENT, ROLE_TEMPLATE_IMPORT,
};
use super::role::contract::workers::{BuiltinRole, ResultChannel};

mod adapter;
mod authoring;
mod vocabulary;

pub use authoring::{
    analyze_prompt, referenced_options, PreviewText, PromptAnalysis, TemplateDiagnostic,
    TemplateDiagnosticKind,
};
pub use vocabulary::{
    vocabulary, KeyRules, TemplateKind, Vocabulary, VocabularyCategory, VocabularyEntry,
};

pub const SOURCE_BYTES_LIMIT: usize = 1024 * 1024;
pub const COMPOSED_BYTES_LIMIT: usize = 4 * 1024 * 1024;
pub const RENDERED_BYTES_LIMIT: usize = 4 * 1024 * 1024;
pub const TEMPLATE_DEPTH_LIMIT: usize = 16;
// MiniJinja charges evaluation frames as well as logical dependency edges.
// A depth-16 include chain needs 161 frames; leave room for nested statements.
pub const ENGINE_RECURSION_LIMIT: usize = 512;
pub const TEMPLATE_EDGES_LIMIT: usize = 32;
pub const EVALUATION_STEPS_LIMIT: u64 = 100_000;

pub mod contract_context;

pub mod codes {
    pub const PARSE_FAILURE: &str = "persona_parse_failure";
    pub const RENDER_UNDEFINED: &str = "persona_render_undefined";
    pub const RENDER_FAILURE: &str = "persona_render_failure";
    pub const UNKNOWN_REFERENCE: &str = "persona_unknown_reference";
    pub const TEXT_FORBIDDEN_CHAR: &str = "persona_text_forbidden_char";
    pub const TEMPLATE_LIMIT: &str = "persona_template_limit";
    pub const CONTRACT_MISSING: &str = "persona_contract_missing";
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TemplateFailure {
    pub code: &'static str,
    pub message: String,
    pub details: Value,
}

impl TemplateFailure {
    pub(crate) fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            details: json!({}),
        }
    }

    fn limit(limit: &'static str, message: impl Into<String>) -> Self {
        Self {
            code: codes::TEMPLATE_LIMIT,
            message: message.into(),
            details: json!({ "limit": limit }),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TemplateBundle {
    pub entry: String,
    pub sources: BTreeMap<String, String>,
    pub allowed_includes: BTreeSet<String>,
    pub allowed_extends: BTreeSet<String>,
    pub target_role: Option<String>,
    pub persona_kind: Option<crate::persona::wire::PersonaKind>,
    pub context_version: String,
    pub(crate) contract_presence_in_section: bool,
    pub(crate) catalog_worker: Option<&'static BuiltinRole>,
}

impl Default for TemplateBundle {
    fn default() -> Self {
        Self {
            entry: String::new(),
            sources: BTreeMap::new(),
            allowed_includes: BTreeSet::new(),
            allowed_extends: BTreeSet::new(),
            target_role: None,
            persona_kind: None,
            context_version: crate::persona::context::PERSONA_CONTEXT_V1.to_string(),
            contract_presence_in_section: false,
            catalog_worker: None,
        }
    }
}

impl TemplateBundle {
    pub fn new(entry: impl Into<String>) -> Self {
        Self {
            entry: entry.into(),
            ..Self::default()
        }
    }

    pub fn set_target(
        &mut self,
        role: impl Into<String>,
        kind: crate::persona::wire::PersonaKind,
        context_version: impl Into<String>,
    ) {
        self.target_role = Some(role.into());
        self.persona_kind = Some(kind);
        self.context_version = context_version.into();
    }

    pub fn add_source(&mut self, name: impl Into<String>, source: impl Into<String>) {
        self.sources.insert(name.into(), source.into());
    }

    /// Logical sources reached from the composed entry, including transitive includes
    /// and inheritance. Unreached declarations do not contribute fragment bytes.
    pub fn source_closure(&self) -> Result<BTreeSet<String>, TemplateFailure> {
        let graph = dependency_graph(self, self.dependency_policy())?;
        let mut reached = BTreeSet::new();
        let mut pending = vec![self.entry.clone()];
        while let Some(name) = pending.pop() {
            if reached.insert(name.clone()) {
                if let Some(edges) = graph.get(&name) {
                    pending.extend(edges.iter().map(|(_, target)| target.clone()));
                }
            }
        }
        Ok(reached)
    }

    pub fn validate(&self) -> Result<(), TemplateFailure> {
        self.validate_with_policy(self.dependency_policy())
    }

    fn dependency_policy(&self) -> DependencyPolicy {
        if self.catalog_worker.is_some() {
            DependencyPolicy::CatalogWorker
        } else {
            DependencyPolicy::Role
        }
    }

    fn validate_with_policy(&self, policy: DependencyPolicy) -> Result<(), TemplateFailure> {
        validate_source_limits(self)?;
        let dependencies = dependency_graph(self, policy)?;
        validate_graph(self, &dependencies)?;
        let env = analysis_environment(self)?;
        validate_references(self, &env, &dependencies)
    }

    pub fn render(&self, context: &Value) -> Result<String, TemplateFailure> {
        self.validate()?;
        self.render_validated(context)
    }

    fn render_validated(&self, context: &Value) -> Result<String, TemplateFailure> {
        let rendered = adapter::render(self, context)?;
        if rendered.len() > RENDERED_BYTES_LIMIT {
            return Err(TemplateFailure::limit(
                "rendered_bytes",
                format!(
                    "rendered output is {} bytes; limit is {RENDERED_BYTES_LIMIT}",
                    rendered.len()
                ),
            ));
        }
        Ok(rendered)
    }
}

// Compile only for the catalog's static reference policy. No template executes
// in this environment; the shared crate owns the rendering environment.
fn analysis_environment<'source>(
    bundle: &'source TemplateBundle,
) -> Result<Environment<'source>, TemplateFailure> {
    let mut env = Environment::new();
    for (name, source) in &bundle.sources {
        env.add_template(name, source)
            .map_err(|error| TemplateFailure::new(codes::PARSE_FAILURE, error.to_string()))?;
    }
    Ok(env)
}

fn validate_source_limits(bundle: &TemplateBundle) -> Result<(), TemplateFailure> {
    let mut composed = 0usize;
    for (name, source) in &bundle.sources {
        if source.len() > SOURCE_BYTES_LIMIT {
            return Err(TemplateFailure::limit(
                "source_bytes",
                format!(
                    "template `{name}` is {} bytes; limit is {SOURCE_BYTES_LIMIT}",
                    source.len()
                ),
            ));
        }
        if source.contains('\u{2014}') {
            return Err(TemplateFailure::new(
                codes::TEXT_FORBIDDEN_CHAR,
                format!("template `{name}` contains forbidden U+2014"),
            ));
        }
        composed = composed.saturating_add(source.len());
    }
    if composed > COMPOSED_BYTES_LIMIT {
        return Err(TemplateFailure::limit(
            "composed_bytes",
            format!("composed bundle is {composed} bytes; limit is {COMPOSED_BYTES_LIMIT}"),
        ));
    }
    if !bundle.sources.contains_key(&bundle.entry) {
        return Err(TemplateFailure::new(
            codes::PARSE_FAILURE,
            format!("entry template `{}` is missing", bundle.entry),
        ));
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DependencyKind {
    Include,
    Extends,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum DependencyPolicy {
    Role,
    PersonaLayer,
    CatalogWorker,
}

fn dependency_graph(
    bundle: &TemplateBundle,
    policy: DependencyPolicy,
) -> Result<BTreeMap<String, Vec<(DependencyKind, String)>>, TemplateFailure> {
    let mut graph = BTreeMap::new();
    let mut edge_count = 0usize;
    for (name, source) in &bundle.sources {
        let dependencies = parse_dependency_spans_with_policy(source, policy)?
            .into_iter()
            .map(|(kind, target, _)| (kind, target))
            .collect::<Vec<_>>();
        edge_count = edge_count.saturating_add(dependencies.len());
        graph.insert(name.clone(), dependencies);
    }
    if edge_count > TEMPLATE_EDGES_LIMIT {
        return Err(TemplateFailure::limit(
            "template_edges",
            format!("bundle has {edge_count} template edges; limit is {TEMPLATE_EDGES_LIMIT}"),
        ));
    }
    Ok(graph)
}

pub(crate) const CATALOG_PROMPT_EXTENDS: &str = "persona_prompt_extends";

pub(crate) fn catalog_prompt(source: String) -> Result<TemplateBundle, TemplateFailure> {
    let mut bundle = TemplateBundle::new("_layer:registry");
    bundle.add_source(bundle.entry.clone(), source);
    bundle.validate_with_policy(DependencyPolicy::PersonaLayer)?;
    Ok(bundle)
}

/// Bind only parsed inheritance target expressions, leaving raw text and delimiters intact.
pub fn bind_extends(
    source: &str,
    role: &str,
    parent: Option<&str>,
) -> Result<String, TemplateFailure> {
    let mut bound = source.to_string();
    for (kind, target, span) in parse_dependency_spans(source)?.into_iter().rev() {
        if kind != DependencyKind::Extends {
            continue;
        }
        let parent = parent.ok_or_else(|| {
            include_invalid("extends statement requires a present lower-tier parent")
        })?;
        if target != role {
            return Err(include_invalid(
                "extends target must match the manifest role",
            ));
        }
        bound.replace_range(span, &format!("\"{parent}\""));
    }
    Ok(bound)
}

fn parse_dependency_spans(
    source: &str,
) -> Result<Vec<(DependencyKind, String, std::ops::Range<usize>)>, TemplateFailure> {
    parse_dependency_spans_with_policy(source, DependencyPolicy::Role)
}

fn parse_dependency_spans_with_policy(
    source: &str,
    policy: DependencyPolicy,
) -> Result<Vec<(DependencyKind, String, std::ops::Range<usize>)>, TemplateFailure> {
    use minijinja::machinery::{
        ast::{Expr, Stmt},
        parse,
    };
    fn target(expr: &Expr<'_>) -> Result<String, TemplateFailure> {
        let Expr::Const(value) = expr else {
            return Err(include_invalid(
                "include and extends targets must be literal catalog ids",
            ));
        };
        let Some(value) = value
            .value
            .as_str()
            .filter(|value| is_logical_template_id(value))
        else {
            return Err(include_invalid(
                "template target is not a catalog-owned logical id",
            ));
        };
        Ok(value.to_string())
    }
    fn walk(
        stmt: &Stmt<'_>,
        out: &mut Vec<(DependencyKind, String, std::ops::Range<usize>)>,
        policy: DependencyPolicy,
    ) -> Result<(), TemplateFailure> {
        if policy == DependencyPolicy::CatalogWorker
            && matches!(
                stmt,
                Stmt::Include(_) | Stmt::Extends(_) | Stmt::Import(_) | Stmt::FromImport(_)
            )
        {
            return Err(TemplateFailure::new(
                ROLE_TEMPLATE_IMPORT,
                "A catalog worker role's prompt must be one self-contained template: include, extends and import aren't allowed.",
            ));
        }
        let bodies: Vec<&[Stmt<'_>]> = match stmt {
            Stmt::Template(node) => vec![&node.children],
            Stmt::IfCond(node) => vec![&node.true_body, &node.false_body],
            Stmt::ForLoop(node) => vec![&node.body, &node.else_body],
            Stmt::Block(node) => vec![&node.body],
            Stmt::WithBlock(node) => vec![&node.body],
            Stmt::AutoEscape(node) => vec![&node.body],
            Stmt::FilterBlock(node) => vec![&node.body],
            Stmt::SetBlock(node) => vec![&node.body],
            Stmt::Include(node) => {
                if node.ignore_missing {
                    return Err(include_invalid(
                        "include statements cannot ignore missing targets",
                    ));
                }
                let span = node.name.span();
                out.push((
                    DependencyKind::Include,
                    target(&node.name)?,
                    span.start_offset as usize..span.end_offset as usize,
                ));
                vec![]
            }
            Stmt::Extends(node) => {
                if policy == DependencyPolicy::PersonaLayer {
                    return Err(TemplateFailure::new(CATALOG_PROMPT_EXTENDS,
                        "A persona layer's prompt can't use an extends tag: each layer's text is added after its base's text."));
                }
                let span = node.name.span();
                out.push((
                    DependencyKind::Extends,
                    target(&node.name)?,
                    span.start_offset as usize..span.end_offset as usize,
                ));
                vec![]
            }
            Stmt::Import(_) | Stmt::FromImport(_) => {
                return Err(include_invalid(
                    "imports are not catalog include or inheritance edges",
                ))
            }
            Stmt::EmitRaw(_) | Stmt::EmitExpr(_) | Stmt::Set(_) | Stmt::Do(_) => vec![],
        };
        for body in bodies {
            for child in body {
                walk(child, out, policy)?;
            }
        }
        Ok(())
    }
    if policy == DependencyPolicy::CatalogWorker
        && source
            .lines()
            .next()
            .is_some_and(|line| line.trim_start_matches('\u{feff}').trim() == "---")
    {
        return Err(TemplateFailure::new(
            ROLE_FRONTMATTER_PRESENT,
            "A catalog worker role's prompt can't start with front matter; the package manifest carries its metadata.",
        ));
    }
    let statement = parse(source, "source", Default::default(), Default::default())
        .map_err(|error| TemplateFailure::new(codes::PARSE_FAILURE, error.to_string()))?;
    let mut dependencies = Vec::new();
    walk(&statement, &mut dependencies, policy)?;
    Ok(dependencies)
}

fn is_logical_template_id(value: &str) -> bool {
    let bytes = value.as_bytes();
    !bytes.is_empty()
        && (bytes[0].is_ascii_lowercase() || bytes[0].is_ascii_digit() || bytes[0] == b'_')
        && bytes.iter().all(|byte| {
            byte.is_ascii_lowercase()
                || byte.is_ascii_digit()
                || matches!(byte, b'.' | b'_' | b'-' | b':')
        })
        && value != "."
        && value != ".."
}

fn include_invalid(message: impl Into<String>) -> TemplateFailure {
    TemplateFailure {
        code: codes::PARSE_FAILURE,
        message: message.into(),
        details: json!({
            "failure_class": super::manifest::failure_class::PERSONA_MANIFEST_INCLUDE_INVALID
        }),
    }
}

fn include_cycle(path: &[String]) -> TemplateFailure {
    TemplateFailure {
        code: codes::PARSE_FAILURE,
        message: format!("template dependency cycle: {}", path.join(" -> ")),
        details: json!({
            "failure_class": super::manifest::failure_class::PERSONA_MANIFEST_INCLUDE_CYCLE
        }),
    }
}

fn validate_graph(
    bundle: &TemplateBundle,
    graph: &BTreeMap<String, Vec<(DependencyKind, String)>>,
) -> Result<(), TemplateFailure> {
    for (source, dependencies) in graph {
        for (kind, target) in dependencies {
            if !bundle.sources.contains_key(target) {
                return Err(include_invalid(format!(
                    "template `{source}` references missing target `{target}`"
                )));
            }
            let allowed = match kind {
                DependencyKind::Include => &bundle.allowed_includes,
                DependencyKind::Extends => &bundle.allowed_extends,
            };
            if !allowed.contains(target) {
                return Err(include_invalid(format!(
                    "template `{source}` references undeclared target `{target}`"
                )));
            }
        }
    }
    let mut complete = BTreeMap::new();
    for name in bundle.sources.keys() {
        let mut visiting = Vec::new();
        visit_depth(name, graph, &mut visiting, &mut complete, 0)?;
    }
    Ok(())
}

/// The entry template plus every template it extends or includes, transitively.
fn reachable_from_entry(
    entry: &str,
    graph: &BTreeMap<String, Vec<(DependencyKind, String)>>,
) -> BTreeSet<String> {
    let mut seen = BTreeSet::new();
    let mut stack = vec![entry.to_string()];
    while let Some(name) = stack.pop() {
        if !seen.insert(name.clone()) {
            continue;
        }
        if let Some(dependencies) = graph.get(&name) {
            stack.extend(dependencies.iter().map(|(_, target)| target.clone()));
        }
    }
    seen
}

fn visit_depth(
    name: &str,
    graph: &BTreeMap<String, Vec<(DependencyKind, String)>>,
    visiting: &mut Vec<String>,
    complete: &mut BTreeMap<String, usize>,
    depth: usize,
) -> Result<(), TemplateFailure> {
    if let Some(cycle_at) = visiting.iter().position(|entry| entry == name) {
        let mut cycle = visiting[cycle_at..].to_vec();
        cycle.push(name.to_string());
        return Err(include_cycle(&cycle));
    }
    if depth > TEMPLATE_DEPTH_LIMIT {
        return Err(TemplateFailure::limit(
            "template_depth",
            format!("template dependency depth {depth} exceeds limit {TEMPLATE_DEPTH_LIMIT}"),
        ));
    }
    // A suffix checked from a shallower root must be revisited on a deeper path.
    if complete
        .get(name)
        .is_some_and(|checked_depth| *checked_depth >= depth)
    {
        return Ok(());
    }
    visiting.push(name.to_string());
    if let Some(dependencies) = graph.get(name) {
        for (_, target) in dependencies {
            visit_depth(target, graph, visiting, complete, depth + 1)?;
        }
    }
    visiting.pop();
    complete.insert(name.to_string(), depth);
    Ok(())
}

/// Check every compiled branch before rendering any declared context. This
/// strictness keeps a typo from turning into silent prompt loss in one harness.
fn validate_references(
    bundle: &TemplateBundle,
    env: &Environment<'_>,
    dependencies: &BTreeMap<String, Vec<(DependencyKind, String)>>,
) -> Result<(), TemplateFailure> {
    if let Some(role) = bundle.catalog_worker {
        let shape = catalog_context(role, ResultChannel::Text, &Value::Null);
        for name in bundle.sources.keys() {
            let template = env
                .get_template(name)
                .map_err(|error| TemplateFailure::new(codes::PARSE_FAILURE, error.to_string()))?;
            let unknown = template
                .undeclared_variables(true)
                .into_iter()
                .filter(|reference| {
                    let root = reference.split('.').next().unwrap_or_default();
                    shape.get(root).is_none()
                })
                .min();
            if let Some(reference) = unknown {
                return Err(unknown_catalog_reference(name, &reference));
            }
        }
        // MiniJinja checks undeclared roots in all branches but does not track
        // full paths through bracket lookups. The AST walk checks actual accesses.
        return walk_template_ast(
            &bundle.entry,
            &bundle.sources,
            &CheckContext::for_catalog_references(role.id, &shape),
        );
    }
    // Contract presence is a property of what renders: the entry and everything it
    // extends or includes. A lower layer that the entry replaces outright is still a
    // source in the bundle (it must validate), but a `{{ contract }}` living only
    // there never reaches the served bytes, so it cannot satisfy presence.
    let rendered = reachable_from_entry(&bundle.entry, dependencies);
    let mut saw_contract = false;
    for name in bundle.sources.keys() {
        let template = env
            .get_template(name)
            .map_err(|error| TemplateFailure::new(codes::PARSE_FAILURE, error.to_string()))?;
        let mut references = template
            .undeclared_variables(true)
            .into_iter()
            .collect::<Vec<_>>();
        references.sort();
        for reference in references {
            let allowed = if reference == "contract" {
                let is_allowed = contract_context::is_contract_reference_allowed(
                    bundle.target_role.as_deref(),
                    bundle.persona_kind,
                    &bundle.context_version,
                );
                if is_allowed && rendered.contains(name) {
                    saw_contract = true;
                }
                is_allowed
            } else if reference == "contract.submit_tool" {
                matches!(
                    bundle.target_role.as_deref(),
                    Some("mason" | "athena.panel_member")
                ) && bundle.persona_kind == Some(crate::persona::wire::PersonaKind::Role)
                    && matches!(
                        bundle.context_version.as_str(),
                        crate::persona::context::PERSONA_CONTEXT_V1
                            | crate::persona::context::v2::PERSONA_CONTEXT_V2
                    )
            } else {
                is_known_context_reference(&reference)
            };
            if !allowed {
                return Err(TemplateFailure {
                    code: codes::UNKNOWN_REFERENCE,
                    message: format!(
                        "template `{name}` references `{reference}` outside {}",
                        bundle.context_version
                    ),
                    details: json!({ "reference": reference }),
                });
            }
        }
    }

    if !bundle.contract_presence_in_section
        && contract_context::is_contract_presence_required(
            bundle.target_role.as_deref(),
            bundle.persona_kind,
            &bundle.context_version,
        )
        && !saw_contract
    {
        return Err(TemplateFailure::new(
            codes::CONTRACT_MISSING,
            format!(
                "derived role `{}` must render `{{{{ contract }}}}`",
                bundle.target_role.as_deref().unwrap_or_default()
            ),
        ));
    }

    Ok(())
}

pub(crate) fn unknown_catalog_reference(template: &str, reference: &str) -> TemplateFailure {
    TemplateFailure {
        code: codes::UNKNOWN_REFERENCE,
        message: format!(
            "template `{template}` references `{reference}` outside the catalog worker context"
        ),
        details: json!({"reference": reference}),
    }
}

/// The values templates read under `limits`.
fn module_limits() -> Value {
    json!({
        // Most readers that run at once for one sidekick call; the lead role
        // states it.
        (vocabulary::MODULE_LIMIT_PATH.split_once('.').expect("limit path").1): crate::sidekick::lanes::MAX_TASKS,
    })
}

fn is_known_context_reference(path: &str) -> bool {
    vocabulary::known_head_path(&path.split('.').collect::<Vec<_>>())
}

#[cfg(test)]
mod composition_tests {
    use super::*;

    #[test]
    fn persona_options_root_renders_effective_values_and_supports_absence() {
        assert!(is_known_context_reference("options"));
        assert!(is_known_context_reference("options.reply_style"));
        assert!(!is_known_context_reference("options.reply_style.title"));
        let mut bundle = TemplateBundle::new("entry");
        bundle.add_source(
            "entry",
            "{% if options.reply_style is defined %}{{ options.reply_style }}{% endif %}",
        );
        assert_eq!(bundle.render(&json!({})).unwrap(), "");
        assert_eq!(
            bundle
                .render(&json!({"options": {"reply_style": "while_working"}}))
                .unwrap(),
            "while_working",
        );
    }

    #[test]
    fn persona_capabilities_root_supports_tag_lookup_and_legacy_absence() {
        let mut bundle = TemplateBundle::new("entry");
        bundle.add_source(
            "entry",
            concat!(
            "{% if capabilities['code.read/v1'] is defined %}",
            "{{ capabilities['code.read/v1'].state }} {{ capabilities['code.read/v1'].delivery }} ",
            "{{ capabilities['code.read/v1'].tools[0] }}{% endif %}",
        ),
        );
        assert_eq!(bundle.render(&json!({})).unwrap(), "");
        assert_eq!(
            bundle
                .render(&json!({"capabilities":{"code.read/v1":{
                    "state":"served", "delivery":"pinned", "tools":["read"]
                }}}))
                .unwrap(),
            "served pinned read"
        );
    }

    fn include_chain(depth: usize) -> TemplateBundle {
        let mut bundle = TemplateBundle::new("entry");
        bundle.add_source("entry", format!("{{% include \"f{depth}\" %}}"));
        for n in 1..=depth {
            let name = format!("f{n}");
            bundle.allowed_includes.insert(name.clone());
            bundle.add_source(
                name,
                if n == 1 {
                    "BOTTOM".into()
                } else {
                    format!("{{% include \"f{}\" %}}", n - 1)
                },
            );
        }
        bundle
    }

    #[test]
    fn grant_maps_read_absent_and_denied_names_as_false_and_still_enumerate() {
        let mut bundle = TemplateBundle::new("entry");
        bundle.add_source(
            "entry",
            "{% if tools.served %}S{% endif %}{% if tools.denied %}D{% endif %}{% if tools.absent %}A{% endif %}\
             {% if mcp.absent %}M{% endif %}{% if modules.absent %}O{% endif %}\
             |{% for name in tools %}{{ name }},{% endfor %}|",
        );
        let context = json!({
            "tools": {"served": true, "denied": false},
            "mcp": {},
            "modules": {},
        });
        assert_eq!(bundle.render(&context).unwrap(), "S|denied,served,|");
        // Every other key stays strict: a known key whose value is missing at
        // render time fails instead of reading as empty.
        let mut strict = TemplateBundle::new("entry");
        strict.add_source("entry", "{% if config.board.enabled %}X{% endif %}");
        let failure = strict.render(&json!({"config": {}})).unwrap_err();
        assert_eq!(failure.code, codes::RENDER_UNDEFINED);
    }

    #[test]
    fn depth_sixteen_renders_with_measured_engine_margin() {
        let bundle = include_chain(TEMPLATE_DEPTH_LIMIT);
        let minimum = (1..=ENGINE_RECURSION_LIMIT)
            .find(|limit| adapter::render_with_recursion(&bundle, &json!({}), *limit).is_ok())
            .unwrap();
        println!("depth-16 engine minimum={minimum}, budget={ENGINE_RECURSION_LIMIT}");
        assert_eq!(
            minimum, 161,
            "re-measure the engine budget when MiniJinja frame accounting changes"
        );
        assert!(ENGINE_RECURSION_LIMIT >= minimum * 2);
        assert_eq!(bundle.render(&json!({})).unwrap(), "BOTTOM");
    }

    #[test]
    fn depth_sixteen_inheritance_renders() {
        let mut bundle = TemplateBundle::new("f16");
        bundle.add_source("f0", "{% block prefix %}BOTTOM{% endblock %}");
        for n in 1..=TEMPLATE_DEPTH_LIMIT {
            bundle.allowed_extends.insert(format!("f{}", n - 1));
            bundle.add_source(format!("f{n}"), format!("{{% extends \"f{}\" %}}", n - 1));
        }
        assert_eq!(bundle.render(&json!({})).unwrap(), "BOTTOM");
    }

    #[test]
    fn nested_engine_recursion_failure_names_limit() {
        let bundle = include_chain(2);
        let failure = adapter::render_with_recursion(&bundle, &json!({}), 16).unwrap_err();
        assert_eq!(failure.code, codes::TEMPLATE_LIMIT);
        assert_eq!(failure.details["limit"], "engine_recursion");
    }
}
