//! AST-aware walk over catalog role templates before rendering.
//!
//! Validates:
//! - Bare tool names outside conditionals are refused.
//! - Truthiness, not membership: `{% if "aft_zoom" in tools %}` does NOT enable `aft_zoom`.
//! - Literals in `else` branches are refused.
//! - Literals guarded by a different tool's name are refused.
//! - `mcp` tools must be guarded through `{% if mcp.<name> %}`.
//! - Guarding an `mcp` tool through `tools` is refused.
//! - Guarding a `tools` tool through `mcp` is refused.
//! - Traversal follows `include` statements and inherited `block` overrides.

use std::collections::{BTreeMap, BTreeSet};

use minijinja::machinery::ast::{BinOpKind, CallArg, Expr, Stmt};
use minijinja::machinery::parse;
use serde_json::{json, Value};

use crate::persona::manifest::ToolCatalog;
use crate::persona::role::roots::RoleTier;
use crate::persona::template::TemplateFailure;
use crate::persona::template::{codes, unknown_catalog_reference};
use crate::persona::tool_names::{is_harness_core, known_tools};

/// Active guard scope tracking truthy tools and MCP items.
#[derive(Debug, Clone, Default)]
pub struct GuardScope {
    pub active_tools: BTreeSet<String>,
    pub active_mcp: BTreeSet<String>,
}

/// The layer and logical file that supplied one composed template source.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TemplateSourceOrigin {
    pub tier: RoleTier,
    pub file: String,
}

impl TemplateSourceOrigin {
    pub fn new(tier: RoleTier, file: impl Into<String>) -> Self {
        Self {
            tier,
            file: file.into(),
        }
    }
}

/// Context for the AST check.
#[derive(Debug, Clone)]
pub struct CheckContext<'a> {
    pub role_id: &'a str,
    pub known_tools: BTreeSet<String>,
    pub known_mcp_tools: BTreeSet<String>,
    pub waived_tools: BTreeSet<String>,
    source_origins: Option<BTreeMap<String, TemplateSourceOrigin>>,
    catalog_shape: Option<&'a Value>,
    allow_harness_core: bool,
}

impl<'a> CheckContext<'a> {
    pub fn new(
        role_id: &'a str,
        tool_catalog: Option<&ToolCatalog>,
        waived_tools: BTreeSet<String>,
    ) -> Self {
        let tools = known_tools(tool_catalog);
        let mcp_tools = tool_catalog
            .map(|c| c.mcp_tools.clone())
            .unwrap_or_default();
        Self {
            role_id,
            known_tools: tools,
            known_mcp_tools: mcp_tools,
            waived_tools,
            source_origins: None,
            catalog_shape: None,
            allow_harness_core: true,
        }
    }

    pub(crate) fn for_catalog_references(role_id: &'a str, shape: &'a Value) -> Self {
        Self {
            role_id,
            known_tools: BTreeSet::new(),
            known_mcp_tools: BTreeSet::new(),
            waived_tools: BTreeSet::new(),
            source_origins: None,
            catalog_shape: Some(shape),
            allow_harness_core: false,
        }
    }

    pub(crate) fn for_catalog_literals(
        role_id: &'a str,
        contract_tools: impl Iterator<Item = &'static str>,
    ) -> Self {
        let mut context = Self::new(role_id, None, BTreeSet::new());
        context.allow_harness_core = false;
        context
            .known_tools
            .extend(contract_tools.map(str::to_owned));
        context
    }

    pub fn with_source_origins(
        mut self,
        source_origins: BTreeMap<String, TemplateSourceOrigin>,
    ) -> Self {
        self.source_origins = Some(source_origins);
        self
    }

    fn source_waives(&self, source_name: &str, tool: &str) -> bool {
        let tier_allows_waivers = match &self.source_origins {
            Some(origins) => origins
                .get(source_name)
                .is_some_and(|origin| origin.tier == RoleTier::Base),
            None => true,
        };
        tier_allows_waivers && self.waived_tools.contains(tool)
    }

    fn source_file<'b>(&'b self, source_name: &'b str) -> &'b str {
        self.source_origins
            .as_ref()
            .and_then(|origins| origins.get(source_name))
            .map_or(source_name, |origin| origin.file.as_str())
    }
}

enum GuardedTool {
    Tool(String),
    Mcp(String),
}

fn extract_guarded_tool(expr: &Expr<'_>) -> Option<GuardedTool> {
    match expr {
        Expr::GetAttr(getattr) => {
            if let Expr::Var(var) = &getattr.expr {
                if var.id == "tools" {
                    return Some(GuardedTool::Tool(getattr.name.to_string()));
                } else if var.id == "mcp" {
                    return Some(GuardedTool::Mcp(getattr.name.to_string()));
                }
            }
            None
        }
        Expr::GetItem(getitem) => {
            if let Expr::Var(var) = &getitem.expr {
                if let Expr::Const(c) = &getitem.subscript_expr {
                    if let Some(s) = c.value.as_str() {
                        if var.id == "tools" {
                            return Some(GuardedTool::Tool(s.to_string()));
                        } else if var.id == "mcp" {
                            return Some(GuardedTool::Mcp(s.to_string()));
                        }
                    }
                }
            }
            None
        }
        _ => None,
    }
}

fn collect_guarded_tools(expr: &Expr<'_>, out: &mut Vec<GuardedTool>) {
    if let Expr::BinOp(binop) = expr {
        if matches!(binop.op, BinOpKind::ScAnd) {
            collect_guarded_tools(&binop.left, out);
            collect_guarded_tools(&binop.right, out);
            return;
        }
    }
    if let Some(guard) = extract_guarded_tool(expr) {
        out.push(guard);
    }
}

/// Walk all templates in `sources` starting from `entry`.
pub fn walk_template_ast(
    entry: &str,
    sources: &BTreeMap<String, String>,
    context: &CheckContext<'_>,
) -> Result<(), TemplateFailure> {
    let mut visited_includes = BTreeSet::new();
    let initial_scope = GuardScope::default();

    // Check entry template
    let Some(entry_source) = sources.get(entry) else {
        return Err(TemplateFailure {
            code: codes::PARSE_FAILURE,
            message: format!("entry template `{entry}` missing"),
            details: json!({}),
        });
    };

    walk_source(
        entry,
        entry_source,
        sources,
        &initial_scope,
        context,
        &mut visited_includes,
    )?;

    // Also walk any other templates that may contain block overrides or templates in the bundle
    for (name, source) in sources {
        if name != entry && !visited_includes.contains(name) {
            walk_source(
                name,
                source,
                sources,
                &initial_scope,
                context,
                &mut visited_includes,
            )?;
        }
    }

    Ok(())
}

pub fn reachable_template_sources(
    entry: &str,
    sources: &BTreeMap<String, String>,
) -> Result<BTreeSet<String>, TemplateFailure> {
    fn visit(
        name: &str,
        sources: &BTreeMap<String, String>,
        reached: &mut BTreeSet<String>,
    ) -> Result<(), TemplateFailure> {
        if !reached.insert(name.to_string()) {
            return Ok(());
        }
        let Some(source) = sources.get(name) else {
            return Ok(());
        };
        let statement =
            parse(source, name, Default::default(), Default::default()).map_err(|e| {
                TemplateFailure {
                    code: codes::PARSE_FAILURE,
                    message: format!("failed to parse template `{name}`: {e}"),
                    details: json!({ "template": name }),
                }
            })?;
        let mut dependencies = BTreeSet::new();
        collect_template_dependencies(&statement, &mut dependencies);
        for dependency in dependencies {
            visit(&dependency, sources, reached)?;
        }
        Ok(())
    }

    let mut reached = BTreeSet::new();
    visit(entry, sources, &mut reached)?;
    Ok(reached)
}

fn collect_template_dependencies(statement: &Stmt<'_>, dependencies: &mut BTreeSet<String>) {
    macro_rules! collect_body {
        ($body:expr) => {
            for child in $body {
                collect_template_dependencies(child, dependencies);
            }
        };
    }
    match statement {
        Stmt::Template(template) => collect_body!(&template.children),
        Stmt::ForLoop(for_loop) => {
            collect_body!(&for_loop.body);
            collect_body!(&for_loop.else_body);
        }
        Stmt::IfCond(if_cond) => {
            collect_body!(&if_cond.true_body);
            collect_body!(&if_cond.false_body);
        }
        Stmt::WithBlock(with_block) => collect_body!(&with_block.body),
        Stmt::SetBlock(set_block) => collect_body!(&set_block.body),
        Stmt::AutoEscape(auto_escape) => collect_body!(&auto_escape.body),
        Stmt::FilterBlock(filter_block) => collect_body!(&filter_block.body),
        Stmt::Block(block) => collect_body!(&block.body),
        Stmt::Include(include) => {
            if let Some(name) = extract_literal_string(&include.name) {
                dependencies.insert(name.to_string());
            }
        }
        Stmt::Extends(extends) => {
            if let Some(name) = extract_literal_string(&extends.name) {
                dependencies.insert(name.to_string());
            }
        }
        Stmt::EmitExpr(_)
        | Stmt::EmitRaw(_)
        | Stmt::Set(_)
        | Stmt::Import(_)
        | Stmt::FromImport(_)
        | Stmt::Do(_) => {}
    }
}

fn walk_source(
    name: &str,
    source: &str,
    sources: &BTreeMap<String, String>,
    scope: &GuardScope,
    context: &CheckContext<'_>,
    visited_includes: &mut BTreeSet<String>,
) -> Result<(), TemplateFailure> {
    visited_includes.insert(name.to_string());
    let stmt = parse(source, name, Default::default(), Default::default()).map_err(|e| {
        TemplateFailure {
            code: codes::PARSE_FAILURE,
            message: format!("failed to parse template `{name}`: {e}"),
            details: json!({ "template": name }),
        }
    })?;

    let markdown_code = if context.catalog_shape.is_none() {
        markdown_code_mask(source)
    } else {
        Vec::new()
    };
    walk_stmt(
        &stmt,
        name,
        source,
        &markdown_code,
        sources,
        scope,
        context,
        visited_includes,
    )
}

fn walk_statements(
    body: &[Stmt<'_>],
    current_file: &str,
    current_source: &str,
    markdown_code: &[bool],
    sources: &BTreeMap<String, String>,
    scope: &GuardScope,
    context: &CheckContext<'_>,
    visited_includes: &mut BTreeSet<String>,
) -> Result<(), TemplateFailure> {
    for child in body {
        walk_stmt(
            child,
            current_file,
            current_source,
            markdown_code,
            sources,
            scope,
            context,
            visited_includes,
        )?;
    }
    Ok(())
}

fn walk_stmt(
    stmt: &Stmt<'_>,
    current_file: &str,
    current_source: &str,
    markdown_code: &[bool],
    sources: &BTreeMap<String, String>,
    scope: &GuardScope,
    context: &CheckContext<'_>,
    visited_includes: &mut BTreeSet<String>,
) -> Result<(), TemplateFailure> {
    macro_rules! walk_body {
        ($body:expr, $child_scope:expr) => {
            walk_statements(
                $body,
                current_file,
                current_source,
                markdown_code,
                sources,
                $child_scope,
                context,
                visited_includes,
            )
        };
    }

    match stmt {
        Stmt::Template(template) => walk_body!(&template.children, scope)?,
        Stmt::IfCond(if_cond) => {
            check_expr(&if_cond.expr, current_file, scope, context)?;
            let mut guards = Vec::new();
            collect_guarded_tools(&if_cond.expr, &mut guards);

            let mut true_scope = scope.clone();
            for guard in guards {
                match guard {
                    GuardedTool::Tool(tool) => {
                        true_scope.active_tools.insert(tool);
                    }
                    GuardedTool::Mcp(tool) => {
                        true_scope.active_mcp.insert(tool);
                    }
                }
            }
            walk_body!(&if_cond.true_body, &true_scope)?;
            walk_body!(&if_cond.false_body, scope)?;
        }
        Stmt::Block(block) => walk_body!(&block.body, scope)?,
        Stmt::ForLoop(for_loop) => {
            check_expr(&for_loop.iter, current_file, scope, context)?;
            if let Some(filter) = &for_loop.filter_expr {
                check_expr(filter, current_file, scope, context)?;
            }
            walk_body!(&for_loop.body, scope)?;
            walk_body!(&for_loop.else_body, scope)?;
        }
        Stmt::WithBlock(with_block) => {
            for (_, value) in &with_block.assignments {
                check_expr(value, current_file, scope, context)?;
            }
            walk_body!(&with_block.body, scope)?;
        }
        Stmt::Set(set) => check_expr(&set.expr, current_file, scope, context)?,
        Stmt::SetBlock(set_block) => {
            if let Some(filter) = &set_block.filter {
                check_expr(filter, current_file, scope, context)?;
            }
            walk_body!(&set_block.body, scope)?;
        }
        Stmt::AutoEscape(auto_escape) => {
            check_expr(&auto_escape.enabled, current_file, scope, context)?;
            walk_body!(&auto_escape.body, scope)?;
        }
        Stmt::FilterBlock(filter_block) => {
            check_expr(&filter_block.filter, current_file, scope, context)?;
            walk_body!(&filter_block.body, scope)?;
        }
        Stmt::Include(include) => {
            check_expr(&include.name, current_file, scope, context)?;
            if let Some(target) = extract_literal_string(&include.name) {
                if let Some(sub_source) = sources.get(target) {
                    walk_source(
                        target,
                        sub_source,
                        sources,
                        scope,
                        context,
                        visited_includes,
                    )?;
                }
            }
        }
        Stmt::Extends(extends) => {
            check_expr(&extends.name, current_file, scope, context)?;
            if let Some(target) = extract_literal_string(&extends.name) {
                if let Some(parent_source) = sources.get(target) {
                    walk_source(
                        target,
                        parent_source,
                        sources,
                        scope,
                        context,
                        visited_includes,
                    )?;
                }
            }
        }
        Stmt::Import(import) => {
            check_expr(&import.expr, current_file, scope, context)?;
        }
        Stmt::FromImport(import) => {
            check_expr(&import.expr, current_file, scope, context)?;
            for (name, alias) in &import.names {
                check_expr(name, current_file, scope, context)?;
                if let Some(alias) = alias {
                    check_expr(alias, current_file, scope, context)?;
                }
            }
        }
        Stmt::Do(do_stmt) => {
            check_expr(&do_stmt.call.expr, current_file, scope, context)?;
            check_call_args(&do_stmt.call.args, current_file, scope, context)?;
        }
        Stmt::EmitRaw(emit_raw) if context.catalog_shape.is_none() => {
            check_raw_text(
                emit_raw.raw,
                current_file,
                current_source,
                markdown_code,
                scope,
                context,
            )?;
        }
        Stmt::EmitRaw(_) => {}
        Stmt::EmitExpr(emit_expr) => {
            check_expr(&emit_expr.expr, current_file, scope, context)?;
        }
        #[allow(unreachable_patterns)]
        _ => return Err(unhandled_ast_node(current_file, "statement")),
    }
    Ok(())
}

fn extract_literal_string<'a>(expr: &'a Expr<'_>) -> Option<&'a str> {
    match expr {
        Expr::Const(c) => c.value.as_str(),
        _ => None,
    }
}

fn check_call_args(
    args: &[CallArg<'_>],
    current_file: &str,
    scope: &GuardScope,
    context: &CheckContext<'_>,
) -> Result<(), TemplateFailure> {
    for arg in args {
        let expression = match arg {
            CallArg::Pos(expression)
            | CallArg::PosSplat(expression)
            | CallArg::Kwarg(_, expression)
            | CallArg::KwargSplat(expression) => expression,
        };
        check_expr(expression, current_file, scope, context)?;
    }
    Ok(())
}

fn unhandled_ast_node(current_file: &str, kind: &str) -> TemplateFailure {
    TemplateFailure {
        code: codes::PARSE_FAILURE,
        message: format!("template `{current_file}` contains an unsupported {kind}"),
        details: json!({ "template": current_file, "ast_node": kind }),
    }
}

fn check_expr(
    expr: &Expr<'_>,
    current_file: &str,
    scope: &GuardScope,
    context: &CheckContext<'_>,
) -> Result<(), TemplateFailure> {
    if let Some(shape) = context.catalog_shape {
        if check_catalog_path(expr, current_file, scope, context, shape)? {
            return Ok(());
        }
    }
    match expr {
        Expr::Var(var) => check_token(var.id, current_file, scope, context)?,
        Expr::Const(constant) if context.catalog_shape.is_none() => {
            if let Some(value) = constant.value.as_str() {
                let markdown_code = markdown_code_mask(value);
                check_raw_text(value, current_file, value, &markdown_code, scope, context)?;
            }
        }
        Expr::Const(_) => {}
        Expr::Slice(slice) => {
            check_expr(&slice.expr, current_file, scope, context)?;
            for bound in [&slice.start, &slice.stop, &slice.step]
                .into_iter()
                .flatten()
            {
                check_expr(bound, current_file, scope, context)?;
            }
        }
        Expr::UnaryOp(unary) => check_expr(&unary.expr, current_file, scope, context)?,
        Expr::BinOp(binary) => {
            // `"x" in tools` is presence, not grant: the host lists a served-but-denied
            // tool as `false`, and the grant map answers `get` for any name so that
            // `tools.x` reads absent as ungranted. Under that map `in` is always true,
            // so the only honest guard is the attribute form; refuse the other at check.
            if context.catalog_shape.is_none() && matches!(binary.op, BinOpKind::In) {
                if let Expr::Var(var) = &binary.right {
                    if ["tools", "mcp", "modules"].contains(&var.id) {
                        return Err(TemplateFailure {
                            code: crate::persona::wire::codes::ROLE_GRANT_PRESENCE_TEST,
                            message: format!(
                                "template `{current_file}` tests membership in `{}`; branch on the grant with `{}.<name>` (an absent name reads as false)",
                                var.id, var.id
                            ),
                            details: json!({ "file": current_file, "map": var.id }),
                        });
                    }
                }
            }
            check_expr(&binary.left, current_file, scope, context)?;
            check_expr(&binary.right, current_file, scope, context)?;
        }
        Expr::IfExpr(if_expr) => {
            check_expr(&if_expr.test_expr, current_file, scope, context)?;
            check_expr(&if_expr.true_expr, current_file, scope, context)?;
            if let Some(false_expr) = &if_expr.false_expr {
                check_expr(false_expr, current_file, scope, context)?;
            }
        }
        Expr::Filter(filter) => {
            if let Some(operand) = &filter.expr {
                check_expr(operand, current_file, scope, context)?;
            }
            check_call_args(&filter.args, current_file, scope, context)?;
        }
        Expr::Test(test) => {
            check_expr(&test.expr, current_file, scope, context)?;
            check_call_args(&test.args, current_file, scope, context)?;
        }
        Expr::GetAttr(getattr) => {
            check_expr(&getattr.expr, current_file, scope, context)?;
        }
        Expr::GetItem(getitem) => {
            check_expr(&getitem.expr, current_file, scope, context)?;
            // Catalog grant keys name entries in a map, not tools in prose.
            let grant_key = !context.allow_harness_core
                && matches!(&getitem.expr, Expr::Var(var) if matches!(var.id, "tools" | "mcp" | "modules"))
                && extract_literal_string(&getitem.subscript_expr).is_some();
            if !grant_key {
                check_expr(&getitem.subscript_expr, current_file, scope, context)?;
            }
        }
        Expr::Call(call) => {
            check_expr(&call.expr, current_file, scope, context)?;
            check_call_args(&call.args, current_file, scope, context)?;
        }
        Expr::List(list) => {
            for item in &list.items {
                check_expr(item, current_file, scope, context)?;
            }
        }
        Expr::Map(map) => {
            for key in &map.keys {
                check_expr(key, current_file, scope, context)?;
            }
            for value in &map.values {
                check_expr(value, current_file, scope, context)?;
            }
        }
        #[allow(unreachable_patterns)]
        _ => return Err(unhandled_ast_node(current_file, "expression")),
    }
    Ok(())
}

fn check_catalog_path(
    expr: &Expr<'_>,
    file: &str,
    scope: &GuardScope,
    context: &CheckContext<'_>,
    shape: &Value,
) -> Result<bool, TemplateFailure> {
    let mut keys = Vec::new();
    let mut base = expr;
    let root = loop {
        match base {
            Expr::Var(var) => break var.id,
            Expr::GetAttr(attr) => {
                keys.push((Some(attr.name), None));
                base = &attr.expr;
            }
            Expr::GetItem(item) => {
                keys.push((
                    extract_literal_string(&item.subscript_expr),
                    Some(&item.subscript_expr),
                ));
                base = &item.expr;
            }
            _ => return Ok(false),
        }
    };
    let Some(mut member) = shape.get(root) else {
        // The compiler checks undeclared names, not local template variables.
        return Ok(false);
    };
    if matches!(root, "tools" | "mcp" | "modules") && keys.len() <= 1 {
        if let Some((_, Some(index))) = keys.first() {
            check_expr(index, file, scope, context)?;
        }
        return Ok(true);
    }
    let reference = std::iter::once(root)
        .chain(
            keys.iter()
                .rev()
                .map(|(key, _)| key.unwrap_or("[dynamic key]")),
        )
        .collect::<Vec<_>>()
        .join(".");
    let unknown = || unknown_catalog_reference(file, &reference);
    for (key, _) in keys.into_iter().rev() {
        member = key.and_then(|key| member.get(key)).ok_or_else(&unknown)?;
    }
    // Closed maps are available through their declared fields, not as whole
    // objects. The catalog context also lists expertise itself as a value.
    if member.is_object() && reference != "user.effective_expertise" {
        return Err(unknown());
    }
    Ok(true)
}

fn check_raw_text(
    raw: &str,
    current_file: &str,
    current_source: &str,
    source_markdown_code: &[bool],
    scope: &GuardScope,
    context: &CheckContext<'_>,
) -> Result<(), TemplateFailure> {
    let fallback_markdown_code;
    let markdown_code = match subslice_offset(current_source, raw) {
        Some(offset) if offset + raw.len() <= source_markdown_code.len() => {
            &source_markdown_code[offset..offset + raw.len()]
        }
        _ => {
            fallback_markdown_code = markdown_code_mask(raw);
            &fallback_markdown_code
        }
    };
    let bytes = raw.as_bytes();
    let mut cursor = 0;

    while cursor < bytes.len() {
        if !is_tool_name_start(bytes[cursor]) {
            cursor += 1;
            continue;
        }

        let start = cursor;
        cursor += 1;
        while cursor < bytes.len() && is_tool_name_continuation(bytes[cursor]) {
            cursor += 1;
        }

        let mut end = cursor;
        while end > start && matches!(bytes[end - 1], b'.' | b'-') {
            end -= 1;
        }
        if end == start {
            continue;
        }

        let token = &raw[start..end];
        let is_markdown_code = markdown_code[start..end].iter().any(|in_code| *in_code);
        if is_explicit_tool_reference(raw, start, end, token, is_markdown_code) {
            check_token(token, current_file, scope, context)?;
        }
    }

    Ok(())
}

fn subslice_offset(whole: &str, part: &str) -> Option<usize> {
    let whole_start = whole.as_ptr() as usize;
    let whole_end = whole_start.checked_add(whole.len())?;
    let part_start = part.as_ptr() as usize;
    let part_end = part_start.checked_add(part.len())?;
    (part_start >= whole_start && part_end <= whole_end).then_some(part_start - whole_start)
}

fn is_tool_name_start(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || byte == b'_'
}

fn is_tool_name_continuation(byte: u8) -> bool {
    is_tool_name_start(byte) || matches!(byte, b'.' | b'-')
}

fn markdown_code_mask(raw: &str) -> Vec<bool> {
    let bytes = raw.as_bytes();
    let mut code = vec![false; bytes.len()];
    let mut fenced = vec![false; bytes.len()];
    let mut active_fence: Option<(u8, usize)> = None;
    let mut line_start = 0;

    while line_start < bytes.len() {
        let line_break = bytes[line_start..]
            .iter()
            .position(|byte| *byte == b'\n')
            .map(|offset| line_start + offset);
        let line_end = line_break.unwrap_or(bytes.len());
        let next_line = line_break.map_or(bytes.len(), |index| index + 1);
        let content_end = line_end
            .checked_sub(1)
            .filter(|index| bytes[*index] == b'\r')
            .unwrap_or(line_end);
        let marker = markdown_fence_marker(&bytes[line_start..content_end]);

        match active_fence {
            Some((fence_byte, minimum_run)) => {
                fenced[line_start..next_line].fill(true);
                let closes_fence = marker.is_some_and(|(byte, run, suffix)| {
                    byte == fence_byte
                        && run >= minimum_run
                        && bytes[line_start + suffix..content_end]
                            .iter()
                            .all(u8::is_ascii_whitespace)
                });
                if closes_fence {
                    active_fence = None;
                } else {
                    code[line_start..next_line].fill(true);
                }
            }
            None => {
                if let Some((fence_byte, run, _)) = marker {
                    fenced[line_start..next_line].fill(true);
                    active_fence = Some((fence_byte, run));
                }
            }
        }

        line_start = next_line;
    }

    let mut cursor = 0;
    while cursor < bytes.len() {
        if fenced[cursor] || bytes[cursor] != b'`' {
            cursor += 1;
            continue;
        }

        let opening_start = cursor;
        while cursor < bytes.len() && !fenced[cursor] && bytes[cursor] == b'`' {
            cursor += 1;
        }
        let delimiter_len = cursor - opening_start;
        let content_start = cursor;
        let mut closing_start = None;

        while cursor < bytes.len() {
            if fenced[cursor] || bytes[cursor] != b'`' {
                cursor += 1;
                continue;
            }

            let candidate_start = cursor;
            while cursor < bytes.len() && !fenced[cursor] && bytes[cursor] == b'`' {
                cursor += 1;
            }
            if cursor - candidate_start == delimiter_len {
                closing_start = Some(candidate_start);
                break;
            }
        }

        if let Some(closing_start) = closing_start {
            code[content_start..closing_start].fill(true);
        } else {
            cursor = content_start;
        }
    }

    code
}

fn markdown_fence_marker(line: &[u8]) -> Option<(u8, usize, usize)> {
    let indentation = line.iter().take_while(|byte| **byte == b' ').count();
    if indentation > 3 {
        return None;
    }

    let marker = *line.get(indentation)?;
    if !matches!(marker, b'`' | b'~') {
        return None;
    }

    let run = line[indentation..]
        .iter()
        .take_while(|byte| **byte == marker)
        .count();
    (run >= 3).then_some((marker, run, indentation + run))
}

fn is_explicit_tool_reference(
    raw: &str,
    start: usize,
    end: usize,
    token: &str,
    is_markdown_code: bool,
) -> bool {
    // CLI options in code are not tool references, even when their names match
    // tools. A single dash only marks a flag when the option is one letter.
    let before = &raw[..start];
    if is_markdown_code
        && (before.ends_with("--")
            || (token.len() == 1 && before.ends_with('-') && !before.ends_with("--")))
    {
        return false;
    }

    // Underscored names are unambiguous tool identifiers. Generic words such as
    // "search" count only when call-shaped or marked as code, so ordinary prose
    // cannot accidentally become a tool reference.
    if token.contains('_') || is_markdown_code {
        return true;
    }

    let before = raw[..start].chars().next_back();
    let after = raw[end..].chars().next();
    matches!(before, Some('`' | '\'' | '"')) || matches!(after, Some('`' | '\'' | '"' | '('))
}

fn check_token(
    token: &str,
    current_file: &str,
    scope: &GuardScope,
    context: &CheckContext<'_>,
) -> Result<(), TemplateFailure> {
    // Built-in roles may rely on harness core tools; catalog roles may not.
    if context.allow_harness_core && is_harness_core(token) {
        return Ok(());
    }

    // 2. AFT-prefixed spellings use the same waiver entry as their bare tool name.
    // This keeps the exception vocabulary canonical while authored tiers still
    // receive an empty waiver set.
    let canonical_token = token.strip_prefix("aft_").unwrap_or(token);
    if context.source_waives(current_file, canonical_token) {
        return Ok(());
    }

    let source_file = context.source_file(current_file);

    // 3. Check standard / AFT tools
    if context.known_tools.contains(token) {
        if scope.active_tools.contains(token) {
            return Ok(());
        }
        return Err(TemplateFailure {
            code: crate::persona::wire::codes::ROLE_BARE_TOOL_LITERAL,
            message: format!(
                "template `{source_file}` contains bare tool `{token}` outside truthy `tools.{token}` conditional"
            ),
            details: json!({
                "role": context.role_id,
                "tool": token,
                "file": source_file,
            }),
        });
    }

    // 4. MCP names: only a truthy `mcp.<name>` guard covers them.
    if context.known_mcp_tools.contains(token) {
        if scope.active_mcp.contains(token) {
            return Ok(());
        }
        return Err(TemplateFailure {
            code: crate::persona::wire::codes::ROLE_BARE_TOOL_LITERAL,
            message: format!(
                "template `{source_file}` contains bare MCP tool `{token}` outside truthy `mcp.{token}` conditional"
            ),
            details: json!({
                "role": context.role_id,
                "tool": token,
                "file": source_file,
            }),
        });
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn walk_raw(raw: &str, context: &CheckContext<'_>) -> Result<(), TemplateFailure> {
        walk_template_ast(
            "entry",
            &BTreeMap::from([("entry".to_string(), raw.to_string())]),
            context,
        )
    }

    #[test]
    fn review_fenced_tool_is_detected() {
        let context = CheckContext::new("mason", None, BTreeSet::new());

        let inline_control = walk_raw("`search`", &context).unwrap_err();
        assert_eq!(
            inline_control.code,
            crate::persona::wire::codes::ROLE_BARE_TOOL_LITERAL
        );

        let fenced = walk_raw("```\nsearch\n```", &context).unwrap_err();
        assert_eq!(
            fenced.code,
            crate::persona::wire::codes::ROLE_BARE_TOOL_LITERAL
        );
        assert_eq!(fenced.details["tool"], "search");

        for source in [
            "Before\n```text\nlet query = value;\nsearch\n```\nAfter",
            "Before\n~~~text\nsearch\n~~~\nAfter",
            "```\n{% if tools.read %}\nsearch\n{% endif %}\n```",
            "Use ` search ` for the query.",
            "Use `` search `` for the query.",
            "Use `{{ value }} search` for the query.",
        ] {
            let error = walk_raw(source, &context).unwrap_err();
            assert_eq!(
                error.code,
                crate::persona::wire::codes::ROLE_BARE_TOOL_LITERAL
            );
            assert_eq!(error.details["tool"], "search");
        }

        let mut dotted_context = context.clone();
        dotted_context.known_tools.insert("docs.search".to_string());
        let dotted = walk_raw("Call \"docs.search\".", &dotted_context).unwrap_err();
        assert_eq!(dotted.details["tool"], "docs.search");

        assert!(walk_raw("```\nSearch\n```", &context).is_ok());
        assert!(walk_raw("Call \"Docs.search\".", &dotted_context).is_ok());
        assert!(walk_raw("Once you delegate a search", &context).is_ok());
    }

    #[test]
    fn command_line_flags_in_code_spans_are_not_bare_tool_literals() {
        let mut context = CheckContext::new("mason", None, BTreeSet::new());
        context.known_tools.insert("w".to_string());

        assert!(walk_raw("`biome check --write`", &context).is_ok());
        assert!(walk_raw("`-w`", &context).is_ok());

        for source in ["`write`", "`-- write`", "`-write`"] {
            let error = walk_raw(source, &context).unwrap_err();
            assert_eq!(
                error.code,
                crate::persona::wire::codes::ROLE_BARE_TOOL_LITERAL
            );
            assert_eq!(error.details["tool"], "write");
        }
    }

    #[test]
    fn source_specific_waivers_preserve_parent_include_guard() {
        let sources = BTreeMap::from([
            (
                "base".to_string(),
                "{% if tools.work %}{% include 'part' %}{% endif %}".to_string(),
            ),
            ("part".to_string(), "Call work({}) now.".to_string()),
        ]);
        let origins = BTreeMap::from([
            (
                "base".to_string(),
                TemplateSourceOrigin::new(RoleTier::Base, "base/PERSONA.md"),
            ),
            (
                "part".to_string(),
                TemplateSourceOrigin::new(RoleTier::Project, "project/fragments/part.md"),
            ),
        ]);
        let context = CheckContext::new("mason", None, BTreeSet::from(["work".to_string()]))
            .with_source_origins(origins);

        assert!(walk_template_ast("base", &sources, &context).is_ok());
    }
}
