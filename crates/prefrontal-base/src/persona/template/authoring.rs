use std::collections::BTreeSet;

use minijinja::machinery::{
    ast::{CallArg, Expr, Stmt},
    parse,
};
use serde::Serialize;

use super::{
    codes, validate_source_limits, vocabulary, TemplateBundle, TemplateFailure,
    CATALOG_PROMPT_EXTENDS,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TemplateDiagnosticKind {
    Syntax,
    Limit,
    UnknownReference,
    UndeclaredOption,
    Render,
}

#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct TemplateDiagnostic {
    pub kind: TemplateDiagnosticKind,
    pub code: &'static str,
    pub message: String,
    pub line: Option<usize>,
    pub column: Option<usize>,
}

impl TemplateDiagnostic {
    pub fn from_validation(error: TemplateFailure) -> Self {
        use TemplateDiagnosticKind::*;
        let kind = match error.code {
            codes::TEMPLATE_LIMIT => Limit,
            codes::UNKNOWN_REFERENCE => UnknownReference,
            _ => Syntax,
        };
        Self {
            kind,
            code: error.code,
            message: error.message.to_string(),
            line: None,
            column: None,
        }
    }

    pub fn from_render(error: TemplateFailure) -> Self {
        Self {
            kind: TemplateDiagnosticKind::Render,
            code: error.code,
            message: error.message.to_string(),
            line: None,
            column: None,
        }
    }

    fn at(mut self, source: &str, offset: usize) -> Self {
        if let Some(prefix) = source.get(..offset) {
            self.line = Some(prefix.bytes().filter(|byte| *byte == b'\n').count() + 1);
            self.column = Some(
                prefix
                    .rsplit('\n')
                    .next()
                    .unwrap_or_default()
                    .chars()
                    .count()
                    + 1,
            );
        }
        self
    }
}

#[derive(Debug, Default, PartialEq, Eq, Serialize)]
pub struct PromptAnalysis {
    pub referenced: Option<BTreeSet<String>>,
    pub errors: Vec<TemplateDiagnostic>,
}

#[derive(Debug, Serialize)]
pub struct PreviewText {
    pub instructions: Option<String>,
    pub referenced: Option<BTreeSet<String>>,
    pub unreferenced: Option<BTreeSet<String>>,
    pub errors: Vec<TemplateDiagnostic>,
}

impl TemplateBundle {
    pub fn preview_text(
        &self,
        own_prompt: &str,
        options: &BTreeSet<&str>,
        context: &serde_json::Value,
    ) -> PreviewText {
        let fatal = |errors| PreviewText {
            instructions: None,
            referenced: None,
            unreferenced: None,
            errors,
        };
        let PromptAnalysis {
            referenced,
            mut errors,
        } = analyze_prompt(own_prompt, options);
        let Some(referenced) = referenced else {
            return fatal(errors);
        };
        // A composed source can exceed a limit even if the authored layer
        // fits. Report that before reference diagnostics from the layer.
        if let Err(error) = self.validate() {
            let diagnostic = TemplateDiagnostic::from_validation(error);
            if diagnostic.kind != TemplateDiagnosticKind::UnknownReference {
                return fatal(vec![diagnostic]);
            }
            if errors.is_empty() {
                errors.push(diagnostic);
            }
        }
        let all_referenced: BTreeSet<_> = self
            .sources
            .values()
            .flat_map(|source| referenced_options(source))
            .collect();
        let unreferenced = options
            .iter()
            .filter(|id| !all_referenced.contains(**id))
            .map(|id| (*id).to_owned())
            .collect();
        let instructions = if errors.is_empty() {
            match self.render_validated(context) {
                Ok(text) => Some(text),
                Err(error) => {
                    errors.push(TemplateDiagnostic::from_render(error));
                    None
                }
            }
        } else {
            None
        };
        PreviewText {
            instructions,
            referenced: Some(referenced),
            unreferenced: Some(unreferenced),
            errors,
        }
    }
}

/// Report all statically named references in the person's own prompt. Even
/// dead branches are checked; a computed subscript does not name an option.
pub fn analyze_prompt(source: &str, options: &BTreeSet<&str>) -> PromptAnalysis {
    match analyze(source, options) {
        Ok(analysis) => analysis,
        Err(error) => PromptAnalysis {
            referenced: None,
            errors: vec![error],
        },
    }
}

fn analyze(source: &str, options: &BTreeSet<&str>) -> Result<PromptAnalysis, TemplateDiagnostic> {
    let mut bundle = TemplateBundle::new("prompt");
    bundle.add_source("prompt", source);
    if let Err(error) = validate_source_limits(&bundle) {
        let offset = (error.code == codes::TEXT_FORBIDDEN_CHAR)
            .then(|| source.find('\u{2014}'))
            .flatten();
        let failure = TemplateDiagnostic::from_validation(error);
        return Err(if let Some(offset) = offset {
            failure.at(source, offset)
        } else {
            failure
        });
    }
    let statement = parse(source, "prompt", Default::default(), Default::default())
        .map_err(|error| parse_error(source, error))?;
    // Code generation can reject a parsed statement (for example a loop
    // control statement outside a loop), so use the same engine check as render.
    minijinja::Environment::new()
        .add_template("prompt", source)
        .map_err(|error| parse_error(source, error))?;
    let positions = Positions::new(source);
    let mut visitor = Visitor {
        positions: Some(&positions),
        options,
        referenced: BTreeSet::new(),
        issues: Vec::new(),
    };
    visitor.statement(&statement, &mut BTreeSet::new())?;
    visitor
        .issues
        .sort_by_key(|issue| (issue.line, issue.column));
    Ok(PromptAnalysis {
        referenced: Some(visitor.referenced),
        errors: visitor.issues,
    })
}

fn parse_error(source: &str, error: minijinja::Error) -> TemplateDiagnostic {
    let diagnostic = TemplateDiagnostic {
        kind: TemplateDiagnosticKind::Syntax,
        code: codes::PARSE_FAILURE,
        message: error
            .detail()
            .unwrap_or("The persona prompt has invalid syntax.")
            .to_owned(),
        line: error.line(),
        column: None,
    };
    match error.range() {
        Some(range) => diagnostic.at(source, range.start),
        None => diagnostic,
    }
}

/// Collect option names from already validated ancestor sources without
/// reporting their diagnostics as if they were in the person's own prompt.
pub fn referenced_options(source: &str) -> BTreeSet<String> {
    let Ok(statement) = parse(source, "prompt", Default::default(), Default::default()) else {
        return BTreeSet::new();
    };
    let mut visitor = Visitor {
        positions: None,
        options: &BTreeSet::new(),
        referenced: BTreeSet::new(),
        issues: Vec::new(),
    };
    let _ = visitor.statement(&statement, &mut BTreeSet::new());
    visitor.referenced
}

struct Visitor<'a> {
    positions: Option<&'a Positions>,
    options: &'a BTreeSet<&'a str>,
    referenced: BTreeSet<String>,
    issues: Vec<TemplateDiagnostic>,
}

type Scope<'a> = BTreeSet<&'a str>;

// Store line starts and bypass UTF-8 continuation bytes when turning an AST
// offset into a column. Prescanning avoids a rescan of the prompt per error.
struct Positions {
    line_starts: Vec<usize>,
    continuations: Vec<usize>,
}

impl Positions {
    fn new(source: &str) -> Self {
        let mut line_starts = vec![0];
        let mut continuations = Vec::new();
        for (offset, byte) in source.bytes().enumerate() {
            if byte == b'\n' {
                line_starts.push(offset + 1);
            }
            if byte & 0b1100_0000 == 0b1000_0000 {
                continuations.push(offset);
            }
        }
        Self {
            line_starts,
            continuations,
        }
    }

    fn locate(&self, mut diagnostic: TemplateDiagnostic, offset: usize) -> TemplateDiagnostic {
        let line = self.line_starts.partition_point(|start| *start <= offset);
        let start = self.line_starts[line - 1];
        let skipped = self.continuations.partition_point(|byte| *byte < offset)
            - self.continuations.partition_point(|byte| *byte < start);
        diagnostic.line = Some(line);
        diagnostic.column = Some(offset - start - skipped + 1);
        diagnostic
    }
}

fn assign<'a>(target: &Expr<'a>, scope: &mut Scope<'a>) {
    match target {
        Expr::Var(var) => {
            scope.insert(var.id);
        }
        Expr::List(list) => list.items.iter().for_each(|item| assign(item, scope)),
        _ => {}
    }
}

impl Visitor<'_> {
    fn statements<'a>(
        &mut self,
        body: &[Stmt<'a>],
        scope: &mut Scope<'a>,
    ) -> Result<(), TemplateDiagnostic> {
        for stmt in body {
            self.statement(stmt, scope)?;
        }
        Ok(())
    }

    fn statement<'a>(
        &mut self,
        stmt: &Stmt<'a>,
        scope: &mut Scope<'a>,
    ) -> Result<(), TemplateDiagnostic> {
        match stmt {
            Stmt::Template(node) => self.statements(&node.children, scope)?,
            Stmt::IfCond(node) => {
                self.expression(&node.expr, scope);
                let mut other = scope.clone();
                self.statements(&node.true_body, scope)?;
                self.statements(&node.false_body, &mut other)?;
                scope.retain(|name| other.contains(name));
            }
            Stmt::ForLoop(node) => {
                self.expression(&node.iter, scope);
                let mut child = scope.clone();
                assign(&node.target, &mut child);
                if let Some(filter) = &node.filter_expr {
                    self.expression(filter, &child);
                }
                child.insert("loop");
                self.statements(&node.body, &mut child)?;
                self.statements(&node.else_body, &mut scope.clone())?;
            }
            Stmt::WithBlock(node) => {
                let mut child = scope.clone();
                for (target, expr) in &node.assignments {
                    self.expression(expr, &child);
                    assign(target, &mut child);
                }
                self.statements(&node.body, &mut child)?;
            }
            Stmt::Set(node) => {
                self.expression(&node.expr, scope);
                assign(&node.target, scope);
            }
            Stmt::SetBlock(node) => {
                self.statements(&node.body, &mut scope.clone())?;
                if let Some(filter) = &node.filter {
                    self.expression(filter, scope);
                }
                assign(&node.target, scope);
            }
            Stmt::Block(node) => {
                let mut child = scope.clone();
                child.extend(["super", "self"]);
                self.statements(&node.body, &mut child)?;
            }
            Stmt::AutoEscape(node) => {
                self.expression(&node.enabled, scope);
                self.statements(&node.body, scope)?;
            }
            Stmt::FilterBlock(node) => {
                self.expression(&node.filter, scope);
                self.statements(&node.body, scope)?;
            }
            Stmt::Do(node) => {
                self.expression(&node.call.expr, scope);
                self.arguments(&node.call.args, scope);
            }
            Stmt::EmitExpr(node) => self.expression(&node.expr, scope),
            Stmt::EmitRaw(_) => {}
            Stmt::Extends(node) => {
                self.dependency(CATALOG_PROMPT_EXTENDS, node.name.span().start_offset)?
            }
            Stmt::Include(node) => {
                self.dependency(codes::PARSE_FAILURE, node.name.span().start_offset)?
            }
            Stmt::Import(node) => {
                self.dependency(codes::PARSE_FAILURE, node.expr.span().start_offset)?
            }
            Stmt::FromImport(node) => {
                self.dependency(codes::PARSE_FAILURE, node.expr.span().start_offset)?
            }
        }
        Ok(())
    }

    fn dependency(&self, code: &'static str, offset: u32) -> Result<(), TemplateDiagnostic> {
        let Some(positions) = self.positions else {
            return Ok(());
        };
        Err(positions.locate(
            TemplateDiagnostic {
                kind: TemplateDiagnosticKind::Syntax,
                code,
                message: "A persona prompt can't include, import or extend other templates.".into(),
                line: None,
                column: None,
            },
            offset as usize,
        ))
    }

    fn arguments(&mut self, args: &[CallArg<'_>], scope: &Scope<'_>) {
        for arg in args {
            let expr = match arg {
                CallArg::Pos(expr)
                | CallArg::PosSplat(expr)
                | CallArg::Kwarg(_, expr)
                | CallArg::KwargSplat(expr) => expr,
            };
            self.expression(expr, scope);
        }
    }

    fn expression(&mut self, expr: &Expr<'_>, scope: &Scope<'_>) {
        if self.path(expr, scope) {
            return;
        }
        match expr {
            Expr::Slice(node) => {
                self.expression(&node.expr, scope);
                for bound in [&node.start, &node.stop, &node.step].into_iter().flatten() {
                    self.expression(bound, scope);
                }
            }
            Expr::UnaryOp(node) => self.expression(&node.expr, scope),
            Expr::BinOp(node) => {
                self.expression(&node.left, scope);
                self.expression(&node.right, scope);
            }
            Expr::IfExpr(node) => {
                for term in [&node.test_expr, &node.true_expr]
                    .into_iter()
                    .chain(node.false_expr.iter())
                {
                    self.expression(term, scope);
                }
            }
            Expr::Filter(node) => {
                if let Some(operand) = &node.expr {
                    self.expression(operand, scope);
                }
                self.arguments(&node.args, scope);
            }
            Expr::Test(node) => {
                self.expression(&node.expr, scope);
                self.arguments(&node.args, scope);
            }
            Expr::GetAttr(node) => self.expression(&node.expr, scope),
            Expr::GetItem(node) => {
                self.expression(&node.expr, scope);
                self.expression(&node.subscript_expr, scope);
            }
            Expr::Call(node) => {
                self.expression(&node.expr, scope);
                self.arguments(&node.args, scope);
            }
            Expr::List(node) => node
                .items
                .iter()
                .for_each(|item| self.expression(item, scope)),
            Expr::Map(node) => node
                .keys
                .iter()
                .chain(&node.values)
                .for_each(|item| self.expression(item, scope)),
            Expr::Var(_) | Expr::Const(_) => {}
        }
    }

    fn path(&mut self, expr: &Expr<'_>, scope: &Scope<'_>) -> bool {
        let mut keys = Vec::new();
        let mut computed = Vec::new();
        let mut base = expr;
        let root = loop {
            match base {
                Expr::Var(var) => break var.id,
                Expr::GetAttr(attr) => {
                    keys.push(Some(attr.name));
                    base = &attr.expr;
                }
                Expr::GetItem(item) => {
                    let literal = match &item.subscript_expr {
                        Expr::Const(c) => c.value.as_str(),
                        _ => None,
                    };
                    keys.push(literal);
                    if literal.is_none() {
                        computed.push(&item.subscript_expr);
                    }
                    base = &item.expr;
                }
                _ => return false,
            }
        };
        for key in computed {
            self.expression(key, scope);
        }
        if scope.contains(root) {
            return true;
        }
        let path: Vec<_> = std::iter::once(root)
            .chain(keys.into_iter().rev().map_while(|key| key))
            .collect();
        let undeclared = if let ["options", id, ..] = path.as_slice() {
            self.referenced.insert((*id).into());
            (!self.options.contains(id)).then_some(*id)
        } else {
            None
        };
        if let Some(positions) = self.positions {
            let issue = if let Some(id) = undeclared {
                Some((
                    TemplateDiagnosticKind::UndeclaredOption,
                    "persona_undeclared_option",
                    format!("The prompt uses option `{id}`, which the persona doesn't declare."),
                ))
            } else if !vocabulary::known_head_path(&path) {
                Some((
                    TemplateDiagnosticKind::UnknownReference,
                    codes::UNKNOWN_REFERENCE,
                    format!(
                        "The prompt uses `{}`, which isn't a known context path.",
                        path.join(".")
                    ),
                ))
            } else {
                None
            };
            if let Some((kind, code, message)) = issue {
                self.issues.push(positions.locate(
                    TemplateDiagnostic {
                        kind,
                        code,
                        message,
                        line: None,
                        column: None,
                    },
                    base.span().start_offset as usize,
                ));
            }
        }
        true
    }
}

#[cfg(test)]
mod tests;
