use super::*;

#[test]
fn reports_every_occurrence_including_inactive_branches_and_scalar_columns() {
    let source = "{% if false %}\né {{ options['missing'] }} {{ options.missing }} {{ model.typo }}\n{% endif %}";
    let result = analyze_prompt(source, &BTreeSet::new());
    assert_eq!(result.referenced, Some(BTreeSet::from(["missing".into()])));
    assert_eq!(
        result
            .errors
            .iter()
            .map(|error| (error.kind, error.line, error.column))
            .collect::<Vec<_>>(),
        [
            (TemplateDiagnosticKind::UndeclaredOption, Some(2), Some(6)),
            (TemplateDiagnosticKind::UndeclaredOption, Some(2), Some(31)),
            (TemplateDiagnosticKind::UnknownReference, Some(2), Some(53)),
        ]
    );
}

#[test]
fn accepts_literal_catalog_keys_and_ignores_computed_option_keys() {
    let result = analyze_prompt(
        "{% set key = 'missing' %}{{ options[key] }} {{ options.length }} {{ mcp['linear.team'] }}",
        &BTreeSet::from(["length"]),
    );
    assert!(result.errors.is_empty(), "{:?}", result.errors);
    assert_eq!(result.referenced, Some(BTreeSet::from(["length".into()])));
    let shadowed = analyze_prompt(
        "{% for options in [] %}{{ options.local }}{% endfor %}",
        &BTreeSet::new(),
    );
    assert_eq!(shadowed.referenced, Some(BTreeSet::new()));
    assert!(shadowed.errors.is_empty());
}

#[test]
fn syntax_refusal_suppresses_reference_errors() {
    for (source, column) in [
        ("{{ options.nope }}\né {{ ) }}", Some(6)),
        ("{{ options.nope }}\n{% include 'other' %}", Some(12)),
        ("{{ options.nope }}\né —", Some(3)),
    ] {
        let result = analyze_prompt(source, &BTreeSet::new());
        assert_eq!(result.referenced, None);
        assert_eq!(result.errors.len(), 1);
        assert_eq!(result.errors[0].kind, TemplateDiagnosticKind::Syntax);
        assert_eq!(result.errors[0].line, Some(2));
        assert_eq!(result.errors[0].column, column);
    }
}

#[test]
fn preview_composed_limit_suppresses_reference_errors() {
    let prompt = "{{ options.missing }}";
    let mut bundle = TemplateBundle::new("combined");
    let over_limit = format!("{}{prompt}", "a".repeat(super::super::SOURCE_BYTES_LIMIT));
    bundle.add_source("combined", over_limit);
    let result = bundle.preview_text(prompt, &BTreeSet::new(), &serde_json::json!({}));
    assert_eq!(result.errors.len(), 1);
    assert_eq!(result.errors[0].kind, TemplateDiagnosticKind::Limit);
    assert_eq!(result.errors[0].code, codes::TEMPLATE_LIMIT);
    assert!(result.errors[0].line.is_none() && result.errors[0].column.is_none());
    assert!(
        result.instructions.is_none()
            && result.referenced.is_none()
            && result.unreferenced.is_none()
    );
}
