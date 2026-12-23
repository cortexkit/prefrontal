pub(super) const INVALID_ROLE_SOURCE: &str = "---\nunknown_field: true\n---\nINVALID";

pub(super) fn gather_source(body: &str, model_family: &str, harness: &str) -> String {
    format!(
        r#"---
name: spec.gather
version: 1
display_name: Test Evidence Gatherer
lifecycle: both
routing:
  iq: 30
  eq: 0
tools: []
identity:
  source: registry
activation:
  target: role
  contexts:
    - model_family: {model_family}
      harness: {harness}
release: 1.0.0
---
{body}
{{{{ contract }}}}
"#
    )
}
