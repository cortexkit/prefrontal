use super::spending_scope_refusal;

#[test]
fn a_missing_project_identity_names_the_registry_not_routing() {
    let registry = spending_scope_refusal("routing project identity is unavailable");
    assert!(
        registry.contains("couldn't reach the project registry"),
        "{registry}"
    );
    assert!(
        registry.contains(r#""reason":"project_identity_unavailable""#),
        "{registry}"
    );
    let other = spending_scope_refusal("routing operation scopes are unavailable");
    assert!(!other.contains("project registry"), "{other}");
    assert!(
        other.contains(r#""reason":"spending_scope_unavailable""#),
        "{other}"
    );
}
