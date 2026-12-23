use super::*;

#[test]
fn project_working_root_prefers_residence_then_runner_binding() {
    assert_eq!(
        project_working_root(
            Some(r#"{"project_root":"/residence"}"#),
            Some("/binding".into())
        ),
        Some("/residence".into())
    );
    for address in [
        None,
        Some("invalid"),
        Some(r#"{"project_root":""}"#),
        Some(r#"{"project_root":7}"#),
    ] {
        assert_eq!(
            project_working_root(address, Some("/binding".into())),
            Some("/binding".into())
        );
    }
    assert_eq!(project_working_root(None, None), None);
}
