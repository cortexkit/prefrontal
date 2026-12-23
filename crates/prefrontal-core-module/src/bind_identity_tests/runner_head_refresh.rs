use super::*;

#[test]
fn runner_head_refresh_manifest_advertises_provider_refetch() {
    let op = manager_manifest_operations()
        .into_iter()
        .find(|op| op.name == prefrontal_core_module::runner_head_refresh::OP_REFRESH)
        .expect("runner_head.refresh manifest entry");
    assert_eq!(op.kind, ManagementOperationKind::Mutate);
    let description = op.description.expect("refetch instructions");
    for member in ["refetch", "immediately", "flush", "enroll_compaction"] {
        assert!(description.contains(member), "{member}: {description}");
    }
}
