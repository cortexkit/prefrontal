use super::{agent_registry_ops, manifest_operations, ManagementOperationKind};

#[test]
fn registry_manifest_uses_exact_operation_kinds() {
    let actual = manifest_operations()
        .into_iter()
        .filter(|operation| operation.name.starts_with("agent."))
        .map(|operation| (operation.name, operation.kind))
        .collect::<Vec<_>>();
    let expected = ["agent.hire", "agent.set_purpose", "agent.set_supervisor"]
        .map(|name| (name.to_owned(), ManagementOperationKind::Mutate))
        .into_iter()
        .chain(
            agent_registry_ops::operations()
                .into_iter()
                .map(|operation| (operation.name, operation.kind)),
        )
        .collect::<Vec<_>>();
    assert_eq!(actual, expected);
}
