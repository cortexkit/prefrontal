#[test]
fn facts_manager_manifest_is_query_only() {
    let operations = super::manager_manifest_operations();
    let facts: Vec<_> = operations
        .iter()
        .filter(|op| op.name == "agent.facts")
        .collect();
    assert_eq!(facts.len(), 1);
    assert_eq!(
        facts[0].kind,
        subc_protocol::manifest::ManagementOperationKind::Query
    );
}

#[test]
fn head_reader_board_is_advertised_once_as_a_manager_query() {
    let rows = super::manager_manifest_operations()
        .into_iter()
        .filter(|op| op.name == prefrontal_core_module::head_reader::BOARD)
        .collect::<Vec<_>>();
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0].kind,
        subc_protocol::manifest::ManagementOperationKind::Query
    );
    assert!(super::ManagerRuntime::handles(
        prefrontal_core_module::head_reader::BOARD
    ));
}

#[test]
fn persona_flows_are_advertised_once_and_dispatched_by_manager() {
    use super::{manager_manifest_operations, ManagementOperationKind, ManagerRuntime};
    use prefrontal_core_module::persona_flows_ops::{OP_LIST, OP_OVERRIDE};
    for (name, kind) in [
        (OP_LIST, ManagementOperationKind::Query),
        (OP_OVERRIDE, ManagementOperationKind::Mutate),
    ] {
        let rows = manager_manifest_operations()
            .into_iter()
            .filter(|op| op.name == name)
            .collect::<Vec<_>>();
        assert_eq!(rows.len(), 1, "{name}");
        assert_eq!(rows[0].kind, kind);
        assert!(ManagerRuntime::handles(name));
    }
}
