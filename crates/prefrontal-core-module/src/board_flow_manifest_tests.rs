use super::{flow_operations_declaration, manager_manifest_operations, ManagerRuntime};
use subc_protocol::manifest::ManagementOperationKind;

#[test]
fn flow_board_operations_have_exact_kinds_and_manager_handles() {
    let operations = manager_manifest_operations();
    for (name, kind) in [
        ("sink.board", ManagementOperationKind::Mutate),
        ("board.read", ManagementOperationKind::Query),
        ("board.waits_on_me", ManagementOperationKind::Query),
        ("board.reports_check_in", ManagementOperationKind::Query),
        ("work.unsettled", ManagementOperationKind::Query),
    ] {
        let rows = operations
            .iter()
            .filter(|op| op.name == name)
            .collect::<Vec<_>>();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].kind, kind);
        assert!(ManagerRuntime::handles(name));
    }
    let flow_ops = flow_operations_declaration();
    for name in ["board.waits_on_me", "board.reports_check_in"] {
        assert!(flow_ops.iter().any(|op| op == name));
    }
    let check_in = operations
        .iter()
        .find(|op| op.name == "board.reports_check_in")
        .unwrap();
    assert_eq!(
        check_in.description.as_deref(),
        Some(
            "Reads the boards and open questions of the calling flow's own Fonso's direct reports."
        )
    );
}
