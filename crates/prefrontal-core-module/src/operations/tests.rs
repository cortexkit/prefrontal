use super::*;

#[test]
fn operation_names_are_unique_and_round_trip() {
    assert_eq!(Op::by_name().len(), Op::ALL.len());
    for &op in Op::ALL {
        assert_eq!(Op::from_name(op.row().name), Some(op));
    }
}

#[test]
fn operations_are_closed_by_default() {
    for row in [query("query"), mutate("mutate")] {
        assert!(row.through == Through::All);
        assert!(row.terminal.requires_app());
        assert!(row.plain.is_none());
        assert!(!row.flow.admits(false));
        assert!(!row.flow.admits(true));
        assert!(row.paired.declaration().is_none());
        assert!(!row.peer_share);
    }
}

#[test]
fn operation_flow_policy_agrees_with_base() {
    use prefrontal_base::flow_scope_gate::{Access, OPERATIONS};
    let mut scoped: Vec<_> = rows()
        .filter_map(|row| {
            let (position, access) = match row.flow {
                Flow::No => return None,
                Flow::Direct(position) => (position, Access::Direct),
                Flow::BasalSink(position) => (position, Access::BasalSink),
            };
            Some((position, (row.name, access)))
        })
        .collect();
    scoped.sort_unstable_by_key(|(position, _)| *position);
    assert_eq!(
        scoped.into_iter().map(|(_, row)| row).collect::<Vec<_>>(),
        OPERATIONS
    );
}
