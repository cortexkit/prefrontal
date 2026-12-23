use prefrontal_core_module::persona::role::inventory;

#[test]
fn inventory_names_every_migrated_role() {
    let mut roles = inventory::rows()
        .iter()
        .map(|row| row.role_id)
        .collect::<Vec<_>>();
    roles.sort_unstable();
    let mut expected = vec![
        "athena.panel_member",
        "athena.synthesizer",
        "mason",
        "sidekick.explore",
        "sidekick.gather",
        "sidekick.map",
        "sidekick.reader",
        "sidekick.reviewer",
        "spec.aggregator",
        "spec.gather",
        "spec.member",
        "wake.author",
    ];
    expected.sort_unstable();
    assert_eq!(roles, expected);
    for row in inventory::rows() {
        inventory::validate_row(row).expect("migrated inventory row is executable");
    }
}
