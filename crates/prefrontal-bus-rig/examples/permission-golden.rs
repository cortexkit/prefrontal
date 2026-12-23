fn main() {
    print!(
        "{}",
        cortexkit_bus_naming::generate_permission_golden(
            cortexkit_bus_naming::PINNED_GOLDEN_FIXTURE
        )
        .unwrap()
        .render()
    );
}
