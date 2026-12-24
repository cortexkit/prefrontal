mod tests {
    /// These modules store or compare SHA-256 hex digests. Formatting the hex locally again
    /// would let one of them drift from the others, so they must call this module instead.
    #[test]
    fn digest_sites_use_the_shared_formatter() {
        for (name, source) in [
            (
                "residence.rs",
                include_str!("../../prefrontal-ground/src/residence.rs"),
            ),
            (
                "gather_evidence/runtime.rs",
                include_str!("gather_evidence/runtime.rs"),
            ),
            (
                "render/persona/mod.rs",
                include_str!("../../prefrontal-ground/src/render/persona/mod.rs"),
            ),
        ] {
            assert!(
                !source.contains("02x") && !source.contains("{:x}"),
                "{name} formats digest hex itself; use crate::digest_hex instead"
            );
        }
    }
}
