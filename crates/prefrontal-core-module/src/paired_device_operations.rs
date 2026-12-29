#[cfg(test)]
mod tests {
    use prefrontal_core::rfc8785::canonical_digest;
    use serde_json::{json, Value};
    use subc_protocol::manifest::validate_hello_provider_declarations;

    fn printed() -> Value {
        serde_json::from_str(&crate::printed_manifest_json(crate::DEFAULT_MODULE_ID).unwrap())
            .unwrap()
    }

    #[test]
    fn printed_manifest_pins_the_callosum_declarations() {
        let hello = printed();
        validate_hello_provider_declarations(&hello).unwrap();
        let manifest = &hello["manifest"];
        let fragment = json!({
            "hosts_third_party_code": manifest["hosts_third_party_code"],
            "provider_declarations": manifest["provider_declarations"],
        });

        // Pin the declaration the module actually sends to Callosum, not just
        // the operation table used to build it.
        assert_eq!(
            canonical_digest(&fragment).unwrap(),
            "be74b08d7a6184d262c120ed507e59285fbba4d565451a22cc637bffc0605066",
            "Callosum declaration fragment differs from the published JSON"
        );
    }
}

#[cfg(test)]
#[path = "fed_app_reads_vectors_tests.rs"]
mod fed_app_reads_vectors_tests;

#[cfg(test)]
#[path = "paired_app_agent_edits_vectors_tests.rs"]
mod paired_app_agent_edits_vectors_tests;
