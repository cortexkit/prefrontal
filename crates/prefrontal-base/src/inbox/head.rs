//! Shared identity helpers for historical head effect rows.

pub use prefrontal_core_store::inbox::same_opencode_server;

#[cfg(test)]
mod server_match_tests {
    use super::same_opencode_server;

    #[test]
    fn a_bind_address_residence_matches_the_loopback_provider_on_the_same_port() {
        // Live residences record `0.0.0.0` while providers report `127.0.0.1`
        // or `localhost`; both must reach the same server.
        assert!(same_opencode_server(
            "http://0.0.0.0:9999/",
            "http://127.0.0.1:9999/"
        ));
        assert!(same_opencode_server(
            "http://0.0.0.0:9999/",
            "http://localhost:9999/"
        ));
        assert!(same_opencode_server(
            "http://[::1]:9999/",
            "http://127.0.0.1:9999"
        ));
        assert!(same_opencode_server(
            "http://127.0.0.1:9999/",
            "http://127.0.0.1:9999/"
        ));
    }

    #[test]
    fn a_different_port_scheme_or_host_is_another_server() {
        assert!(!same_opencode_server(
            "http://0.0.0.0:9999/",
            "http://localhost:4096/"
        ));
        assert!(!same_opencode_server(
            "http://0.0.0.0:9999/",
            "https://127.0.0.1:9999/"
        ));
        assert!(!same_opencode_server(
            "http://192.0.2.5:9999/",
            "http://127.0.0.1:9999/"
        ));
    }
}
