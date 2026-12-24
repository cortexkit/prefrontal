# Basal flow install status vectors

`basal-flow-install-status-v1/` is copied byte for byte from Basal's
`test-vectors/flow-install-status-v1/` at basal commit
725db82c, which holds Basal's real `flow.install_status` handler output for the
core caller `reserved:prefrontal`. Its `SHA256SUMS` has SHA-256
`0848b1cede2697b4a1603a98a1facafdda9dfd0b066cd35e0df829760da0cf6`. This note sits outside the
directory so the copied files stay identical to Basal's.
`crates/prefrontal-ground/src/basal_core_client/install_status_vector_tests.rs` checks that digest and every
file's bytes, then sends each reply through `BasalCoreClient::persona_template_install_status`.
The `pending.json` (`ca813879…`), `declined.json` (`5b43f07c…`) and `expired.json`
(`a5e14ce1…`) captures are new next to the existing held, bound, revoked and
unknown ones.
