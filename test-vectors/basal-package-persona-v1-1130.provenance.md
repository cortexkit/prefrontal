# Basal package persona vectors

`basal-package-persona-v1-1130/` is copied byte for byte from
`package-persona-v1-1130/`, which holds Basal's real
handler output for the core caller `reserved:prefrontal`. Its
`SHA256SUMS` has SHA-256
`cbcdfae63b15b4f9d06cf0234eb4685b3c4bdc736e98c1d1a24fd71fb2a85929`. This note sits outside the
directory so the copied files stay identical to Basal's.
`crates/prefrontal-ground/src/basal_core_client/persona_vector_tests.rs` checks that digest and every
file's bytes, then sends each exchange through `BasalCoreClient`.
