# Worker describe wire samples

These are replies from Prefrontal's real management handler for `worker.describe`.
Only `reserved:cingulate` may read the title and owner of a Prefrontal-issued scope.
The sampled kinds are `mason`, `sidekick`, `consult_seat`, `campaign_seat`, and `head`.
A consult's follow-up reader is a `consult_seat`; a module-started sidekick has a
`module_id` but no head fields. The sidekick under a Mason scope names the Mason's head.

A removed scope within retention returns `ended: true`; an expired or never-issued
ref returns `scope_unknown`. The refused sample uses a known Mason ref but binds as
`reserved:broca`. The generator verifies each real ref before replacing it with a
stable sample value in the request and, where present, the reply.

Regenerate from `crates/prefrontal-core-module/src/worker_describe_tests.rs` with:

```sh
UPDATE_WORKER_DESCRIBE_VECTORS=1 cargo nextest run --locked -p prefrontal-core-module --bin ck-prefrontal -E 'test(=worker_describe_tests::worker_describe_vectors_match_real_serving_handler)'
```

Omit `UPDATE_WORKER_DESCRIBE_VECTORS=1` to verify the checked-in samples and their
`SHA256SUMS` instead of rewriting them.
