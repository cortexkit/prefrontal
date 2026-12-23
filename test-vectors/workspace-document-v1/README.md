# Workspace document wire samples

These four samples are replies from the real core management handler for
`persona.workspace_document`, called by `reserved:magic-context`. The generator
creates workspace files under the shared test scratch root and supplies their
roots through an Entorhinal enumeration. Only the returned `root` field is
normalized to `/workspace/<state>` so the samples do not depend on the machine.
The served digest covers the complete input file, including its front matter.

The generator and assertions live in
`crates/prefrontal-core-module/src/workspace_document_vectors_tests.rs`. Regenerate with:

```sh
UPDATE_WORKSPACE_DOCUMENT_VECTORS=1 cargo nextest run --locked -p prefrontal-core-module --bin ck-prefrontal -E 'test(=workspace_document_vectors::workspace_document_vectors_match_real_serving_handler)'
```

Omit `UPDATE_WORKSPACE_DOCUMENT_VECTORS=1` to verify the checked-in samples and
their `SHA256SUMS` instead of rewriting them.
