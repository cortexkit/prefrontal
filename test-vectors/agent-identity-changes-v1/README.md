# Served agent identity changes v1

`agent-changes.json` and `SHA256SUMS` are copied byte-for-byte from Entorhinal,
the agent identity registry (`test-vectors/agent-identity-changes-v1/` in the
[`cortexkit/entorhinal`](https://github.com/cortexkit/entorhinal) repository). The
SHA-256 is
`5749b3344999ef3c322ce643137f922d6ad040e71727a9eba6c062fbe7c4b33e`.

The file uses the reads-v1 served-response format: an array of
`{op, request, principal, reply}` records. Its
single `agent.changes` reply (`wait: false`, cursor 7) was captured from
Entorhinal's real `ProjectsHandler`, through admitted routes and the serving
request path. The reply includes the `result` envelope without reserialization.
The fixture sends the read as a test principal with `kind: reserved` and
`moduleId: phone`, exercising admission for a non-executive module. This test
identity has no access to a deployed router.

Entorhinal's `served_vectors::served_changes_match_published_file` test generates
and byte-compares this vector. It imports fixed agent IDs, corrects two heads'
stored workspaces using the real repair handler, and moves a project-scoped
worker (role `hiree`) by changing its project's placement. All three emitted
`agent.set_namespace` after-images
have `workspace_id: null`: a head's claim moves from `served-project` to
`served-workspace`, another head clears only its stored workspace with no claim
changes, and the hiree's claim moves from `served-workspace` to `destination`.

Core's `page_applies_served_set_namespace_vector_and_preserves_claim_history`
test deserializes these exact bytes and applies the reply through
`AlfonsoCoreStore::apply_agent_identity_page`. The upstream fixture uses nonempty
tags, matching production identity writes. Core's test seeds the pre-change
identity snapshot at cursor 7, reads the applied rows through `get_agent_row`
and `read_agent_identity_model`, and checks the resulting rows and claim history
(released claims have a release timestamp; active claims have none), the
unchanged pure-clear claim, and checkpoint.

To verify the copied file from this directory:

```sh
shasum -a 256 -c SHA256SUMS
```

Do not regenerate this vector in Core. Update it from a pinned Entorhinal commit
and verify its upstream checksum when the served contract changes.
