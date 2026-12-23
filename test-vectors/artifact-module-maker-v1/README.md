# Artifacts made by a module for a head

Open the `prefrontal` management surface under the same head scope as the incoming tool call. The daemon stamps the route with its carrier (here, `reserved:colliculus`) and the scope. Prefrontal takes ownership from that scope's live head agent and the maker from the stamped carrier. Do not send an agent ID, project ID, module ID or `madeBy` in the request. Head and worker scopes both list Colliculus as a carrier to Striatum and Prefrontal, but only head scopes can authorize these artifact writes.

- `create-inline.json`: `artifact.create` takes `kind: "file"`, `title`, `mime`, and `bytes_b64` (standard Base64). This small PNG is sealed on creation. Read `result.artifact_id` to get its ID.
- `create-stream.json`, `append.json`, `seal.json`: when the Base64 request would exceed the inline wire limit, omit `bytes_b64` from create and send a `size` in bytes. Use the `artifact_id` and `chunk_bytes` from the reply. Each `artifact.append` takes `artifact_id`, a zero-based byte `offset` aligned to `chunk_bytes`, and `bytes_b64`. Only the last chunk can be shorter than `chunk_bytes`. The reply acknowledges `landed_offset` and `landed_count`. After all bytes have landed, call `artifact.seal` with `artifact_id`. The samples stream a slightly larger synthetic PNG in one short final chunk so the recorded requests stay readable.
- `get-inline.json`, `get-stream.json`, `list.json`: the user's iOS app, paired to the computer through Callosum, uses its existing read access. `artifact.get` takes `artifact_id`. Both get and `artifact.list_for_user` expose the optional `madeBy` member, omitted when a record has no maker module. Publishing does not grant the maker any new reads.
- `refused-unscoped.json`, `refused-worker-scope.json`: a module without a live head scope receives `artifact_head_scope_required`, even if its route's session label matches a head's session.
- `refused-non-head-agent.json`: a head-kind stamp whose agent is not a live head receives `artifact_scope_agent_not_head`.

These are requests and replies through the real management handler. The test substitutes generated agent and artifact IDs and creation timestamps after checking the replies. `SHA256SUMS` pins the JSON files.

Agent moves carry the artifact and its bytes, but not `madeBy`. The current move format keeps the same artifact columns so a receiver on an older build can still import the row.

Re-record with `UPDATE_ARTIFACT_MODULE_MAKER_VECTORS=1 cargo nextest run --locked -p prefrontal-core-module --bins -E 'test(=page_bundle_wire_tests::artifact_module_maker::artifact_module_maker_vectors_match_real_serving_handler)'`. Set the update variable to a writable output directory instead of `1` when regenerating from a read-only checkout. Run the same command without the variable to verify the samples and checksums.
