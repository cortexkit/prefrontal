# Artifact reader v1.1 vectors

These fixtures capture `artifact.get` and `artifact.read` through core's route-aware management dispatcher. Each file contains the exact operation parameters and daemon-attested route context, plus the compact JSON reply bytes. The artifact is owned by a live chat agent in `chat-agent-project`; the paired phone route has no project binding, no registered agent session, and does not claim to be that chat agent.

The phone's app-level identity fields are included on every request exactly as shipped: `harness: "ck-app"`, matching `session` and `sessionId` values with the `ckios-` install prefix, and `callerDirectory` pointing at the app folder. Core accepts and ignores those ambient fields. It derives operator authority from the authenticated route: only `fed_operator` paired with a nonempty `fed-phone:` fingerprint can read across projects.

## Cases

- `get-agent-project-phone.json` and `read-agent-project-phone.json`: the unbound paired phone reads the chat agent's project artifact metadata and bytes.
- `get-agent-project-head-unbound.json` and `read-agent-project-head-unbound.json`: a head route with no stamped project binding is refused with `artifact_foreign_project`.
- `get-agent-project-sim-unbound.json` and `read-agent-project-sim-unbound.json`: a simulator route with no stamped project binding is refused with `artifact_foreign_project`; an operator bit and a `fed-sim:` harness do not qualify as a paired phone.
- `get-agent-project-sim-unregistered.json`: a simulator route with no operator authority and an unregistered session is refused with `artifact_identity_required`.

The file content and IDs are synthetic. The regeneration test pins the owning agent and artifact IDs and timestamps so replies remain byte-for-byte stable.

## Regeneration and verification

From the repository root:

```sh
UPDATE_ARTIFACT_READER_V1_1_VECTORS=1 cargo nextest run -p prefrontal-core-module --bins -E 'test(/artifact_reader_v1_1_vectors_match_unbound_operator_and_agent_routes/)'
cargo nextest run -p prefrontal-core-module --bins -E 'test(/artifact_reader_v1_1_vectors_match_unbound_operator_and_agent_routes/)'
(cd test-vectors/artifact-reader-v1.1 && sha256sum -c SHA256SUMS)
```

The normal test never writes files. `SHA256SUMS` pins the complete bytes of every JSON vector.
