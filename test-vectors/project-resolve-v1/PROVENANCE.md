# Provenance

These vectors use the published project-resolve-v1 wire format. `SHA256SUMS`
pins the JSON file bytes.

`resolve-project-id.json` is retained and hash-pinned for completeness, but core does not send that operation and has no decoder for its replies. Its cases are therefore untested by the core decoder suite; add decoder assertions if core starts calling `resolve_project_id`.

`resolve-root-records.json` and its `SHA256SUMS` line are copied byte for byte
from the [CortexKit commons repository at 4ca8e12d](https://github.com/cortexkit/commons/commit/4ca8e12d477aed48424345a0ed2b5c100f8dd50e),
`crates/cortexkit-project-identity/test-vectors/project-resolve-v1/`, as released
in `cortexkit-project-identity` 0.1.1. Its five real-handler replies cover
unbound remotes, unreadable remotes, a bound approved checkout, replacement, and
a retired attached worktree resolved by containment. Core replays every reply
through `LazyProjectsConsumer::resolve_admission` and checks its policy facts.
