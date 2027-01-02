# Entorhinal session registration revisions

These are served request and reply recordings from Entorhinal 0.1.190
(`agent-sessions-v1.24`), for `agent-session-registration-revision/v1`.

`registration-revision.json` records delegated registration, listing with
revisions, and refusals with and without a current row.

`registration-revision-heads.json` records two chats registered as the same
agent's head with different `ref_kind` and `ref` values. A stale write returns
the newer row, and a write using that row's revision succeeds.

Verify the recordings with `shasum -a 256 -c SHA256SUMS` from this directory.
