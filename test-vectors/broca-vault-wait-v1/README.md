These are the `run-vault-1` cases from `cortexkit/commons` commit
`8b43f85aaa3b917aa34dbc66e61934dcacfdc97f` (runner contract 0.10.56), under
`crates/cortexkit-role-llm-runner/test-vectors/llm-runner-v1/`. Each case is
copied verbatim into an array under its original key; unrelated cases are
omitted. `SHA256SUMS` pins the resulting files.

`send.json` and `send-status.json` show the accepted send waiting for the vault
and its final `not_delivered` state. `run-result.json` shows the error for that
same never-started run.
