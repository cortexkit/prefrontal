# Desktop app trust required

An unscoped local `Direct` bind with no daemon `operator_app` stamp does not
act as the person, even with the desktop's harness and session names. The
read, watch and write below return an Error frame with
`operator_carrier_required`; clients should match the code, not the message.

| File | Operation |
| --- | --- |
| `refused-read.json` | `board.state` |
| `refused-watch.json` | `work.graph_watch` |
| `refused-write.json` | `ask.persist_answer` |

`desktop_operator_vectors::desktop_trust_required_for_app_read_watch_and_write`
captures these frames through the real management route and checks their bytes
and `SHA256SUMS`. The same test exercises successful requests on the stamped
local desktop and on Callosum-attested phone and paired desktop routes.

From the worktree root, regenerate with:

```sh
DESKTOP_TRUST_REQUIRED_VECTOR_OUTPUT="$PWD/test-vectors/desktop-trust-required-v1" \
  cargo nextest run -p prefrontal-core-module --bins \
  -E 'test(desktop_trust_required_for_app_read_watch_and_write)'
```

For a remote run, use an untracked output directory and request the three JSON
files and `SHA256SUMS` back.
