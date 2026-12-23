# OpenCode external-media import

These are unmodified wire captures from Thalamus against an isolated
OpenCode 2.6.2-compatible runner with synthetic rows. The supplied `SHA256SUMS`
has SHA-256 `c9acc5313de3389816b6828f5a5678fe642f2a91ef7d5febc067b800a9d02f8f`.
Run `sha256sum -c SHA256SUMS` from this directory to verify the six bodies.

| Pair | What the capture shows |
| --- | --- |
| `media-list` | `import.list_sources` returns a chat with `supported: false` and the first offending message in `unsupported.entry`. |
| `media-prepare` | `import.prepare` refuses the source before returning a preparation. |
| `media-install` | Direct `import.install`, without a `prepare_id`, refuses the same source. |

Both refusals carry `unsupported` with detail code `opencode_media_blob`. The
Prefrontal wire tests exercise both reply envelope and module error decoding.
The [desktop status recordings](../../import-run-app-v1/) feed these refusals
into a Prefrontal import and record the real app handler's status reply. The
Install recording simulates a refusal after a successful Prepare; the captured
direct Install request did not name a preparation.
