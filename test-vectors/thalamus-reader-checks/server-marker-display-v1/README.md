# Stored server fallback reader samples

Each pair is one `session.read` message with `include_display_facts: true`
and the matching `session.history` display row, extracted from the focused
runner tests. The bodies are synthetic: OpenCode 2 uses its native
`reasoning.native.signature` and Pi its journal's `thinkingSignature`.
Neither sample is a capture of a live provider request or reply. The usage
signature deliberately has a non-JSON suffix; its reserved prefix is enough
to identify it as a host part, but it does not contribute to `model_fallback`.

| Profile | Read entry | Display row | Model ID form |
| --- | --- | --- | --- |
| `opencode-v2` | `opencode-v2-read.json` | `opencode-v2-display.json` | `anthropic/claude-fable-5-2` → `anthropic/claude-opus-4-8` |
| `pi` | `pi-read.json` | `pi-display.json` | `claude-fable-5-2` → `claude-opus-4-8` |

The host parts in both profiles are `"0"` (boundary) and `"3"` (usage).
Match each read `host_parts` item to the display part by its `part` key.
The marked parts are host bookkeeping, not the model's words. The ordinary
thinking at `"1"` and reply text at `"2"` are not marked. The row and read
agree on `model_fallback`; neither includes `by`, `category`, or `cause`.

To regenerate on the Linux build server:

```sh
THALAMUS_SERVER_MARKER_SAMPLE_DIR="$PWD/target/server-marker-display-v1" \
  cargo test --locked -p thalamus-harness-module --features test-support \
  --lib server_fallback_markers
```

Verify the delivered files with `sha256sum -c SHA256SUMS` from this directory.
The OpenCode 2 stand-in allocates a fresh synthetic run ID on each test run;
these checksums pin the delivered capture, not the next one.
