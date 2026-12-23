# Delivered plan-tool errors: reader and model samples

Captured from committed tree `f8409a9b407574c4a27af6acb742a816ef1ba1e2` on Linux, with real hosts.

Each JSON sample contains one selected model-facing tool result, the `session.read` page with display facts, `session.history` display rows, `run.tool_calls` for the selected run, and its typed `tool_finished` subscription frame. `false` denotes the success control and `true` the delivered tool error. `chat` is OpenAI Chat Completions; `messages` is Anthropic Messages. The real hosts talk to loopback stand-ins and do not use model credentials or installed stores. The Chat case uses a legacy MCP error member; the Messages case uses a negotiated `tool-result/v1` `isError` bit.

## Model-facing bytes

The before control renders the same payload without the error bit. These are UTF-8 bytes of the *decoded* wire `content` string, not including its outer JSON string quotes or the request's other fields. There is no final line feed in either string. The 59-byte plain text is:

```text
Approval needed 🪄
Call again with {"resume_id":"probe"}.
```

On OpenCode after rejection, the host serializes its native error value into this 118-byte text (literal `\n` and `\"` in the string):

```text
{"error":{"type":"unknown","message":"Approval needed 🪄\nCall again with {\"resume_id\":\"probe\"}."},"content":[]}
```

| Host and wire protocol | Content bytes before → after | Error marker before → after |
|---|---:|---|
| OpenCode 2.5.1 / Anthropic Messages | 59 → 118 | `is_error` absent → `true` |
| OpenCode 2.5.1 / OpenAI Chat Completions | 59 → 118 | No boolean field on either request; the after text contains OpenCode's native error envelope. |
| Pi 1.10.0 / Anthropic Messages | 59 → 59 | `is_error: false` → `is_error: true` |
| Pi 1.10.0 / OpenAI Chat Completions | 59 → 59 | No boolean on either request: Pi's Chat adapter serializes tool text without reading `isError`. Pi still stores and reports the failure. |

Pi retains text, attachments, and structured content at its native tool boundary. Its Anthropic serializer moves error images outside the `tool_result` block because Anthropic requires text-only error results (`@earendil-works/pi-ai` 1.10.0, `dist/api/anthropic-messages.js:1308–1329`). OpenCode's plugin rejection accepts an error message, not file parts. Claude Code and Antigravity share the MCP projection that retains an explicit `isError: true` (`crates/thalamus-harness-module/src/claude_code/mcp/reply.rs:49–61`, `crates/thalamus-harness-module/src/antigravity/tools.rs:2,226`, `crates/thalamus-harness-runner/src/runner/store/entry_codec/anthropic_formats.rs:143–149`). That shared projection does not itself translate a legacy `error` member without `isError`.

The error tests reuse each session for the successful control and the failed call. The stitched request still has the previous tool result with the same serialized content, identity, and error state; the comparison ignores only Anthropic's ordinary `cache_control` breakpoint moving to the newest result. No adapter changes a past entry or rebuilds a cache.

## OpenCode's output ceiling

`Config.ToolOutput` in the checksummed OpenCode 2.5.0 and 2.5.1 Linux executables takes optional positive safe integers for `max_lines` and `max_bytes`; both are passed into the native `ToolOutput` service without a second clamp on plugin results. The embedded schema definitions are at `0xa5aa38f` and `0xa61d859`, respectively, and the config-to-service application is at `0xaf676f9` and `0xb00b5dd`. The schema's integer predicate is `Number.isSafeInteger`, so the maximum is 9,007,199,254,740,991. Thalamus sets that line limit and the 131,072-byte ceiling for the two managed releases. The byte ceiling leaves room for OpenCode's separators without changing what text the lane counts.

In both OpenCode releases and Pi 1.10.0, the OpenAI Chat stand-in received 40,960 bytes, 56,320 bytes over 1,337 lines, 3,000 short lines, and the 65,490-byte text (65,529 bytes with its legacy envelope) intact. A 160 KiB text result received `tool_result_too_large` from Thalamus, not an OpenCode preview. The OpenCode test also passed two negotiated text blocks of 32,768 bytes each; the model received 65,537 bytes including the host's line break.
