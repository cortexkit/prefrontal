# Thalamus read-tool results in `session.read`

These `session.read` replies are from isolated Linux tests with a scripted
loopback model and a stand-in for the file-reading tool.

| Fixture | Host | Recording test |
| --- | --- | --- |
| `opencode2.json` | OpenCode 2.4.1 | `real_opencode2_read_tool_session_read` |
| `pi.json` | Pi 1.6.1 | `real_pi_read_tool_session_read` |
| `claude-code.json` | Claude Code 2.1.332 | `real_claude_code_read_tool_session_read` |

Each reply includes a successful read of lines 167–169 of `src/search.rs` and
an unsuccessful read of `missing.rs`. OpenCode stores each call and outcome in
one assistant part. Pi uses separate `toolResult` messages; Claude Code uses
`tool_result` blocks in user messages. Both pair results by call ID.

To record new replies, set `THALAMUS_READ_TOOL_SAMPLES` to a scratch directory
and run the ignored recording tests with `--features test-support` and their
pinned host binaries. From this directory, run `shasum -a 256 -c SHA256SUMS` to
verify the pinned files.
