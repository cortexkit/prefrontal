# Agent-message push v1

These vectors are captured from the `say` handler, the real notice gate and the real sealed push sender. The roster, vault and Callosum transport are test doubles. The keys and target are test fixtures. Authenticated sealing is randomized; the test opens each saved seal, compares the plaintext and checks every stable submission field.

| Sample | What it records |
| --- | --- |
| `attention_with_key` | The first attention banner, with a collapse ID scoped to the agent and condition key. |
| `attention_without_key` | The first attention banner for an unkeyed message. |
| `urgent` | An urgent banner with `time-sensitive` interruption level. |
| `key_update_escalation` | Updating the same condition from attention to urgent. |
| `key_update_coalesced` | Two sends inside the quiet window submit only the last update. |
| `key_retraction` | `kind: retraction`, with `agentMessageId` set to the original collapse ID and `agentId` beside it. |
| `attention_summary` | `say` attention notices count toward the existing hourly `notice_summary`, with its usual notice IDs and sender names. |
| `desktop` | Prefrontal chooses `deliver: desktop` and never submits to the phone. No sealed payload is expected. |

The Callosum submission uses `kind: notice` for agent-message banners; the sealed plaintext retains `kind: agent_message`. An `agent_message` carries `agentId`, `machineId`, `sender`, `callKey`, `sessionId` (native runner session), `runner`, `harness`, `excerpt`, `level` and `eventAtMs`. It carries `key` only when supplied. `callKey` identifies the message in the chat, and is not itself the collapse ID. For keyed messages, the collapse ID is `m:k:` followed by the first 32 hex digits of SHA-256 over the agent ID's byte length (an unsigned 64-bit big-endian integer), the agent ID, and the condition key. An unkeyed message uses `m:` followed by the first 32 hex digits of SHA-256 over the runner module, a newline and the call key. `eventAtMs` increases even if updates or retraction have the same proposed millisecond.

Regenerate from the worktree root:

```sh
UPDATE_AGENT_MESSAGE_PUSH_SAMPLES=1 cargo nextest run --locked -p prefrontal-core-module --lib -E 'test(/say_tool_real_handler_push_samples$/)'
```

For a remote regeneration, set `UPDATE_AGENT_MESSAGE_PUSH_SAMPLES` to an absolute path in a new untracked directory. Return that file to the worktree and copy it to `test-vectors/agent-message-push-v1/agent-message-push-samples.json`. Recompute and verify `SHA256SUMS` from this directory:

```sh
shasum -a 256 agent-message-push-samples.json README.md > SHA256SUMS
shasum -a 256 -c SHA256SUMS
```
