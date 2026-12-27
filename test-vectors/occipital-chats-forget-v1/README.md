# chats-forget-v1

`chats.forget`: Agent Coordination deletes a chat, such as a quick session, and
Chat Views deletes everything it keeps for it: tool cards with their output,
notices, and what it knows of the messages sent there. Only Agent Coordination
(`reserved:prefrontal`, on a route of its own to the management surface) may call
it.

```json
{"method": "chats.forget", "params": {"chats": [{"runner": "broca", "harness": "broca", "session": "…"}]}}
```

One call takes 1 to 50 chats. **Call it before the runner deletes the messages:**
only they say which tool calls are the chat's own.

| Files | What they show |
|---|---|
| 01 | The chat's messages are still being read: `provider_unavailable`. Ask again after a few seconds; the reading goes on meanwhile. One call answers within about 20 seconds. |
| 02 | Everything is deleted. |
| 03 | Asked again: there was nothing left. |
| 04 | A list that isn't allowed: `invalid_params`, final. |

A chat that can't be read holds the caller up at most five times. Then what is
known to be its own is deleted, and the answer is as in 02.

A message that still waited for its runner isn't sent any more. `SHA256SUMS` covers
every file but this README.
