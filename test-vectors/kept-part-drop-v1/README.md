# Deleting a kept part of a chat (`kept-part-drop/v1`)

Requests to `chat.kept_part_drop` and their replies, recorded from Agent Coordination's management handler against a stand-in chat runner. The route object describes the test caller; it is not part of the request body. Each reply is the body of the indicated response or error frame. The example identities are invented.

The samples hold a deletion in the chat's current session, its repeat, a deletion in a session that the chat has left, a refusal of the runner that is passed on unchanged, a runner that doesn't answer, and two malformed requests.

To record them again from the worktree root:

```sh
PREFRONTAL_RECORD_CHAT_COMMANDS=1 cargo nextest run --locked -p prefrontal-core-module \
  --features fault-seams,test-support --bins -E 'test(/chat_commands_v1_real_handlers_and_recorded_exchanges/)'
```
