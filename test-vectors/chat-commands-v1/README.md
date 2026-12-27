# Chat command exchanges (`user-commands/v1`)

These are requests and replies from Agent Coordination's management handlers. The route object describes the test caller; it is not part of the request body. Each reply is the body of the indicated response or error frame. The example identities are invented.

`exchanges.json` covers discovery, local previews, calls to a stand-in chat runner, Do not disturb choices, and refused requests. Previews and matching run requests replace the opaque version with `example-preview-version` so the samples do not depend on clock time or time zone. The tests send and compare the actual version before making that replacement; a preview version from this file is not a usable confirmation.

To record the samples again from the worktree root:

```sh
PREFRONTAL_RECORD_CHAT_COMMANDS=1 cargo nextest run --locked -p prefrontal-core-module \
  --features fault-seams,test-support --bins -E 'test(/chat_commands_v1_real_handlers_and_recorded_exchanges/)'
```
