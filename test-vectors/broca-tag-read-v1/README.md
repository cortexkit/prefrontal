# broca `tag_read` reader samples (llm-runner 0.8.49 §9.6.1)

Reply bodies broca sends for `session.read {tag, call_key}`, written by broca's own serializers
from a real session in the store test rig (a run on the compaction contract that renders part
numbers, then a tool call). Each body is the whole frame body as it goes on the wire.

| File | What |
|---|---|
| `answer-app-user.json` | `{"result": TagReadAnswer}` for a number on a message the person typed in the app, sent through `occipital` (a plan sender with `person: true`) with a send id and `client_message_id: "app-msg-1"` |
| `answer-user.json` | the same for a user message the session's owner (`prefrontal-core`) sent, which carries no app message id |
| `answer-assistant.json` | the same for a number on the model's own text |
| `refused-unknown-tag.json` | a number the session gave a part the call's request never showed |
| `refused-unknown-call.json` | a call key no call of this session has |
| `refused-scope-owner-mismatch.json` | a principal that isn't the session's owner |

Not sampled, because they are bodies every reader already decodes: a selector with any member
besides `tag` and `call_key` (or a malformed one) is `invalid_params` with `detail.field` naming
it, as every broca `invalid_params` carries; a session broca doesn't keep in its current
storage answers `not_served_on_new_storage`.

What broca serves:

- Owner only: the principal the daemon attests must be the session's recorded owner (its scope's
  owner, or the principal of its first run), on a route whose stamp is neither a flow's nor an
  agent run's. Anyone else gets `scope_owner_mismatch` before any lookup.
- `entry` is the message exactly as `session.read` serves it with display facts on (sender,
  marks and `client_message_id` when the message has them). `part` is the zero-based stored
  block index the number names.
- `host` is never set: broca writes no host parts.
- Numbers on messages imported from another runner refuse `unknown_tag`. A call removed by an
  undo refuses `unknown_call`.
- A call made before this build has no record of the numbers its request showed, so its
  numbers refuse `unknown_tag`. Only calls made after the deploy resolve.
