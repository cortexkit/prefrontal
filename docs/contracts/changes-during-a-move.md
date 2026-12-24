# What a change answers while an agent moves to another computer

**Producer/consumer contract:** An app sends a change to one computer. When the agent it concerns is moving, or has moved away, that computer answers as described here. The app decides what the person sees.

A move has two moments that matter to an app:

- **During the move,** from the freeze until the other computer has the agent, usually well under a minute. The agent's data can be read on the old computer, but not changed. A move that is given up ends the freeze, and the same call works again.
- **After the move,** the agent, its questions and its reviews are on the other computer. The old one no longer knows them.

Every refusal here means that nothing was saved. Refusals are error frames with a `code`, except where the table says that they are a reply.

## Codes

| Code | What it means | What an app can do |
| --- | --- | --- |
| `agent_move_frozen` | The agent is moving | Send the same call again after a few seconds |
| `agent_moving` | The same, for the calls that name the agent itself | Send the same call again after a few seconds |
| `agent_move_released` | The agent has left this computer | Look up where it is, and send the call there |
| `agent_held_elsewhere` | The same; `holder` names the computer | Send the call there |
| `not_found`, `ask_not_found`, `review_not_found` | This computer has no such record | See below |

**"Moved away" and "deleted" look the same for a question or a review.** The old computer removes the record and keeps no list of what went along. When one of the `not_found` codes comes back for something the app has just shown, look up which computer has the agent and read the record there before telling the person that it's gone.

## Questions

| Call | During the move | After it, on the old computer | Goes along |
| --- | --- | --- | --- |
| `ask.persist_answer` | `agent_move_frozen` | A reply with `ok: false` and `code: "not_found"` | Yes |
| `ask.resolve_user_ask`, `ask.resolve_user_ask_checked` | `agent_move_frozen` | A reply with `ok: false` and `code: "not_found"` | Yes |
| `ask.request_clarification` | `agent_move_frozen` | `ask_not_found` | Yes |
| `ask.keep_for_later` | `agent_move_frozen` | `ask_not_found` | Yes, the mark too |

A question from a worker, and an approval that a worker waits for, stay on the old computer. The person can still answer them there, and the answer reaches the agent on its new computer.

A question keeps its id, its revision and, for a form, its round. All questions of the agent go along, the answered ones too. An answer that was saved just before the freeze is therefore known on the other computer: sending it again there is reported as already answered, and nothing is recorded twice.

## Rooms and notices

| Call | During the move | After it, on the old computer | Goes along |
| --- | --- | --- | --- |
| `rooms.post` | Works | Works | The post is in the room. In a shared room the agent is told of it after the move |
| `notice.read`, `notice.dismiss` | Works | Works | No. A notice belongs to the computer that raised it |
| `notice.mute`, `notice.unmute` | Works | Works | A mute from before the move, for the agent and for its own automations. A later one stays on the computer it was sent to |

A room that isn't shared exists on one computer only. The agent doesn't see posts there while it lives on another one.

## Do not disturb

| Call | During the move | After it, on the old computer | Goes along |
| --- | --- | --- | --- |
| `dnd.set` for one agent | `agent_move_frozen` | `agent_move_released` | Yes |
| `dnd.clear` for one agent | `agent_move_frozen`, or a reply with `cleared: false` when it wasn't asleep | `agent_move_released` | Yes |
| `dnd.set`, `dnd.clear` for all | Works, without the moving agent | Works | No. It belongs to the computer |

## Reviews

| Call | During the move | After it, on the old computer | Goes along |
| --- | --- | --- | --- |
| `review.create` | `agent_move_frozen` | `agent_move_released` | |
| `review.round`, `review.respond`, `review.set_state` | `agent_move_frozen` | `review_not_found`, or `agent_move_released` when the review changed just before the agent left | Yes |

## The agent itself

| Call | During the move | After it, on the old computer | Goes along |
| --- | --- | --- | --- |
| `agent.configure` | `agent_moving` | `agent_held_elsewhere` with `holder`; `agent_moving` until this computer knows the new one | Yes |
| `agent.switch_harness` | `agent_moving` | `harness_unsupported` | |
| `runner_head.set_model` | `agent_move_frozen` | `agent_move_released` | The model goes along |
| `agent.set_supervisor` | Works | Works | Yes. It holds on every computer |

An upload with `attachment.begin`, `attachment.append` and `attachment.commit` names no agent, so it works at any time. The answer that would use the file is refused as above. Send the file again to the computer that takes the answer.

The recorded refusals of the review calls are in [`reviews-v1`](../../test-vectors/reviews-v1/README.md).
