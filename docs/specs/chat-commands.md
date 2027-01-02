# Chat commands

Agent Coordination provides `user-commands/v1` on its management surface, not as tools an agent can call.

## Purpose

The person can stop a chat's work or set Do not disturb from the chat's command list without prompting the agent. Neither command writes to history or sends model input.

## Surfaces

`commands.describe` (Query), `commands.preview` (Query), and `commands.run` (Mutate) are declared in `operations/commands.rs`. The producer uses the wire types and checks from `cortexkit-role-user-commands`. Only the daemon-attested `reserved:occipital` principal on a plain management route is admitted. Forwarded `caller` facts are kept in the run audit, not used as authority.

- `commands.describe {}` returns the declarations and their `digest`.
- `commands.preview {id, subject, args, caller}` returns an opaque `version`, availability, an effect and display facts. All reads are local.
- `commands.run {id, subject, args, preview_version, request_id, caller}` returns an `outcome` and, for an answered stop, counts. An old version returns `preview_stale` without running. Errors include `caller_not_admitted`, `invalid_params`, `unknown_command`, `unknown_subject`, and `unavailable`.

A session subject specifies the runner module, harness and native session id exactly as the chat page reported them. It must name the current chat of a live local Fonso. `stop_everything` also accepts an open local quick session.

## State and lifecycle

`stop_everything` (`ends`) previews the reply and counts of workers, sidekicks, reviews and spec campaigns, omitting zero counts. It returns `nothing_running` before contacting the runner if no work is active and the reply is known idle. Otherwise it gives the local runner two seconds to answer `role.describe`: a missing declaration gives `not_supported_here`, and no usable answer gives `program_not_answering`. Run calls `session.stop_all` on the chat's existing session-bound runner route and names a paused run when the current observation identifies one. The runner, not this handler, ends the reply and asks providers to stop their work. Nonzero returned counts distinguish stopped and paused work, unconfirmed items and providers, and items whose outcomes were omitted. Providers without `stop-session/v1` don't count as unconfirmed. `stop_incomplete` means the runner answered but not all work could be accounted for. `stop_all_turn_not_ended` permits another attempt with the same request id. An uncertain transport failure is `outcome_unknown`, not `not_applied`; a later identical request can recover the runner's stored reply while the same chat is current.

`do_not_disturb` (`reversible`) sets or clears only the person's layer for this Fonso. Its `until` choice is `one_hour`, `morning` (next local 08:00), `until_off` (default), or `off`. A timed layer previews its approximate remaining duration; a missing or indefinite layer has no fact. Clearing a missing layer previews `already_off`; choosing `until_off` when the layer is already indefinite previews `already_on`. The command does not touch Sleep or any other layer.

`chat_command_receipt` reserves the subject/request-id pair before any effect and stores the full request, attested principal and final reply. Different bodies using the same key get `request_conflict`; completed repeats return the stored reply. Retention keeps replies for at least 24 hours. An interrupted Do not disturb request with no final reply is reported as `outcome_unknown` and is not applied again.

## Deleting a kept part

After a restore from an old backup, a runner can hold an earlier part of a chat that no longer fits it. Only the chat's owner may delete one, so Chat Views passes a person's confirmed press on: `chat.kept_part_drop {session, part, caller}` (Mutate, declared as `kept-part-drop/v1`). It is admitted like the commands above, and `session` and `caller` have the same form, but it is not in the command list.

`session` names the session that holds the part. For the current session of a local Fonso or an open quick session, the runner is called under that session's scope. Any other session is called on Agent Coordination's own route, because a session that its chat has left has no scope any more; the runner refuses one that Agent Coordination doesn't own. The reply `{dropped}` and the runner's refusals go back unchanged. `unavailable` means that the runner gave no answer. The same request can be sent again then: the runner answers `dropped: false` for a part that is gone. Each deletion is written to the log with the caller's device.

## Verification

The serving-handler test `chat_commands_v1_real_handlers_and_recorded_exchanges` exercises the wire exchanges, runner request replay, lost replies and DND layer changes with Sleep held. The fixture records those exchanges under `test-vectors/chat-commands-v1/`, and those of a kept part under `test-vectors/kept-part-drop-v1/`.
