# window.check samples

Replies of prefrontal's `window.check` operation, recorded from the real handler. A restart-window script calls it to check that agents still work after a placement.

- `pass.json`: both canary turns pass.
- `tool-call-fail.json`: the Agent Runner canary's turn fails at its tool call.

## Request

`{"canary": true, "deadline_ms": 120000}`. Without `canary`, it returns only the live-agent counts. A client using the subconscious SDK gets the reply wrapped as `{"result": {...}}`.

## Reply

- `live_agents.live_head_sessions`: agent sessions prefrontal follows on this computer.
- `live_agents.residences_held_here`: agents whose residence is this computer.
- `canary.<runner>.result`: `pass` or `fail`. A fail carries `stage` and `detail`.

## Canaries

There is one canary head per runner, a probe agent started once with `runner_head.start {probe: true, canary: true}`. A Broca canary needs one first message before the check can use it. The check only reports and never reverts anything.
