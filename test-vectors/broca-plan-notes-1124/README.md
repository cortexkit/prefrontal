# plan-notes-1124

Reader samples for broca's plan-notes writer (the `plan_notes` capability in the llm-runner
contract, §10.2 of `cortexkit-role-llm-runner`: notes a runner keeps with a session's plan
until its next prompt rebuild), from broca's real serializers. When these were recorded, broca 0.4.115
shipped only the reader half of plan notes; the writer shipped in 0.4.116.

- `role-describe.json`: `role.describe` with `plan_notes` added to `capabilities`, right after
  `session_change`. Nothing else changes.
- `baseline-pending.json`: `session.baseline` after an owner's `session.refresh` with policy
  `notes_until_rebuild` was accepted: `pending.policy` is `notes_until_rebuild`. `rungs` do not
  list it, because the contract makes it a policy, not a rung.
- `baseline-notes-delivered.json`: the same after a run delivered notes about the pending
  change (the baseline is unchanged; notes are runner records, never transcript entries).
- `baseline-applied.json`: after a `session.flush_prefix` and the next run applied the change
  in full (`effective.applied_by: "fold"`, nothing pending).
- `read-after-notes.json`: `session.read` of the whole transcript
  after run r2 delivered notes about the pending change (system note "Answer as a reviewer from
  now on." and the removal of `read`). The note text appears nowhere. The model's call to the
  removed tool shows as an ordinary error tool result with the fixed refusal wording, as the
  llm-runner contract says.
