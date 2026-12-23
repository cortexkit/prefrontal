# Broca role.describe v1 provenance

- Producer: Broca (`CortexKit/broca`), tag `v0.3.214` (llm-runner 0.2.5).
- Source path: `crates/broca-wire/tests/golden/role_describe.json`.
- SHA-256: `c70f69130228f30d9f18dc7c39b007dd4c8bbc52c92ee5090ff5aebe311cd7e6`.
- Replaces the v0.3.209 copy (SHA-256 `87c18d1685787756a4819f0ac2feb3708af64d91857578b90291ce1cec15ee2c`). The only change is two capability groups added to `capabilities`: `input_token_cap` and `structured_output`. Core reads neither group, and the consumer test checks that both are ignored rather than refused.

`role_describe.json` is copied byte-for-byte from the producer golden. Broca regenerated it by dispatching the real `role.describe` operation through its serving code, rather than constructing a stand-in reply in a test. This version (like v0.3.209) advertises the `session_class` capability and returns `session_class.backup_classes: ["head"]`; that list describes Broca's backup placement, not the worker classes Core may send. The consumer tests decode these bytes directly and exercise the capability predicates that use this reply. The published `max_bytes` values are also asserted; Core's separately pinned `session.read` request cap remains a Core-side limit, not a value inferred from `role.describe`.

The generic fixture `role_describe.llm_runner.5262544.json` remains in two test scenarios. The fetch-plan test uses a valid runner reply listing `session.baseline` in its `llm-runner/v1` operations and advertising the `compaction` group, but omitting the `plans` group. It verifies Core does not send a fetch plan based on those neighboring declarations alone; the runner must explicitly declare `plans`. The e2e host rig uses the fixture's valid `accepted[0].answer` reply as a configurable synthetic `role.describe` response, then toggles `steer` and `plans` to test both configurations. The Broca golden always advertises plans and steering, so it cannot replace either scenario.

## Broca v0.3.206

- Producer: Broca (`CortexKit/broca`), tag `v0.3.206`, commit `367f7cf`.
- Source files: `crates/broca-wire/tests/golden/role_describe.json` and `crates/broca-wire/tests/golden/run_cancel.step_boundary.json`.
- `role_describe.0.3.206.json` SHA-256: `dea8bf14fafb0424aeb581d476d529f020dc5c19dc9a0e086135f1130b94778b`.
- `run_cancel.step_boundary.0.3.206.json` SHA-256: `81744fc1e95f3b4f2a49b26c557eb1f61bbbdc12f976c382750a7b1612a102e4`.

Both files are copied byte-for-byte from the Broca producer goldens. The role description is the real `role.describe` reply and advertises `step_boundary` under `run_cancel.at`. The run-cancel golden is the JSON string `"ack"`, the producer's reply result; Broca does not publish a request-side golden for this operation. Core's test wraps those exact reply bytes in the RPC result envelope and separately pins its outbound request to the llm-runner 0.2.2 shape.
