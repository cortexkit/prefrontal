# Agent details runner harness samples, version 1

The `broca-head.json` and `opencode2-head.json` samples are captured through
core's real `agent.details` handler on an admitted operator route. The fixture
uses fixed head identities, models, and clocks; replies are not normalized.

`runnerHarness` is a routing filter, not the runner module id. Core includes it
only when the binding's harness appears in that runner module's catalog
`role_declarations["routing/v1"].runner.harnesses`. Broca declares no hosted
harnesses, so its head omits the field. Agent Runner declares `opencode2`, `pi`,
and `claude-code`; its OpenCode 2 head retains `runnerHarness: "opencode2"`.
Unlisted harnesses also omit the field, allowing model pickers to request
runner-wide choices. Core reuses the catalog's harness declarations for 60 seconds.
A failed refresh can retain the last good declarations while they are under ten
minutes old; without a usable reading, the field is absent.

## Reproduce

From the repository root:

```sh
UPDATE_AGENT_DETAILS_RUNNER_HARNESS_VECTORS=1 cargo nextest run \
  -p prefrontal-core-module --lib --bins \
  -E 'test(=agent_details_vectors::agent_details_runner_harness_vectors_match_real_handler)'
```

Without the update variable, the test compares both handler samples byte for
byte and verifies `SHA256SUMS`, including the original catalog entry.
Existing pinned samples are unchanged.
