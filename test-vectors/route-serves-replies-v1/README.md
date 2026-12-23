# Routing 0.8.0 reply samples for Prefrontal

The adjacent request and reply files are fixture JSON bodies for the routing handlers. Successful replies carry a `result` envelope; refusals are Error-frame bodies without a `result` envelope. JSON files have no trailing newline. The test uses an isolated scratch database, a fixed clock, deterministic replay IDs, and synthetic accounts, model facts and credential identifiers. Sample prices and models are not production recommendations.

The test configures deterministic runner declarations for Broca and Agent Runner. For the two authenticated picks, synthetic API-key pool credentials map `anthropic-platform` to `anthropic` and `opencode-go` to the synthetic catalog provider `opencode-target`. The requests constrain the offered routes so each runner can be selected from these distinct fixture catalogs.

- **mason-pick** — `route.select` for `prefrontal.mason`, IQ 70, selects Broca with `runner.module`, `runner.harness` and pool `runner.auth`.
- **mason-pick-agent-runner** — the same select with only `thalamus-harness` allowed selects `opencode2`, also with `runner.auth`.
- **panel-pick** — `route.select_panel` selects three audit-class seats for `prefrontal.athena`; each seat contains a select answer.
- **refusal-harness-unavailable** — Broca's `broca-uncapped` does not serve the requested model, although its `broca` harness does; the `harness_unavailable` refusal includes the per-harness `unavailable_harnesses` / `model_not_served` detail.
- **refusal-concurrency-full** — two synthetic account admissions fill Anthropic capacity, producing `concurrency_full` and `reset_at_ms` after 48 seconds of the 60-second reservation.
- **keyless-pick** — `opencode/big-pickle` on `opencode2` has no `runner.auth`; for this case only the real Agent Runner serves reply is augmented with a **synthetic** `opencode` / `big-pickle` entry declaring `"login":"none"`, because the checked-in real reply has no keyless entry.

The checked-in 0.7.41 revision has no matching captures, so an exact field-by-field comparison against the same cases is not established here. In particular, the keyless omission and per-harness refusal rows above describe 0.8.0, not a claimed exhaustive 0.7.41-to-0.8.0 diff. `SHA256SUMS` covers every other file in this directory, including this README.

To recapture, set `ROUTE_SERVES_SAMPLE_DIR` to an existing writable directory and run the single `routing_v1::select::declared_samples_tests::capture_serves_replies_for_prefrontal` test. Each filename is a case plus `.request.json` or `.reply.json`.
