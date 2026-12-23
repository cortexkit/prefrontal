# Broca structured-output vectors

Byte-for-byte copies of the producer vectors for runs that request structured output (llm-runner 0.2.5).

- `run_status.structured_output_submit.json`, `run_status.structured_output_failed.json`: Broca's `run.status` producer goldens. Producer: Broca (`CortexKit/broca`), tag `v0.3.214`, directory `crates/broca-wire/tests/golden/`. The first is a completed run whose submitted value passed validation; the second a completed run whose value failed validation and carries `errors`.
- `llm-runner-v1.structured-output.json`: the shared `session.send` vectors for the `structured_output` member that Broca's runner implements. Broca v0.3.214 publishes no `send_params` golden of its own for structured output, so this is the producer of the send bytes. Producer: `CortexKit/commons` (the cortexkit-role-llm-runner 0.2.5 release), `test-vectors/llm-runner-v1/structured-output.json`.

`SHA256SUMS` pins every file (`shasum -a 256 -c SHA256SUMS`); its comment lines name the producers.

Core reads the run.status goldens through its `run.status` decoder (the `structured_output` member becomes the run's enforcement report), and pins the request its one-shot contracts send against the `final_text without tools` send vector.
