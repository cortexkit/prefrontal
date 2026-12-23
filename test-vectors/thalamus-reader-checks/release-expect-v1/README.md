# THALAMUS conditional session release

These 46 synthetic request/reply pairs came from the THALAMUS runner's
dispatch surface with a stand-in host and temporary store. They are not
installation captures. Each `response` contains either the runner's
`answer` or its `refusal`. llm-runner 0.10.40 §9.14 defines the `expect`
request and the `session_retention.release_expect` capability.

The JSON files are byte-for-byte copies from the THALAMUS maintainers'
`shared-thalamus-release-expect-v1` bundle with the
`shared-thalamus-release-expect-v1.1` supplement applied. The supplement's
`SHA256SUMS` SHA-256 is
`9e7949be326d306279cdd379542186e03f133dd3069fcfacef553f9fab56506f`.
This directory's `SHA256SUMS` covers the combined set; its SHA-256 is
`32d12d0f9936b247842e7f4c9d60accbcb0f64af69cd14371b66b0f640d51bc2`.
Run `shasum -a 256 -c SHA256SUMS` from this directory to check the samples.

Compared with v1, the supplement:

- Adds `block_order` to `claude-code-on-describe.json`,
  `opencode2-on-describe.json`, and `pi-on-describe.json`.
- Removes the unserved `session.release` operation from
  `antigravity-on-describe.json`. The included
  `antigravity-unserved-expect.json` is byte-identical to v1.
- Adds `on-selected-steer-pending-after-run-end.json`: conditional release
  returns `run_active` with `state: queued` when a steer handed to the host
  is still awaiting delivery after the old turn ended. The receipt queue
  keeps the chat without retrying the release or erasing its records.

`*-on-describe.json` is the shipping description for that harness;
`*-off-*` uses a per-harness override to show the older capability set.
OpenCode 2 and Claude Code support conditional release in their shipping
descriptions. Pi and Antigravity do not serve session retention and are held
at review regardless of which operations their descriptions list.

`project_removal/receipts/release_expect_tests.rs` checks the pairs at the
runner consumer's transport boundary, compares the outbound requests,
and checks the review and receipt queue. The unconditional requests are
reader controls, not project-removal requests. To run the checks:

```sh
cargo nextest run --locked -p prefrontal-core-module --bin ck-prefrontal -E 'test(/project_removal::.*thalamus_release_expect/)'
```
