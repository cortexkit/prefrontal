# llm-runner 0.8.48 synthetic host-code samples

`display-synthetic-host-codes.json` is the unchanged file of the same name from
the `cortexkit-role-llm-runner` crate, version 0.10.78, in the public
[CortexKit commons repository](https://github.com/cortexkit/commons)
(`crates/cortexkit-role-llm-runner/test-vectors/llm-runner-v1/`). `SHA256SUMS`
records its digest. The test names retain the version that first published the sample.

## What the file holds

It has a synthetic display row, the matching `session.read` entry, a native
`tag_read` answer, and an invalid system row and read entry that carry host
facts. In the runner contract every synthetic part is host text, even without a
marker, and a system row must refuse host facts. The sample uses the code
`continued_after_interruption`; the contract also defines
`continued_after_output_limit` and `continued_after_restart`.

## How the tests use it

Every test name contains `synthetic_host_codes_0848`:

- `crates/prefrontal-runners/src/llm_runner_consumer/synthetic_host_codes_0848_tests.rs`
  checks that reading keeps the host text and its code, and skips only the row
  that carries host facts on another role.
- `crates/prefrontal-base/src/attestation.rs` checks that host text can't be
  cited as the person's words.
- The runtime tests check that host text never becomes a worker result or a
  quoted reply, and that transcripts show it as host text.

The tests add only the `session.read` envelope around an entry. Where they need
an input the file doesn't have, such as an answer without host marks, they derive
it from the sample.
