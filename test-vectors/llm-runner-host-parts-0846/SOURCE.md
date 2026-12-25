# llm-runner 0.8.46 assistant host-part samples

`display-host-codes.json` and `display-host-parts.json` are the unchanged files
of the same names from the `cortexkit-role-llm-runner` crate, version 0.10.78, in
the public [CortexKit commons repository](https://github.com/cortexkit/commons)
(`crates/cortexkit-role-llm-runner/test-vectors/llm-runner-v1/`). `SHA256SUMS`
records their digests, and the tests check them too. The test names retain the
version that first published the samples.

## What each file holds

- `display-host-codes.json` has the assistant cases: a signed fallback boundary
  with its usage, a malformed boundary that stays host-only, and a durable
  replacement record without host parts. Each has its read entry and display row,
  with `model_fallback` where it applies.
- `display-host-parts.json` has `tag_read` answers for user and synthetic rows.
  It has none for an assistant row, so the assistant citation test builds one
  from a read entry with the contract crate's own builders.

## How the tests use them

Every test name contains `host_parts_0846`. They check that parts the host wrote
are shown as host parts in transcripts, and never reach a quoted reply, a worker
result, a Sidekick answer, a submitted value or a citation.

- `crates/prefrontal-core-module/src/runtime_tests/runner/llm_runner_consumer_host_parts_0846.rs`
  holds most of them. Others sit with the transcript, work view, Sidekick turn and
  attestation tests.
- `crates/prefrontal-runners/src/test_support/host_parts.rs` holds the shared
  helpers. `page` puts a published entry in a read page. `reasoning_page` replaces
  only the message content with the sample's own projected row parts, so the
  `reasoning` reader is tested as well.

Only the start of a signed reasoning part's signature marks a host part; its text
never does.
