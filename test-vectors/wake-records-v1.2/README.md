# Core wake records v1.2: flows by name

These samples follow [v1.1](../wake-records-v1.1/README.md). Only `flow_digest`
differs: its subject is the title of the flow instead of the flow id, and its
excerpt starts with the digest's own headline, without the id and version in
front. A flow without a title shows the readable part of its id. The other
samples are the same bytes as in v1.1, and both older sets remain valid.

## Reading the subject

An item can have a `refs.subject`: a single line of up to 80 Unicode scalar
values, including the final `…` if clipped. Control characters become spaces.
When no subject was available, the key is absent rather than null. The value
is copied into the frozen record; a later rename cannot change that record.

| Sample | Item kind | Subject source |
| --- | --- | --- |
| `room_post` | `room_post` | Room title on the claimed fold |
| `worker_question`, `work_result` | `worker_question`, `work_result` | Work title (the campaign slice in these examples) |
| `campaign_decision` | `worker_question` | Campaign title on a request for the owner to decide whether to continue |
| `campaign_approval` | `notice` | Campaign title on a historical approval notice |
| `sidekick_result` | `notice` | The title the Sidekick caller supplied |
| `sidekick_answer` | `sidekick_answer` | The first question when the caller supplied no title, on a legacy record path |
| `flow_digest` | `notice` | Title of the flow, not the digest's own headline |
| `notice_without_subject` | `notice` | None; ordinary notices keep their existing `refs.title` |

## Provenance and regeneration

The samples use synthetic inbox data and the production wake freeze handler.
It emits the same immutable `display.write` arguments the runner read joins to
a notice part. Each JSON file is a canonical `{tag, write}` object (JCS, RFC
8785) with no trailing newline. `SHA256SUMS` covers the exact bytes.

To regenerate from the repository root:

```sh
cargo test --locked -p prefrontal-base --lib \
  inbox::wake::builder::subject_tests::record_wake_subject_samples -- --ignored --exact
(cd test-vectors/wake-records-v1.2 && shasum -a 256 -c SHA256SUMS)
```

Set `WAKE_SUBJECT_SAMPLES_DIR`
to record into a separate directory, for example when running on a build server.
