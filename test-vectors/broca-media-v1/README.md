> Synthetic reader examples. The identity line in the family matrices is fictional. The original capture process is described below. These files preserve byte offsets and line breaks but are not the original recording.

# Broca media reader captures

The 22 JSONL files are from Broca's synthetic `media_runtime` tests, which use
neither a live provider nor a native daemon. Generated IDs have same-width
synthetic replacements; trailing newlines and framing are unchanged.
`CAPTURE-README.md` describes the cases. Check the manifest from this directory with
`shasum -a 256 --check SHA256SUMS`.

The on/off pairs cover `role.describe`, blocks-mode `session.read`, descriptor-mode
`session.read`, display-mode `session.history`, live/replay `session.subscribe`,
`session.media_read` success/refusal and labelled provider-family request matrices.
On-mode captures additionally cover default `session.read`, default/raw
`session.history`, `run.status` and `run.result`. Core does not request media or
call `session.media_read`; media-read captures and family matrices are
provenance/shape checks, not new consumer APIs.

Reader tests extend the compatibility suites associated with
[`broca-provider-fallback-v1`](../broca-provider-fallback-v1/README.md) and
[`broca-subscribe-flatten-v1`](../broca-subscribe-flatten-v1/README.md):
`broca_provider_fallback_tests.rs`, `broca_subscribe_flatten_tests.rs` and
`subscribe_flatten_stream_tests.rs` under the Rust `llm_runner_consumer` module,
plus their gather, sidekick, worker, usage and TypeScript raw-transport tests.
Their assertions preserve text, tool turns, identities, completion and usage
while ensuring media references never become raw JSON or base64 in a
model-facing or app transcript. Both on- and off-mode captures exercise those
production read, subscription and transcript projections without changing the
capture bytes.

Off mode already contains a PDF blob inside a producer text marker in
`off-session-read.jsonl:1`, `off-session-history.jsonl:1`,
`off-subscribe-live.jsonl:7` and `off-subscribe-replay.jsonl:17`.
`off-session-read-descriptors.jsonl:1` has the same legacy marker. Core checks that
the descriptor reply decodes and its blob is not promoted into message text;
tests do not assert the blob's contents. Core preserves that legacy tool text;
removing the blob from the
`[unsupported content: …]` marker is a producer fix, not media-reference decoding.

## Kept text-only rendering contract

Default reads contain short producer-authored text placeholders rather than
media objects. The full-message view keeps its existing JSON wrapper for a
text-only tool output (`{"kind":"text","text":...}`), just as the
provider-fallback compatibility test requires. Tests check the exact short
placeholder lines inside that wrapper and reject media objects, references and
base64. This retained wrapper is not the raw media-reference JSON rendering that
the blocks/descriptor reader fixes prevent.
