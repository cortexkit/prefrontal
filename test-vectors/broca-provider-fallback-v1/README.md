# Broca provider-fallback reader samples

Source: Broca's `crates/broca-module-serve/tests/content_filter_capture.rs`,
`l3_real_serve_readers_keep_the_stored_handoff_and_iterations`, regenerated at
the baseline serializer. The conversation has replacement
words; its token counts and text lengths have the shape of a real reply. It was
replayed through the real normalizer, run loop, file WAL and `serve_connection`;
no live credentials or private conversation bytes were used.

- `session.read.default.json`: default `session.read` reply.
- `session.read.descriptors.json`: `session.read` with `media: "descriptors"`.
- `session.history.default.json`: raw `session.history` reply.

All three contain an assistant `provider_fallback` part between reasoning parts,
including its opaque `raw` JSON string. The `provider_fallback` part has no
model-facing text. The read
replies report the sum of both model iterations: 6 fresh input, 40136 cached
input, 4 cache-write and 31411 output tokens. Reasoning-token usage is absent
(unknown, not zero). History has no lineage usage.

The tests reuse the reader-site coverage of `broca-tool-outage-v1`. Live frames
are derived from the captured message parts because these captures are read and
history responses, not subscription frames; the original response files are
never rewritten.
