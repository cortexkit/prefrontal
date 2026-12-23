# Broca subscribe text-flattening captures

Eight exact `assistant_message` StreamData body captures copied from Broca.
The captured interchange trailing newlines and the producer's `SHA256SUMS` are
retained byte for byte; transport headers are not part of these files.

The `before` captures use the earlier serializer. The `after` captures use the
shared read serializer for assistant-message controls. Both come from the real
serve path with a file WAL, through this command in the Broca repository:

```sh
CARGO_BUILD_JOBS=8 cargo test --locked -p broca-module-serve --test it -F test-clock stateful_text_control_is_plain_text_live_and_in_attach_replay -- --nocapture
```

The test holds the provider until live attachment, captures the assembled message,
then completes the run, reopens the same WAL and attaches from Start for replay.
All content, provider metadata, identities, signatures and paths are synthetic.

The filenames cross `before`/`after`, `responses`/`gemini`, and `live`/`replay`.
Only the first content part changes within each before/after pair:
`text_with_state` plus opaque `provider_state` becomes plain `text: "answer"`.
Signed reasoning, the signed tool call, cursor and typed `message_finished` event
with `mid: "m1"` remain byte-identical. Live and replay units are identical;
their outer stream sequence differs (8 live, 5 replay). Tests verify these byte
boundaries independently of the production decoders, then exercise every core
control-frame reader on both generations.
