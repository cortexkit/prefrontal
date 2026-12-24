# Third-Party Harnesses display result cutting

These are 72 unmodified, synthetic `session.history` result bodies captured
with `form: "display"` from Pi 1.10.0 and OpenCode 2.5.1. The file names encode
result cutting off/on, host (`opencode2`, `pi-idle`, or `pi-busy`), result type
(`bytes`, `lines`, or `error`), and timing (`first` or `restart`). `limited`
is the limited display preview for the same case, not the result-cut setting.

With cutting enabled, `cut.lines_omitted` and `cut.bytes_omitted` are `(0, 1)`,
`(1, 3)`, and `(0, 18800)` respectively. The byte preview has `truncated: true`
with cutting either off or on; with cutting on, the preview still carries `cut`.
The error cases have `is_error: true` in both settings.

SHA-256 of `SHA256SUMS`: `0523a73713c3c0030be504435762903e855f384bd78d783507ddb26f32936a04`.
Run `shasum -a 256 -c SHA256SUMS` from this directory. The replay in
`crates/prefrontal-runners/src/llm_runner_consumer/thalamus_display_cut_v1_tests.rs`
checks the manifest, unary reply decoding, the shared `DisplayPage` type, and
Prefrontal's tool-result diagnostics scanner. The unary reply envelope is
added in the test, not to the captured files.
