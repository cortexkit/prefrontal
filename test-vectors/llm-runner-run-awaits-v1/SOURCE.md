# llm-runner run-awaits reader samples

`run-awaits.json` is copied from `test-vectors/llm-runner-v1/run-awaits.json`
in `cortexkit-role-llm-runner` 0.10.78.
Its SHA-256 is `943e3d3f6d5ffddf9b34d03faf5edacf9b25a7ed078eb807d78186742c7e5529`.

`SHA256SUMS` is a repository-local manifest for this single copied file. Its
SHA-256 is `21aba256ff7188ea8187844c7838ddb28f0df04e58c59676692225d33a1e7f4d`.
Verify from this directory with `shasum -a 256 -c SHA256SUMS`.
`SOURCE.md` is repository-local provenance and is not included in the manifest.

The eleven `cases` supply run-status bodies, session-head run summaries, and generic
subscribe controls. Tests compare each case with the same body after removing
only `awaits`, including the unknown party/person-action fallback. The `completed`
case omits `awaits` and is the no-wait control. The source's `malformed` examples
are retained unchanged but are not part of this additive-reader compatibility
check.

Tests place head summaries under `last_run_state` in a minimal session-head
reply. Core's Broca worker stream uses write-ahead log (WAL) cursors and nested
`unit` bodies, so its tests supply that existing envelope around the complete published
run-state body; the runner-head stream also reads the original generic controls.
These envelopes are constructed in tests only; the copied JSON is not rewritten.
