# llm-runner run-awaits reader samples

`run-awaits.json` is an unchanged `llm-runner` 0.8.45 contract vector.
Its SHA-256 is `8b863ec5f37c5276e6627213c5ed8e3df9a41b615066d033fb5e52af8c60591b`.

`SHA256SUMS` is a repository-local manifest for this single copied file. Its
SHA-256 is `58c08a74331466027409c1e3ae47ad4c5475d653b8272dc4c73e83a6efd4c68a`.
Verify from this directory with `shasum -a 256 -c SHA256SUMS`.
`SOURCE.md` is repository-local provenance and is not included in the manifest.

The ten `cases` supply run-status bodies, session-head run summaries, and generic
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
