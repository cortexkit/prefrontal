# Review snapshots (Time Machine)

These samples are captured by
`review_vectors::review_snapshot_vectors_cover_history_and_operator_artifact_reads`
through the real review handlers and a bound operator route for artifact reads.
They are not handwritten response fixtures.

`review-get.json` is one file review's history:

1. A stored, sealed copy of the original file.
2. An unchanged version. Its `snapshot` is the **same stored descriptor and
   artifact id as round 1**; no additional copy is created.
3. A stored copy of a changed file version.
4. `too_large`, with `sizeBytes: 20971521` (20 MiB + 1). Nothing is stored.
5. `unavailable`, with reason `file_unreadable`: the file was removed before
   core received that version's round. Nothing is stored.

`hasSnapshot` remains present and is true only for a stored snapshot. For
stored file rounds, `snapshot.sha256` equals the round's version and is the
SHA-256 of the complete original bytes, not the artifact store's BLAKE3 digest.
Unavailable reasons also include `remote_computer` (the subject belongs to a
different computer), `version_mismatch` (local bytes do not match the submitted
version), and `not_captured` (a historical round predating snapshot capture).

`artifact-stat.json` and `artifact-read-range.json` use the first round's
advertised id with the existing `artifact.stat` / `artifact.read_range` ops.
The latter's binary response body is `snapshot.bin`, including its CRLF and NUL.
The artifact remains readable after the source file disappears.

Attachment-subject review samples are in `../reviews-v1/artifact-*.json`.
Their stored snapshot descriptors name the original attachment artifact; review
creation and later rounds do not make a second copy of that attachment.

Random review/agent/artifact ids, absolute paths, the local computer id and
server timestamps are replaced with angle-bracket markers. Document SHA-256
values, lengths, flags and bytes are preserved. `SHA256SUMS` covers the generated
JSON and binary files (not this README).

From the repository root, regenerate with:

```sh
UPDATE_REVIEW_SNAPSHOT_VECTORS=1 cargo nextest run -p prefrontal-core-module --bins \
  -E 'test(=review_vectors::review_snapshot_vectors_cover_history_and_operator_artifact_reads)'
```

Without the environment variable, the same test compares the real replies,
binary body and checksums to these committed files.
