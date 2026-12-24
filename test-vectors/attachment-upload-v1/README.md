# Attachment upload v1 vectors

Request/reply pairs for the phone and desktop apps' chunked attachment uploader. Pin the commit
containing this versioned directory and verify `SHA256SUMS` before consuming the
samples. The sums cover every JSON sample, not this README.

## Provenance and file shape

`runtime_tests::others::attachments::upload_vectors::attachment_upload_vectors_match_real_dispatch`
generates these files by calling the attachment component's real method
dispatcher (`commands::dispatch_at` and `commands::dispatch_framed_append_at`)
against a migrated SQLite store and real spool files. These are the same
commands used by `attachment.begin`,
`attachment.append`, `attachment.status` and `attachment.commit` in production;
the existing test seam supplies the clock and spool location. Only the fixture
connection's SQLite `randomblob(8)` is replaced with a counter to make minted
IDs deterministic. No reply fields or refusal messages are normalized or
handwritten.

Each JSON file contains:

- `request`: the management method and its `params`. For framed calls this is the JSON head.
- `payload_base64`: optional sample metadata containing the raw payload encoded as
  base64 for this file. Decode it and send those bytes after the framed JSON head;
  do not include `payload_base64` in either the head or `params`.
- `reply`: the handler's returned value, or its exact `{code, message}` error.
- `outcome`: `result` or `error`, identifying which kind of handler reply it is.
- `now_ms`: the fixed test clock in Unix milliseconds, **not** a request field.

`payload_base64`, `outcome` and `now_ms` are sample metadata, not wire fields. These vectors pin
the attachment dispatch payloads, not route admission or transport framing. On
the management transport a successful handler value is wrapped in
`{"result": ...}` in a response frame; a handler error is sent as an error frame
with `{code, message}`. Do not treat every refused commit as an error frame:
an incomplete upload is a **successful handler result** with
`committed: false`, `code: "attachment_incomplete"`, `missing_offsets`, and
`next_offset`. It has **no message field**; the vectors preserve that distinction.

## Cases and client actions

All samples share one store, starting at `now_ms = 1800000000000`. Follow the
order below rather than alphabetical filename order. Attachment IDs are opaque
strings even though the fixture mints them from a counter.

### Five-byte text file: `hello` (no newline)

1. `01-begin.json`: declare its SHA-256, `size: 5`, `mime: "text/plain"`.
   Save `attachment_id`, honor `max_bytes`, use the returned `chunk_bytes` for
   chunk alignment, and retain `expires_at` as an absolute millisecond deadline.
2. `02-status-before-append.json`: no landed offsets, `next_offset: 0`,
   `state: "staging"`.
3. `03-append.json`: send `aGVsbG8=` at offset zero. The final chunk is shorter
   than `chunk_bytes`; core acknowledges `landed_offset` and `landed_count`.
4. `04-status-after-append.json`: offset zero has landed, `next_offset: 5`.
   Offsets and sizes count decoded bytes, not base64 characters. A fully landed
   upload remains `staging` until committed.
5. `05-commit.json`: `committed: true` with the declared digest and size. Only
   use the attachment as committed after receiving this result.

### Refusals and recovery

| Samples (in dispatch order) | Actual outcome | Client action |
| --- | --- | --- |
| `refused-begin-too-large.json` | Error `attachment_too_large`; declared size is the returned ceiling plus one | Do not retry the same oversized declaration. Reduce the file or ask the host to change its limit. No upload is created. |
| `gap-begin.json`, `refused-commit-gap.json` | Result `attachment_incomplete`, `committed: false`; the sole chunk at offset zero is missing | Keep the upload ID, send the named missing chunks (or query status to resume), then retry commit. There is no refusal message to parse. |
| `refused-append-wrong-offset.json` (same gap upload) | Error `invalid_request`; offset one is not aligned to the returned chunk size | Fix the byte offset; use aligned offsets from status/missing offsets. Append is not restricted to a sequential cursor, so a valid out-of-order chunk is not a wrong offset. |
| `digest-mismatch-begin.json`, `digest-mismatch-append.json`, `refused-commit-digest-mismatch.json` | Error `attachment_digest_mismatch`; declares `hello` but lands `world` | Do not attach these bytes. Compute the digest of the intended bytes again. If it is the declared one, send the whole file again as the next row shows; otherwise begin a new upload with the right digest. |
| `digest-mismatch-begin-again.json`, `digest-mismatch-status.json`, `digest-mismatch-append-again.json`, `digest-mismatch-commit-again.json` | The refused commit has forgotten every landed chunk. Begin returns the same upload with `resumed: true`, status names no landed offset, and the right bytes commit | Send every chunk again under the same upload ID, then commit. Versions before this one kept the wrong bytes until the upload expired. |
| `refused-status-unknown.json` | Error `attachment_unknown` for a syntactically valid, nonexistent ID | Discard the stale ID and begin again with the intended file declaration. |
| `expired-begin.json`, `refused-append-expired.json`, `expired-status.json` | Error `attachment_expired` on append at exactly `expires_at`; status then returns a result with `state: "expired"`, empty offsets and `next_offset: 0` | Discard the expired staging ID, begin again and resend the bytes. Empty offsets on an expired status are not permission to append to the old ID. |
| `refused-begin-small-chunk.json`, `framed-begin.json` | `max_chunk_bytes: 47612` is `invalid_request`; `1048576` starts an upload with `chunk_bytes: 1048576` | Omit `max_chunk_bytes` for the legacy 47,613-byte default. Otherwise send your limit in bytes, at least 47,613; core caps it at 1 MiB. On resume always use the returned size: it can be smaller if you adopted a compatible upload. |
| `refused-append-no-bytes.json`, `refused-framed-append-both-forms.json` | `invalid_request` for neither or both forms | Send either ordinary JSON with `params.bytes_b64`, or a framed call with no `bytes_b64` and raw bytes after the JSON head. |
| `refused-framed-append-wrong-length.json`, `framed-append.json` | The three-byte payload is refused; the complete four-byte payload lands at offset zero | Send the negotiated `chunk_bytes` at each aligned offset, except for the final chunk, which is exactly the number of bytes remaining. |

The gap declaration is the five-byte text `gap!!`; the expired declaration is
`later`. Separate digests keep those staging uploads independent of the
`hello` digest-mismatch case. Every error sample contains the handler's exact
code and message; clients should branch on the code, not parse the message.
The legacy default is not a base64 limit: ordinary JSON callers can send larger
base64 chunks when their upload's returned `chunk_bytes` allows it.

## Verification and regeneration

From the repository root, the drift test compares every generated sample byte
for byte with the pinned JSON and verifies `SHA256SUMS`:

```sh
cargo nextest run -p prefrontal-core-module --lib --bins -E 'test(attachment_upload_vectors_match_real_dispatch)'
cargo fmt --all --check
```

To deliberately regenerate, run the same filtered test with
`UPDATE_ATTACHMENT_UPLOAD_VECTORS=1`. Set `ATTACHMENT_UPLOAD_VECTOR_DIR` to
write to a staging directory if the checked-in files are read-only. Review both
the JSON and checksum diff. For ordinary verification, leave both variables unset.
