# Artifact reader v1 vectors

These fixtures pin the compact UTF-8 reply bytes served by core's route-aware management dispatcher for `artifact.get` and `artifact.read`. Each file has a `request` containing the exact method, params, and daemon-attested route context, plus a `reply` string containing the exact JSON result or error envelope bytes. The test invokes `principal_for_method` and the same identity-aware dispatcher used by the serving path; it does not call the artifact operation implementation directly for any captured read or get.

The caller is a live session on an operator route attested through Callosum, with harness `fed-phone:artifact-reader-fixture` and project binding `phone-reader-project`. The test asserts that both methods are in the management operation manifest and that the phone route's own session is the resolved principal. Both reads and gets then have to succeed for owned artifacts. Core has no additional phone-only allowlist for these query operations: the route session and project binding determine artifact authorization.

## Cases

- `get-file.json`: `artifact.get` returns a bytes-only file record without `sourcePath`.
- `get-source-file.json`: `artifact.get` returns a disk-captured file with `sourcePath`.
- `get-link.json`: `artifact.get` returns a link record and URL, without `sourcePath`.
- `read-text.json`: reads a small synthetic text file from offset zero.
- `read-image.json`: reads a small synthetic PNG from offset zero.
- `read-paged-1.json` and `read-paged-2.json`: read a 32 KiB-plus synthetic file in two calls. The first reply's `next_offset` is the second request's `offset`; clients should continue from `next_offset` until it reaches `byte_count`.
- `refusal-not-byte-backed.json`: `artifact.read` refuses a link artifact.
- `refusal-other-project.json`: the phone route cannot read metadata for an artifact in another project.
- `refusal-unknown-id.json`: `artifact.get` refuses an unknown artifact ID.
- `refusal-range-invalid.json`: `artifact.read` refuses an offset greater than the file's byte count.
- `read-clamped-1mib.json`: requests 1 MiB from the large file and receives 32 KiB. `max_bytes` values above `ARTIFACT_READ_MAX_BYTES` (32 KiB) are clamped, not refused; there is no `refusal-over-cap.json` case.

All artifact content and URLs are synthetic. IDs, the owning agent ID, and timestamps are pinned in the test database so the served replies remain byte-for-byte stable. The fixture's phone session is registered as a live test identity; the captured operations still enter through the phone route's own authenticated session, never a head caller.

`sourcePath` is the optional absolute path on this machine that core read when
attaching the file, after resolving `~/` and project-relative inputs. The file
may since have changed or been deleted; a worker's checkout path disappears when
the checkout is reclaimed. Artifact readers always return the stored bytes,
never re-read the path. Bytes-only artifacts, links and older rows omit the field,
never return null or empty. Ask attachment pointers use the same camelCase field.
The recorder reads a real local fixture and normalizes only its temporary path
to `/fixture/attached/source-note.txt` before pinning the reply bytes.

## Regeneration and verification

From the repository root:

```sh
UPDATE_ARTIFACT_READER_VECTORS=1 cargo nextest run -p prefrontal-core-module --bins -E 'test(/artifact_reader_vectors_match_phone_route_dispatch/)'
cargo nextest run -p prefrontal-core-module --bins -E 'test(/artifact_reader_vectors_match_phone_route_dispatch/)'
(cd test-vectors/artifact-reader-v1 && sha256sum -c SHA256SUMS)
```

The normal test never writes files. `SHA256SUMS` pins the complete bytes of every JSON vector.
