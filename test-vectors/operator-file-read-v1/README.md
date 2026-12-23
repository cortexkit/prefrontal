# Operator file reader v1 served vectors

These vectors pin the compact UTF-8 result/error envelope bytes from core's real
route-aware `dispatch_operator_file` adapter and serving serializers. The adapter
is shared with the management handler, not an agent tool provider. The caller is
a daemon-attested Callosum operator route with harness
`fed-phone:operator-file-fixture`; no live agent, project binding, or project-root
fence is needed. Simulator, head, worker, module, missing-route, and unattested
phone callers are refused. Admission requires an attested operator route and a
nonempty fingerprint after `fed-phone:`, sharing the predicate used by
`elicitation.freeze` and `elicitation.retire`.

Each JSON file has `request` (method, params, attested route) and `reply` (the exact
compact JSON envelope string). `$FIXTURE_ROOT` in **request paths only** expands to
the test's private scratch directory before dispatch. Replies are never rewritten.
The status fixture's file modification time is pinned to 1700000000000 ms. All
content is synthetic: `small.txt` is the three bytes `abc`; `paged.bin` contains
32781 bytes, byte `n` equal to `n % 251`; `large.bin` is a sparse 64 MiB + 1 file.

## Wire contract

Both methods are management **Query** operations. Params and replies use camelCase.
Both accept and ignore exactly these ambient keys: `harness`, `session`,
`sessionId`, `callerDirectory`. These are not identity claims; admission uses only
the daemon-attested route. Every other unknown field is refused as `invalid_params`
with the field name in the message.

- `operator.file_status`: `{ "paths": ["/absolute/path", ...] }`, 1–32 entries.
  Returns `{ "entries": [...] }`, in request order, with one entry per input and
  no content or hash. Entries are `{ "status": "exists", "size": 3,
  "mtimeMs": 1700000000000 }`, `{ "status": "missing" }`, or
  `{ "status": "not_a_regular_file" }`. A refused entry is
  `{ "error": { "code": "path_not_absolute", "message": "..." } }` (or
  `path_denied`); it does not abort the batch. JSON paths must be UTF-8 strings;
  non-string inputs or symlinks resolving to non-UTF-8 paths get `path_denied`.
- `operator.file_read`: `{ "path": "/absolute/path", "offset": 0,
  "maxBytes": 32768, "ifUnchangedSha256": "..." }`. Only `path` is required.
  `offset` defaults to zero; `maxBytes` defaults to 32768 and is clamped to that
  cap, not refused. Both must be nonnegative integers. Zero-byte pages are valid;
  clients requesting zero bytes must not expect progress. Offset beyond EOF is
  `range_invalid`; offset at EOF returns an empty page with `eof: true`.
  Returns `{ "bytesB64": "YWJj", "size": 3, "sha256": "...", "offset": 0,
  "nextOffset": 3, "eof": true }`. SHA-256 always covers the **whole file**, using
  bounded streaming reads on a cache miss, not just the page. A 64-entry
  process-local LRU caches digests by canonical path, device, inode, size, and
  nanosecond mtime/ctime. A cache hit reads only the requested page (or no bytes
  for a matching conditional read); changing ctime invalidates the digest even
  if an edit preserves size and restores mtime. Filesystem work for both queries
  runs on Tokio's blocking pool, never on the async request worker.
  Matching `ifUnchangedSha256` returns
  **only** `{ "unchanged": true, "size": 3, "sha256": "..." }`. A stale hash
  returns bytes normally. Follow `nextOffset` until `eof`; independently changed
  files may produce different hashes between calls. Detected concurrent changes
  are refused with `path_denied` and can be retried. Files over 64 MiB are refused.

Read refusal codes: `file_missing`, `not_a_regular_file`, `path_not_absolute`,
`range_invalid`, `file_too_large`, `path_denied`, `caller_not_phone`.
Malformed objects, batches, optional hashes, or unknown keys use `invalid_params`.
Read and status both reject special files and symlinks to non-regular targets;
status reports them as `not_a_regular_file`.

## Secret denylist

This denylist stops chat links from exporting credential and signing material.
It is defence in depth, **not a privacy fence**: the authenticated operator can
read any other accessible file, including files outside the current project.
HOME is resolved at call time, and symlinks are resolved
before checking; directory matching uses path components, not string prefixes.
Core refuses known local credential, signing, and run-state locations, including
`.ssh`, `.gnupg`, and `Library/Keychains`. It also refuses files ending `.p8`,
`.pem`, or `.key` (case-insensitive) anywhere. The policy checks both the requested
path and its resolved target. Other files, including logs and store copies,
remain readable.

## Cases and verification

- `status-mixed`: existing file, missing file, directory, relative-path refusal.
- `read-small`: small read carrying all four phone ambient keys.
- `read-paged-1` / `read-paged-2`: 32781-byte file in two pages; the first asks for
  1 MiB and is clamped to 32 KiB. Its `nextOffset` feeds the second request.
- `read-unchanged` / `read-changed`: matching hash suppresses bytes; stale hash does not.
- `refusal-*.json`: every read refusal plus a named unknown-field refusal.
- `sim-refused`: operator flag alone cannot admit a simulator route.

The colocated tests additionally cover the admission matrices for
`operator.file_status` and `operator.file_read`, all
denylist entries, aliases into a synthetic `~/.ssh`, non-UTF-8 targets, FIFOs,
32/33-entry limits, allowed sibling prefixes, the 64 MiB boundary, zero pages,
digest-cache hits and ctime invalidation, bounded LRU eviction, and blocking-pool
dispatch. Served vector bytes are unchanged by digest caching.

Run on the Linux runner from the repository root (serialize cargo invocations):

```sh
env -u GIT_CONFIG_COUNT -u GIT_CONFIG_KEY_0 -u GIT_CONFIG_VALUE_0 UPDATE_OPERATOR_FILE_READ_VECTORS=1 cargo nextest run -p prefrontal-core-module --bins -E 'test(/operator_file_vectors_match_phone_route_dispatch/)'
env -u GIT_CONFIG_COUNT -u GIT_CONFIG_KEY_0 -u GIT_CONFIG_VALUE_0 cargo nextest run -p prefrontal-core-module --lib --bins -E 'test(/operator_file/)'
(cd test-vectors/operator-file-read-v1 && sha256sum -c SHA256SUMS)
```

The normal test regenerates in memory and compares every JSON byte and SHA256SUMS
without writing files. Update mode writes the same served bytes. SHA256SUMS pins
all 15 JSON vectors; it does not hash itself or this README.
