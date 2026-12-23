# Paired desktop management replies

These samples are captured from Prefrontal's real management handler on the
computer serving a paired desktop. The provider-side route is attested as
`reserved:callosum` with a `fed-app:<fingerprint>` harness. It does not carry
the daemon's stamp for a local desktop app. The test also runs the same calls
through `fed-phone:` against a fresh copy of the fixture and checks that the
replies match. `refused-computer.json` shows the refusal for an attested
`fed-computer:` route, which cannot act for the operator.

Each JSON file names the operation and contains the request and its response
body. For a watch, the body is the first `STREAM_DATA` frame, not a query
response. `artifact.read_range` returns binary data; the sample records those
bytes in `bodyBase64`. The examples cover:

- **Asks:** list and watch pending asks, read an ask, answer, request
  clarification, dismiss, and keep for later. The answer sample includes a
  retry of the same request on a reconnected route: it reports
  `alreadyAnswered` without storing a second answer.
- **Artifacts:** list and watch artifacts, read metadata and a byte range,
  get an artifact, and open its HTML page bundle.
- **Reviews:** list and watch reviews, create and read a diff review, send a
  follow-up round, and read the first diff page.
- **Agent and work views:** `board.state`, `agent.details`, and `work.graph`.

Angle-bracket markers stand for string values that change between runs, such
as generated IDs, scratch paths, watch scopes and digests, the board's version,
and a diff snapshot's digest (its bytes include the scratch path). Numbers that
change between runs are recorded as fixed numbers so the samples decode as they
are: server timestamps as `1800000000000`, a board item's `ageMs` as `60000`,
and a diff snapshot's `sizeBytes` as `4096`.
The fixture's ask keys, git commits, and artifact bytes are fixed. `SHA256SUMS`
pins the captured JSON.

## Reproduce

From the repository root:

```sh
UPDATE_FED_APP_READS_VECTORS=1 cargo nextest run --locked -p prefrontal-core-module --lib --bins \
  -E 'test(/fed_app_reads_vectors_match_real_handler_and_phone/)'
cargo nextest run --locked -p prefrontal-core-module --lib --bins \
  -E 'test(/fed_app_reads_vectors_match_real_handler_and_phone/)'
(cd test-vectors/fed-app-reads-v1 && sha256sum -c SHA256SUMS)
```

Without the update flag, the test compares every captured JSON file and
`SHA256SUMS` byte for byte.
