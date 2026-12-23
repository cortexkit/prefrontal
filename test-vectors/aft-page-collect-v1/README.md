# page-collect/v1 frames and samples from the merged handler

Captured through AFT's synthetic page-collection integration test by running
`PAGE_COLLECT_PRINT_FRAMES=1 PAGE_COLLECT_PRINT_SAMPLES=1 cargo test -p agent-file-tools --test integration page_collect -- --nocapture --test-threads=1`.

- `frames/<name>.json`: `{"request_body", "frame": {type, channel, epoch, corr, flags, flags_binary, body_len, body_json | body_hex}}`.
- `samples/<name>.json`: `{"request", "reply"}`.

Request shape: every page.read and page.release carries `harness` and `session`;
a snapshot answers only to the pair that collected it (a mismatch reads as
`snapshot_expired` on read and `released: false` on release).

Every page.collect request carries core's limits object exactly:
{"entry_max_bytes":2097152,"max_files":64,"max_file_bytes":8388608,"max_total_bytes":20971520,"import_depth":1,"deadline_ms":5000},
except three, on purpose: collect-over-limits-omitted (max_files 2, max_file_bytes 8, import_depth 0),
collect-refused-entry-too-large (entry_max_bytes 32), and collect-refused-invalid-request (malformed by design).

Keys are in AFT wire order (the order the test printed them), pretty-printed with two-space indent; nothing is re-sorted.

## Provenance and how core pins these bytes

- `frames/` and `samples/` were captured with core's full collect request.
- `site/` contains the synthetic integration-test site, including four tiny
  placeholder image bodies. Core checks the size and SHA-256 of each file
  listed by a successful collect frame.
- `SHA256SUMS` covers every file here except the READMEs. Core's test
  `page_bundle::aft_frames_tests::aft_vectors_sha256sums_cover_every_file` compares it with
  the files on disk.
- Core never edits these files. Its tests (`crates/prefrontal-base/src/page_bundle_aft_frames_tests.rs`)
  rebuild each frame's exact body bytes and replay them through `page.bundle`. The replay
  also checks core's requests against each replayed frame's `request_body`; see
  "Request checks" below. Expected
  omission reasons and refusal codes are read only from the frames, and the refusal tests
  iterate over every `collect-refused-*` and `read-refused-*` frame present. So
  re-pinning a recapture is a file swap: replace the frames (and `site/` if it changed),
  then regenerate `SHA256SUMS` with
  `find . -type f ! -name SHA256SUMS ! -name README.md | sed 's|^\./||' | LC_ALL=C sort | while read -r f; do shasum -a 256 "$f"; done > SHA256SUMS`.
  The samples core serves to the phone (`test-vectors/page-bundle-v1`) are generated from
  these frames and must be regenerated after a swap (see that README).

## Request checks

When the replay answers one of core's requests with a captured frame, core's `params`
must equal that frame's `request_body.params`, with three allowances:

- `snapshot` ids are run-specific, so only their presence is compared (core must send
  the snapshot its collect returned).
- `harness` and `session` must both be present. AFT's test names its own session
  (`test-harness`, `page-session`); core must send the session the bundle is for, the
  same pair on every call.
- The three collect requests AFT made different on purpose are compared without their
  `limits` (`collect-over-limits-omitted`, `collect-refused-entry-too-large`), or not at
  all (`collect-refused-invalid-request`, malformed by design).

`page.read` has no captured request core would repeat exactly: AFT's test read
`img/logo mark.png` with length 1048576, where core asks for the file's size, and read a
4-byte slice core never asks for. So every `page.read` core sends is checked to carry
exactly the keys of `read-bytes`'s request, with the bundle's `harness`, `session` and
snapshot, and the read of `img/logo mark.png` also matches that frame's `path` and
`offset`. The captured read refusal frames answer injected failures, so core's request
for them is held to the same check, not to the frame's own request.

## Omission reasons

Core copies every `omitted[].reason` into the bundle manifest as the string AFT sent. It
keeps no list of reasons, and an unfamiliar reason never refuses a bundle. A missing or
non-string reason is a malformed reply. Reasons AFT documents:

- `remote`: the reference resolves to `http:`, `https:` or `//host`, whether written that
  way or made so by `<base href>`. AFT never fetches it, and the phone may load it from
  the network.
- `not_relative`: any other reference that is not relative: absolute file paths, `file:`,
  `data:`, `blob:`, `javascript:` and other schemes, and Windows drive or UNC paths.
- `denied`: the session's read policy refuses the file, including paths outside the page's
  folder.
- `missing`: the file does not exist.
- `over_file_limit`, `over_total_limit`, `over_count_limit`, `depth_limit`, `deadline`:
  the file is past one of the limits core sent with `page.collect`.
