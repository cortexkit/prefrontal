# Reply frames from AFT's page-bundle handlers

These frames come from AFT main `0be7d5c8c7`, which contains `d2d6704cfb`, captured with
core's exact requests: every `page.read` and `page.release` carries `harness` and
`session`, and every `page.collect` carries core's limits except the three named in
`../README.md`. The section "What changed in the e3e964e835 capture" below describes
the capture before this one; this capture changed only the requests and the
run-specific values it lists.

Captured by the integration test
`subc_bridge_test::page_collect_test::subc_bridge_page_collect_management_operations`
(crates/aft/tests/integration/page_collect_test.rs) with `PAGE_COLLECT_PRINT_FRAMES=1`.
The frames are what the module wrote to the daemon socket, read back by the test's
fake daemon. Each file holds:

- `request_body`: the management request body sent (`{"op", "params"}`).
- `frame`: the reply frame header (`type`, `channel`, `epoch`, `corr`), `flags` (the raw flags byte),
  `flags_binary` (bit 0), `body_len`, and the body:
  - `body_hex` when the frame is binary (page.read success): the raw bytes;
  - `body_json` otherwise. The body bytes are exactly this JSON in compact form
    (no whitespace, keys in the order shown); each file's `body_len` matches that length.

Frame flags: replies copy the request's flags byte (0 here) and page.read success also sets
bit 0 (BINARY), giving 1.

## What changed in the e3e964e835 capture

All 23 frames were recaptured in one run from the handler at `e3e964e835` (the same capture
also passes merged with origin/main). Run-specific values differ in every frame that
carries them, so replay must not compare them: snapshot ids (also inside later
`request_body`s), `expires_at_ms`, `retry_after_ms`, and the OS error text in
`snapshot_unavailable`. Otherwise:

- `collect-bundle-with-omitted.json` and `collect-same-page-again.json` changed in content.
  1. The omission reasons now say where a reference points. `remote` is a web address
     (`http:`, `https:`, or protocol-relative `//host/...`), as written or as the page's
     `<base href>` makes it. `not_relative` is any other non-relative reference: absolute
     file paths, `file:`, `data:`, `blob:`, `javascript:`, other schemes, and Windows drive
     or UNC paths. `https://cdn.example.com/x.css` was `not_relative` in the previous
     capture and is now `remote`.
  2. The test page gained two references so both new web forms appear:
     `//cdn.example.com/p.png` and `http://example.com/h.png`, both `remote`. So
     `index.html` is now 533 bytes with sha256 `10038b36…5d8e` (it was 456 bytes), and
     `body_len` is 1555 (it was 1454).
- `collect-same-page-again.json` is new in `frames/`.
- Every other frame is byte-identical to the previous capture apart from the
  run-specific values above.

Other behaviour that changed but has no frame here:
- A relative `<base href>` moves the page's relative references, inline `style`
  attributes included. Only the first `<base>` with an `href` counts.
- A web `<base href>` makes the page's relative references `remote`. An absolute-path or
  other non-web base makes them `not_relative`.
- A file whose I/O does not finish by the collection deadline is omitted with
  `deadline`. If the page itself stalls, the reply is
  `entry_unreadable {"reason":"deadline"}`; the page always gets at least one second.

| What was asked for | File |
|---|---|
| page.collect, small page with one denied file | `collect-small-page-one-denied.json` |
| page.collect with several omissions (larger page) | `collect-bundle-with-omitted.json` |
| page.read binary success | `read-bytes.json`, `read-range.json` |
| page.release | `release.json`, `release-small-page.json`, `release-again.json` (already released) |
| page_caller_refused | `collect-refused-not-core.json` |
| session_not_bound | `collect-refused-session-not-bound.json` |
| session_route_ambiguous | `collect-refused-session-route-ambiguous.json` |
| entry_unreadable | `collect-refused-entry-unreadable-missing.json`, `collect-refused-entry-unreadable-denied.json` |
| entry_not_html | `collect-refused-entry-not-html.json` |
| entry_too_large | `collect-refused-entry-too-large.json` |
| over_limit | none: no such refusal exists. A file past a limit never refuses the collection; it is listed in `omitted` with `over_file_limit`, `over_total_limit`, `over_count_limit`, `depth_limit` or `deadline`. `collect-over-limits-omitted.json` shows a successful reply with three of these. |
| busy | `collect-refused-busy.json` |
| snapshot_expired | `read-refused-snapshot-expired.json` |
| not_in_snapshot | `read-refused-not-in-snapshot.json` |
| bad_range | `read-refused-bad-range.json` |
| invalid_request | `collect-refused-invalid-request.json`, `read-refused-invalid-request.json` |
| snapshot_unavailable | `collect-refused-snapshot-unavailable.json`: the test puts a plain file where the daemon's `page-snapshots` folder belongs, so the snapshot cannot be created. |

Omission reasons a successful reply can list: `denied`, `missing`, `not_relative`, `remote`,
`over_file_limit`, `over_total_limit`, `over_count_limit`, `depth_limit`, `deadline`.

Two refusals the handler can give are not captured here: `confine_policy_unavailable` (a confined worker's saved
policy cannot be read) and `internal_error` (the blocking task panicked).
