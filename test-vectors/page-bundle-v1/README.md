# page-bundle-v1

Served samples of core's `page.bundle` op, which seals an agent-written HTML
page into artifacts the phone renders. Each file is a reply captured through
core's real serving path: a route bound to core's management surface, route
admission, manager dispatch and the store. `page_bundle_vectors_tests.rs` in
`crates/prefrontal-core-module/src` generates and checks them.

**The provider replies are AFT's real frames.** Each sample's `provider_frames`
lists core's request and the reply it got. For `page.collect`, `page.release`
and refusals, `replayed` names the captured frame in
`test-vectors/aft-page-collect-v1/frames/` that was replayed byte for byte. For
a successful `page.read`, `replayed` names the captured read frame's shape and
the page file the bytes came from: these replies serve the captured page files
(`test-vectors/aft-page-collect-v1/site/`) in the binary frame shape of
`read-bytes.json` and `read-range.json`: flags bit 0 set, the raw bytes as the
body. A sample shows a binary body by its size and sha256. Core sends
`harness` and `session` on `page.read` and `page.release` as well as on
`page.collect`, as AFT's captured requests do; AFT answers `snapshot_expired`
(or releases nothing) when they differ from the session the snapshot was
collected for. The frames come from AFT main `0be7d5c8c7`, which contains
`d2d6704cfb`, captured with core's exact requests, and the replay checks each
request core sends against the captured one (see
`test-vectors/aft-page-collect-v1/README.md`, "Request checks").

## The op

`page.bundle {harness, session, path}` is served only on the paired phone's
attested operator route (a `fed-phone:<fingerprint>` harness on the reserved
`callosum` principal), the same admission as `agent.details` and `work.graph`.

Core resolves the session from its own records, picks the one module whose
catalog provides `page-collect/v1` (with a fetch plan, the module serving the
plan's `code.read/v1` tool), and calls `page.collect` with these limits:
`entry_max_bytes`, `max_file_bytes` and `max_total_bytes` 67108864 (64 MB),
`max_files` 64, `import_depth` 1, `deadline_ms` 15000. A provider with lower
limits of its own applies those.
AFT names the entry and every file relative to the entry's folder, so a
request for `site/index.html` seals a manifest whose `entry` is `index.html`.
Each `omitted[].reason` is copied into the manifest as the string AFT sent;
core keeps no list of reasons and never refuses a bundle over one it does not
know (see `test-vectors/aft-page-collect-v1/README.md` for their meanings).

If a bundle of the same session and entry path has the identical
`{path, size, sha256}` file set and omitted set, core releases the snapshot
and returns that bundle with `reused: true`. Otherwise it reads every file
with `page.read` in ranges of at most 1 MiB, checks each size and sha256,
stores each file as a sealed artifact owned by the session's agent, and seals
the manifest (mime `application/vnd.alfonso.page-bundle+json`, titled with the
entry's file name). `page.release` follows every successful collect, on
failures too. The bundle id is the manifest artifact's id; the phone reads it
and the files it names with `artifact.stat` and `artifact.read_range`.

A bundle the phone has not received from `page.bundle` for 30 days is deleted
with its file artifacts; blob bytes another artifact still references survive.

## Markers

Values that differ between runs are written as markers: `<bundle>` and
`<bundle:over-limits>` (manifest artifact ids), `<artifact:ENTRY:PATH>` (each
file's artifact id), `<head-agent-id>`, `<head-session>`, and `<served-at>` for
server times. The `size` in each manifest sample is the stored manifest's byte
length with the real ids, not the length of the marked-up text.

## Files

The omission reasons, refusal codes and messages in these samples are AFT's,
copied from its frames; core adds none of its own to them.

- `bundle-with-omitted.json`, `manifest-with-omitted.json`: AFT's page
  `site/index.html`, sealed fresh, with the references AFT omitted, and its
  sealed manifest.
- `bundle-over-limits.json`, `manifest-over-limits.json`: AFT's page
  `site/limits.html`, whose references fell past the collect limits.
- `bundle-remote-network-yes.json`, `bundle-remote-network-no.json`: AFT's
  page `site/index.html`, whose captured collect reply has `remote`
  omissions, collected for two workers whose plans differ only in network
  reach. The sample carries the sealed
  `manifest`, whose `network` is `yes` for one and `no` for the other.
  `remote` means the reference resolves to http, https or //host; AFT never
  fetches it. How the phone reads it:
  - with `network: "yes"`, a remote reference loads from the web and is not
    shown as left out;
  - with `network: "no"`, the phone says the page can't reach it.
- `bundle-reused.json`: the first page again; the collect matches, nothing is
  read, and the snapshot is released.
- `refused-*.json` named after a `collect-refused-*` frame (for example
  `refused-busy.json` from `collect-refused-busy.json`): that `page.collect`
  refusal, passed through with AFT's code, message and detail.
- `refused-read-*.json` named after a `read-refused-*` frame: `page.read`
  refuses the last file of `site/small.html`; the bundle is refused as
  `collect_mismatch` naming the path and AFT's code, and the snapshot is still
  released.
- `refused-collect-mismatch.json`: a file whose bytes do not match the sha256
  AFT's collect reported; nothing is stored and the snapshot is released.
- `refused-session-unknown.json`: a session core has no record of.
- `refused-no-page-provider.json`: two modules provide `page-collect/v1` and
  nothing ties one to the session.
- `refused-non-operator.json`: a plain direct route that names a phone harness
  without Callosum's attestation receives `operator_carrier_required`. (A plain
  unscoped direct route with any other harness is the desktop app's development
  admission and is served.)

When AFT recaptures its frames, rerun the update below: the sample set follows
the frames present.

## Reproduce

From the repository root, on a machine with the pinned Rust toolchain:

```sh
UPDATE_PAGE_BUNDLE_VECTORS=1 cargo nextest run -p prefrontal-core-module --bins -E 'test(/page_bundle_vectors_match_real_serving_handler/)'
cargo nextest run -p prefrontal-core-module --bins -E 'test(/page_bundle_vectors_match_real_serving_handler/)'
(cd test-vectors/page-bundle-v1 && sha256sum -c SHA256SUMS)
```

Without the update variable, the test rebuilds every sample and compares the
files byte for byte, including `SHA256SUMS`. `PRINT_PAGE_BUNDLE_VECTORS=1`
instead prints the generated files as base64 JSON, for carrying captures off a
remote runner.
