# Import preparation examples, captured v1

Recorded from Thalamus's import dispatcher (`app::operation`, `app::admit` as prefrontal
on the unbound management route, `app::decode`, `app::serve`) by
`import_record_prepare_samples_v1` in
`crates/thalamus-harness-module/src/runner/import/prepare_tests.rs`. Synthetic inputs
only: two Pi journals and one OpenCode database written into a fresh temporary
directory, a disposable test store, and a stand-in OpenCode host that reports no
existing chat. The runner clock was set to 1797523200000 (UTC epoch ms) before the
first request and moved forward one hour before the expiry case. Files are the exact
request bodies and `{"result": ...}` / `{"error": ...}` reply bodies, in order:

| Files | What it shows |
|---|---|
| `prepare.*` | Pi chat prepared; the reply was also replayed byte for byte for the same key. |
| `busy.*` | A second key for the same chat while the first preparation is unused and unexpired. |
| `mismatch.*` | Install naming the preparation with a different `tag_floor`. |
| `install.*` | Install with `prepare_id`; replayed byte for byte for the same key. |
| `discard-installed.*` | Discard after the install took the preparation: `discarded: false`, nothing removed. |
| `unsupported.*` | OpenCode chat whose writer was 1.19.6 but whose text part carries an old converter's `state`; refused before anything was created, replayed for the same key. |
| `prepare-expiring.*`, `expired.*` | A preparation of a second Pi chat, then its install one hour later: `prepare_gone`. |
| `prepare-discard.*`, `discard.*`, `discarded.*` | A fresh preparation of that chat (the expired one is released first), its discard (`discarded: true`, identical when repeated), then an install of it: `prepare_gone`. |
| `null-prepare-id.*` | `prepare_id: null` is invalid, never the older flow. |

Regenerate on Linux with
`THALAMUS_TEST_IMPORT_PREPARE_SAMPLES_DIR=$PWD/prepare-samples cargo nextest run --locked -p thalamus-harness-module --features test-support --lib -E 'test(import_record_prepare_samples_v1)'`.
Ids and list checksums depend only on these inputs, the request keys and the clock.
`SHA256SUMS` covers every other file here.
