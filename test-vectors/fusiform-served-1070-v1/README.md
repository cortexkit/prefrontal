# Fusiform served payloads, peak-hour windows

`cases.json` holds the catalog replies that serve time windows (peak-hour
prices). Each case value is a byte-for-byte slice of
`crates/fusiform-module/fixtures/served-payloads.json` at fusiform commit
`62368b98` (protocol 0.107.0). The full golden's SHA-256 is
`ec73d1e922520f4570c2495880a30218aff108b43b209df4b0adbf806c4bfcbc`.

Vendored cases:

- the five `catalog.get — time windows: …` cases. Rows of a provider with a
  window carry `rate.<role>.window.peak` beside each plain `rate.<role>`, and
  the reply carries a top-level `time_windows` list.
- `catalog.history — time windows: …`, which adds the history source
  `time_window` and the same `time_windows` list.
- `catalog.status`, which lists the fact family `rate.<role>.window.<name>` in
  `served_facts`.

`catalog.get` pages are decoded by `get` in
`crates/prefrontal-runners/src/fusiform_catalog.rs`, which keeps the rows and
the window list. Campaign spend prices a call with the rates in force when the
route is admitted (`Snapshot::rate_at`): inside a window that is the row's
`rate.<role>.window.<name>`, never the plain rate, which is the rate outside
the window. Prefrontal has no `catalog.history` reader; that reply and
`catalog.status` only pass the shared envelope check, plus the
`catalog_version` read for status.
