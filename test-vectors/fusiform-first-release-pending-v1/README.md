# Fusiform first-release-pending status, fresh install

Pins the `catalog.status` reply Fusiform serves before its first signed
release is applied (Fusiform build `d78be34c`).

- Source: Fusiform's `first-release-pending-1205` sample set
  (source `SHA256SUMS` sha `e19424a1…1523`):
  `catalog-status-first-release-pending.json` is byte-identical to the
  `catalog.status — first release pending` case in that drop's
  `served-payloads.json`.
- Behaviour: until that first release, every catalog read (`catalog.get`,
  `catalog.history`, `plan.prices`, `quality.*`) refuses with the existing
  retryable `unavailable`, while `catalog.status` keeps answering with
  `catalog_version: 0`, `rates_version: 0`, zero counts and no recent polls.
  After the first release every reply is byte-identical to the served
  replies in that drop's `served-payloads.json`.
- Producer: Fusiform.

Prefrontal reads only the shared envelope and `catalog_version`
(`crates/prefrontal-runners/src/fusiform_catalog.rs`): the pending reply must
decode, version `0` must be accepted as a present version, and a later real
version must replace it without tripping any version, rewind or monotonic
guard. The compat tests feed this pin through the real `payload` decoder and
the `catalog_snapshot` warm-up path.

`SHA256SUMS` records the digests of the pinned reply and this README.
