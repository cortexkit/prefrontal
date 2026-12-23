# `board.reports_check_in` wire samples

`reports-check-in.json` captures the real flow handler: an initial snapshot, the
delta from its cursor, an empty report, a report with more than 20 overdue items
and open asks, and `not_permitted` from a stamped flow without an agent audience.
The recorder replaces randomly allocated board item IDs with stable fixture IDs.
The cursor is opaque: pass it back unchanged, without inspecting its contents.

To regenerate from the repository root:

```sh
RECORD_BOARD_REPORTS_CHECK_IN=1 cargo nextest run --locked -p prefrontal-base --lib -E 'test(/reports_check_in_real_handler_samples$/)'
(cd test-vectors/board-reports-check-in-v1 && shasum -a 256 README.md reports-check-in.json > SHA256SUMS)
```
