# Automation owner notices, v1

These are the exact bus bodies from Automations (`cortexkit/basal`, commit
`85a8c02321b4c69cfe156a81c9b6002022bcd1a1`, `test-vectors/flow-owner-cards-v1-pretag/`).
The JSON files have no trailing newline. `SHA256SUMS` is Automations' own.

| Sample | Subject suffix | Example |
| --- | --- | --- |
| `waiting-after-move.json` | `flow_owner_cards.v1` | Three automations waiting for different reasons. |
| `waiting-after-move-more.json` | `flow_owner_cards.v1` | Twenty named automations and two more not listed. |
| `failing-repeats.json` | `flow_owner_notice.v1` | A failed automation that runs again by itself. |
| `failing-used-up.json` | `flow_owner_notice.v1` | A failed automation that doesn't run again by itself. |
| `failing-refused-call.json` | `flow_owner_notice.v1` | A failed automation whose call to Service Connections was refused. |
| `approved.json`, `declined.json`, `card-ended.json` | `flow_owner_cards.v1` | What became of an automation's approval card. |

The readers accept an optional Catalog package name in a waiting entry and an
optional `repeats` flag in a health notice. Only `failing` uses that flag.
