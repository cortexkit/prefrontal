# Catalog copy changes (`flow_copy_changed.v1`)

The recordings are Basal's `flow-copy-changed-v1.1`. A new `seq` is the larger of the last one
plus one and the time in milliseconds, so it has gaps; in the recordings the clock stands at
20,000 ms.

For each `(package, agent_id)`, keep the highest `seq` from either a copy event
or a catalog `flow.instance.ensure` reply, and ignore anything lower. Equal
sequences describe the same copy state; use `seq`, not `generation`, to order
changes, including when a replay returns an older reply. A reply without `seq`
comes from a Basal older than this change (or replays one of its replies); don't
order it.

`seq` survives restarts and agent moves. A move destination keeps the greater of
the incoming and local sequences.

The `*-event.json` files are the exact inline JSON body bytes delivered on
`ck.account.event.basal.flow_copy_changed.v1` (no trailing newline). The matching
`*-ensure.json` files record requests and replies from the real handler, using
synthetic IDs throughout.

| Steps | What happened |
| --- | --- |
| `01-pending`, `02-declined` | The first-use card is reserved and then declined. Both ensure replies echo generation 2; `seq` rises. |
| `03-retry`, `04-ensured` | A new ensure reserves a different card, then approval materializes the copy. A replay of generation 3 still returns its original pending reply at its old sequence. |
| `05-turned-off` | `flow.instance.remove` turns off this copy and emits `not_installed`; the package remains installed. The paired exchange is the remove, not an ensure. |
| `06-after-restart` | Basal reopens the same store. The next ensure turns the copy on and reserves a card, so it replies `pending`. |
| `07-detached` | Remove-from-all commits a catalog generation without the package and detaches the copy. This emits `not_installed`; the next ensure replies `not_installed` at that same sequence. |

The `catalog_copy_changed_records_event_and_ensure_vectors` test regenerates the
exchanges, event bytes, and checksums and compares them with these files.
To record a deliberate change, set `BASAL_RECORD_FLOW_COPY_VECTORS` to the
directory to write and run that test.
