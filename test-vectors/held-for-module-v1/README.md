# A Fonso that waits for a module the person hasn't allowed

What the apps read about a running Fonso whose persona needs a module in its
chat, here the invented `key-guard`: the whole requests and replies of
`fleet.status` and `agent.details`, taken from the real handlers in this order.

| Samples | When |
| --- | --- |
| `fleet-waiting-for-permission`, `details-waiting-for-permission` | The card is open in Approvals. `card_id` names it. |
| `fleet-not-allowed`, `details-not-allowed` | The person said no, or took the yes away. There is no card. |
| `fleet-runs-again`, `details-runs-again` | The module is allowed. |

`status` is one object or `null`:

- `state` is `waiting` or `failed`. Show `text` for a state you don't know, as
  for `waiting`.
- `code` says why, `text` is a finished sentence for the person.
- `card_id` is there only while a card is open.
- It is `null` as soon as the Fonso takes turns again. `fleet.status_watch`
  reports each of these changes.

The form of a Fonso whose chat couldn't start (`state: "failed"`) is in
`fleet-status-v1/response.start-failed.json` and
`agent-details-v1/start-failed.json`.

Record the samples again:

```sh
UPDATE_HELD_FOR_MODULE_VECTORS=1 cargo nextest run --locked -p prefrontal-core-module --bin ck-prefrontal -E 'test(a_fonso_held_for_a_module_shows_it_in_the_fleet_and_in_the_details)'
```

Then renew the checksum here with `shasum -a 256 samples.json > SHA256SUMS`.
