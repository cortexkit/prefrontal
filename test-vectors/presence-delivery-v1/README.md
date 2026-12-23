# Presence delivery v1

`presence.delivery_get` reads core's recorded push destinations. The operator
app can use a Cingulate card id to decide whether to raise a desktop notification.
It does not recompute a destination from current presence or change a decision.

Request params are `{kind, ids}`. `kind` is `card`, `ask`, or `mention`, the three
kinds stored in the same decision table. Card ids are Cingulate card ids, ask ids
are request ids, and mention ids are `room_mention:<roomId>:<postSeq>`.
The reply is `{deliveries: [{id, deliver, decided_at_ms}]}`. `deliver` is
`desktop`, `phone`, or `none`; the timestamp is the last recorded decision time.
Unknown ids are omitted, not assigned a default. Duplicate ids appear only once,
in first-requested order. An empty list is valid; more than 100 ids is refused.
The lookup uses one committed read-pool snapshot.

Only the operator route is admitted, using the same operator admission as
`ask.list_pending_for_user` (including the daemon-stamped desktop app).
Ordinary head/worker sessions and module principals cannot use this lookup.

## Samples

Each JSON file contains the request, route, and response/error frame from core's
real serving handler. The test seeds decisions through the store's production
recording API; `card-desktop` is updated from phone to desktop before the read.

- `get-card.json`: all three destinations, an omitted unknown id, and a duplicate.
- `get-ask.json`: the same item id in another kind has an independent decision.
- `get-mention.json`: a recorded room mention decision.
- `get-empty.json`: an empty request.
- `refused-non-operator.json`: a module principal cannot read destinations.
- `refused-too-many-ids.json`: 101 ids are refused; the test also admits 100.

## Regeneration

`presence_delivery_vectors::presence_delivery_vectors_match_real_serving_handler`
compares every JSON file and `SHA256SUMS` byte for byte. JSON has sorted object
keys, two-space indentation, and one final newline. The checksum manifest covers
JSON only, not this README.

```sh
UPDATE_PRESENCE_DELIVERY_VECTORS=1 cargo nextest run -p prefrontal-core-module --bins -E 'test(presence_delivery_vectors)'
```

On the build server, return the six JSON files and `SHA256SUMS` to the worktree.
Run the same test without the update variable to verify the committed bytes.
