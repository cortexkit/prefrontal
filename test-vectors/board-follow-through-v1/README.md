# Board follow-through v1

`board-state.json` is a synthetic `board.state` reply containing one lane for
an example writing project. Each item has `id` and `changed_at_ms`. The active
example-output item also has a manual `eta_ms` and `follow_up`.

The next item waits on that item using `item:<agent_id>/<item_id>`, inherits
the same ETA, and carries a `note_ref`. The last item waits on a peer using
`peer:<agent_id>`, shows its display name, and has an ETA six hours after
`since_ms`. The waits expose their resolved `agent_id` and `ref_state`.

Decoders must ignore unknown fields so later cores can add fields.
