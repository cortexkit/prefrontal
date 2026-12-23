# Board external waits v1

`board-state.json` is a wire sample for waits on events outside the tracked fleet.
It demonstrates that the free-text part of `external:<text>` is preserved, that
any `wait.on` label can accompany it, and that the item carries its owner's next
check-in ETA while the reference remains `pending` without a terminal timestamp.

The sample is contract data, not a captured production reply. External refs have
no observable end state; owners clear them after checking the event.

`eta_source` was added by hand on 8 Nov because the sample has no live producer.
