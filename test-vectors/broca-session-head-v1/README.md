# Broca index head

`session_head.json` is copied byte-for-byte from Broca's `crates/broca-wire/tests/golden/session_head.json`. The source
checkout's four session-head goldens all carry `last_run_state`.
`SHA256SUMS` pins the copied bytes.

The sync tests use this terminal head unchanged. Heads with active, paused,
waiting or future states, and all-absent or malformed replies, are explicitly
synthetic variations. Broca's owner confirms that a queued send waits behind
an active run and drains immediately when it ends; a held send at the context
ceiling remains a waiting run, not a terminal last run. Only a head read with
the binding's exact harness, project root and session can prove it is safe to
end the binding.
