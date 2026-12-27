# Callosum `replacement/v1` recordings

Connected Devices (`ck-callosum`) recorded `cases.json` from its production
management handler with a real SQLite store and scripted service confirmations.
The file and `SHA256SUMS` are unchanged from its tag `replacement-vectors-v1.0`.
All computer identities in the recordings are synthetic.

Agent Coordination replays the `replacement_read` replies and the complete
`replacement_watch` sequence (null, replaced, kept). The file also preserves
the producer's `replacement_keep` exchanges for context; Agent Coordination
does not call that operation.
