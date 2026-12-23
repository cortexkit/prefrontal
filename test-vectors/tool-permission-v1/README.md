# Escalated tool-permission answers

These Cingulate 0.5.8 vectors include all eight `escalator-*` request/reply
examples, `notice-escalator-settled.json`, and `late-head-reply.json` (the
user-wins conflict).

`SHA256SUMS` records the copied bytes. Core's session-notice tests pin this
manifest, compare serialized consent-client requests against the original
request bytes, and decode the original reply envelopes. The manager relay
tests substitute Core's registered scope refs and agent ID for the vectors'
`worker`, `head`, and `agent` placeholders; all other request fields stay the
same. Reply records remain unchanged.

Cingulate owns settlement, worker wake-up, and removal from the phone's pending
list. Core relays the head's verified identity, refuses grants after escalation,
and waits for the usual settled notice before releasing its local worker wait
and retracting its push card.
