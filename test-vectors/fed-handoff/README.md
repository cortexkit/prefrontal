# Federated peer hand-off frames

`peer-v1.json` is the canonical payload still emitted in production: the text
lands as a forwarded inbox notice, with no peer message ID. `peer-v2.json` is a
canonical payload for the new reader: its two messages keep their order and
individual IDs, reply links, one-way flags, urgency, creation timestamps and
structured user attestations. The frame's delivery ID is not a peer message ID.

The hand-off tests pin the v1 encoder's output and consume the v2 sample over
the peer hand-off subject. Custody replies stay at v1.
