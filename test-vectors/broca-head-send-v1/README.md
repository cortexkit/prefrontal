# Broca head sends and send status

`unknown-send.reply.json` is a synthetic `session.send_status` error. An
`unknown_send` response is scoped to the caller; it does not establish that a
previously accepted inbox send failed. Core keeps the attempt in flight and
polls it without sending another copy.

The separate `serve-path/` fixtures exercise the successful lifecycle. A
send queued behind an active run moves from pending to active to finished.
Its pending submission ID refers to the same run once the send starts, and a
status lookup from a different caller does not reveal that send.
